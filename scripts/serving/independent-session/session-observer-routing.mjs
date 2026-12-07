import { createHash, randomUUID } from "node:crypto";
import { rememberProjectionNotice } from "./projection-notices.mjs";

function partitionOwner(replicas, partition) {
  let best, high;
  for (const replica of replicas) {
    const score = createHash("sha256")
      .update(replica + "/" + partition)
      .digest()
      .readBigUInt64BE();
    if (high === undefined || score > high) {
      best = replica;
      high = score;
    }
  }
  return best;
}

export class SessionObserverRouting {
  #partitions = new Map();
  #closed = false;
  #running;
  #periodic;
  #hintTimer;
  #pendingHints = new Map();
  #handlingHints;
  #refreshingBounds;

  constructor({
    store,
    observers,
    facts,
    pull,
    firstOffsets,
    sourceId,
    onError,
    replicaId = randomUUID(),
    leaseMs = 30_000,
    intervalMs = 1500,
    discoverLimit = 64,
  }) {
    Object.assign(this, {
      store,
      observers,
      facts,
      pull,
      firstOffsets,
      sourceId,
      onError,
      replicaId,
      leaseMs,
      intervalMs,
      discoverLimit,
    });
  }

  start() {
    if (this.#closed || this.#periodic)
      throw Error("Session observer routing already closed or started");
    this.#periodic = setInterval(() => this.#background(), this.intervalMs);
    this.#periodic.unref();
    this.#background();
  }

  hint(notice) {
    const entry = this.#partitions.get(notice.partition);
    if (this.#closed || !entry || entry.draining) return;
    rememberProjectionNotice(this.#pendingHints, notice);
    this.#scheduleHints();
  }

  #scheduleHints() {
    if (this.#closed || this.#hintTimer || this.#handlingHints || !this.#pendingHints.size) return;
    this.#hintTimer = setTimeout(() => {
      this.#hintTimer = undefined;
      const hints = this.#pendingHints;
      this.#pendingHints = new Map();
      this.#handlingHints = this.#wakeHintedSessions(hints)
        .catch(this.onError)
        .finally(() => {
          this.#handlingHints = undefined;
          this.#scheduleHints();
        });
    }, 100);
    this.#hintTimer.unref();
  }

  async #wakeHintedSessions(hints) {
    const entries = Array.from(hints.values(), (notice) => ({
      notice,
      entry: this.#partitions.get(notice.partition),
    })).filter(({ entry }) => entry && !entry.draining);
    if (
      entries.some(({ notice, entry }) => !entry.proof || entry.proof.throughOffset < notice.offset)
    )
      await this.#refreshBounds();
    // A missing bound or full pool leaves the fact eligible for periodic discovery.
    for (const { notice, entry } of entries) {
      const window = this.#window(entry);
      if (window && entry.proof.throughOffset >= notice.offset)
        this.observers.wake({
          ...window,
          session: { tenantId: notice.tenantId, sessionId: notice.sessionId },
        });
    }
  }

  #background() {
    void this.sweep().catch(this.onError);
  }

  sweep() {
    if (this.#closed) return Promise.resolve();
    return (this.#running ??= this.#reconcile().finally(() => {
      this.#running = undefined;
    }));
  }

  async #reconcile() {
    const replicas = await this.store.heartbeat(this.sourceId, this.replicaId, this.leaseMs);
    for (const entry of this.#partitions.values()) {
      const { owner } = entry;
      if (
        !(await this.store.renew(owner, this.leaseMs)) ||
        partitionOwner(replicas, owner.partition) !== this.replicaId
      )
        this.#drain(entry);
    }
    for (const partition of this.firstOffsets.keys()) {
      if (
        this.#closed ||
        this.#partitions.has(partition) ||
        partitionOwner(replicas, partition) !== this.replicaId
      )
        continue;
      const owner = await this.store.acquire(
        this.sourceId,
        partition,
        this.replicaId,
        this.leaseMs,
      );
      if (owner) this.#partitions.set(partition, { owner, proof: undefined, draining: undefined });
    }
    await this.#refreshBounds();
    const reconciled = await Promise.allSettled(
      [...this.#partitions.values()].map(async (entry) => {
        const window = this.#window(entry);
        if (!window) return;
        const sessions = await this.facts.discover(window.owner, window.bound, this.discoverLimit);
        for (const session of sessions) this.observers.wake({ ...window, session });
      }),
    );
    const failed = reconciled.find((result) => result.status === "rejected");
    if (failed) throw failed.reason;
  }

  #refreshBounds() {
    return (this.#refreshingBounds ??= this.#readBounds().finally(() => {
      this.#refreshingBounds = undefined;
    }));
  }

  async #readBounds() {
    let snapshot;
    try {
      snapshot = await this.pull();
      if (snapshot.sourceId !== this.sourceId) throw Error("Session observation source changed");
    } catch (error) {
      for (const entry of this.#partitions.values()) entry.proof = undefined;
      throw error;
    }
    const bounds = new Map(snapshot.partitions.map((bound) => [bound.partition, bound]));
    for (const [partition, entry] of this.#partitions) {
      const bound = bounds.get(partition);
      if (bound?.throughObservationOffset == null || entry.draining) {
        entry.proof = undefined;
        continue;
      }
      const throughOffset = BigInt(bound.throughObservationOffset);
      const previous = entry.proof;
      if (
        previous &&
        previous.databaseStart === snapshot.databaseStart &&
        previous.assignment === bound.assignment
      )
        previous.throughOffset = throughOffset;
      else
        entry.proof = {
          assignment: bound.assignment,
          databaseStart: snapshot.databaseStart,
          // PG can retain unobserved facts from before Kafka's replay start.
          firstOffset: this.firstOffsets.get(partition),
          throughOffset,
        };
    }
  }

  #window(entry) {
    const { proof } = entry;
    if (this.#closed || entry.draining || !proof || proof.throughOffset < BigInt(proof.firstOffset))
      return;
    return {
      owner: entry.owner,
      bound: {
        databaseStart: proof.databaseStart,
        firstOffset: proof.firstOffset,
        throughOffset: String(proof.throughOffset),
      },
      current: () => !this.#closed && !entry.draining && entry.proof === proof,
    };
  }

  #drain(entry) {
    if (entry.draining) return entry.draining;
    entry.proof = undefined;
    entry.draining = this.observers
      .drain(entry.owner)
      .then(async () => {
        await this.store.release(entry.owner);
      })
      .finally(() => this.#partitions.delete(entry.owner.partition));
    entry.draining.catch(this.onError);
    return entry.draining;
  }

  async close() {
    this.#closed = true;
    clearInterval(this.#periodic);
    clearTimeout(this.#hintTimer);
    this.#pendingHints.clear();
    await Promise.allSettled([this.#running, this.#handlingHints]);
    const keepAlive = setInterval(() => {
      for (const { owner } of this.#partitions.values())
        void this.store.renew(owner, this.leaseMs).catch(this.onError);
    }, this.intervalMs);
    try {
      await Promise.allSettled([...this.#partitions.values()].map((entry) => this.#drain(entry)));
    } finally {
      clearInterval(keepAlive);
      await this.store.removeReplica(this.sourceId, this.replicaId);
      await this.observers.close();
    }
  }
}
