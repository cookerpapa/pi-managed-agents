import { createHash, randomUUID } from "node:crypto";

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
  #hint;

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

  hint() {
    if (this.#closed || this.#hint) return;
    this.#hint = setTimeout(() => {
      this.#hint = undefined;
      this.#background();
    }, 200);
    this.#hint.unref();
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
    let snapshot;
    try {
      snapshot = await this.pull();
      if (snapshot.sourceId !== this.sourceId) throw Error("Session observation source changed");
    } catch (error) {
      for (const entry of this.#partitions.values()) entry.proof = undefined;
      throw error;
    }
    const bounds = new Map(snapshot.partitions.map((bound) => [bound.partition, bound]));
    const reconciled = await Promise.allSettled(
      [...this.#partitions.values()].map(async (entry) => {
        const { owner } = entry;
        const proof = bounds.get(owner.partition);
        entry.proof =
          proof?.throughObservationOffset == null || entry.draining
            ? undefined
            : `${snapshot.databaseStart}/${proof.assignment}`;
        if (this.#closed || !entry.proof) return;
        const proofId = entry.proof;
        const current = () => !this.#closed && !entry.draining && entry.proof === proofId;
        const bound = {
          databaseStart: snapshot.databaseStart,
          firstOffset: this.firstOffsets.get(owner.partition),
          throughOffset: proof.throughObservationOffset,
        };
        if (BigInt(proof.certifiedFrom ?? proof.replayFrom) > BigInt(bound.firstOffset)) {
          entry.proof = undefined;
          throw Error("The retained source no longer covers the Session observation boundary");
        }
        if (BigInt(bound.throughOffset) < BigInt(bound.firstOffset)) return;
        for (const session of await this.facts.discover(owner, bound, this.discoverLimit))
          this.observers.wake({ owner, session, bound, current });
      }),
    );
    const failed = reconciled.find((result) => result.status === "rejected");
    if (failed) throw failed.reason;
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
    clearTimeout(this.#hint);
    await this.#running?.catch(() => {});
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
