import { setTimeout as delay } from "node:timers/promises";

const sameOwner = (left, right) =>
  left.sourceId === right.sourceId &&
  left.partition === right.partition &&
  left.ownerId === right.ownerId &&
  left.term === right.term;

// The caller routes Sessions and supplies currently certified projection
// bounds. A full pool can decline a wake because discovery is replayable.
export class SessionObservers {
  #active = new Map();
  #closed = false;

  constructor({ positions, readNext, control, external, workspaceFailure, onError, capacity }) {
    if (!Number.isSafeInteger(capacity) || capacity < 1) throw Error("Invalid observer capacity");
    Object.assign(this, {
      positions,
      readNext,
      control,
      external,
      workspaceFailure,
      onError,
      capacity,
    });
  }

  wake({ owner, session, bound, current }) {
    if (this.#closed || !current()) return false;
    const key = session.tenantId + "/" + session.sessionId;
    const active = this.#active.get(key);
    if (active) {
      if (active.draining || !sameOwner(active.owner, owner)) return false;
      // An arrival during the final empty read must cause another read, even
      // when the producer already advertised the same upper bound.
      active.wake = { bound, current };
      return true;
    }
    if (this.#active.size >= this.capacity) return false;
    const entry = { owner, wake: { bound, current }, draining: false, task: undefined };
    this.#active.set(key, entry);
    entry.task = this.#run(entry, session)
      .catch((error) => this.onError(error, session))
      .finally(() => this.#active.delete(key));
    return true;
  }

  async #run(entry, session) {
    const { owner } = entry;
    let expected = await this.positions.position(owner, session);
    while (!this.#closed && !entry.draining) {
      const wake = entry.wake;
      if (!wake.current()) return;
      const fact = await this.readNext(owner, session, expected, wake.bound);
      if (!fact) {
        if (entry.wake === wake) return;
        continue;
      }
      if (this.#closed || entry.draining || !wake.current()) return;
      if (BigInt(fact.offset) > BigInt(wake.bound.throughOffset))
        throw new Error("Observation is beyond the certified projection range");
      const position = { offset: fact.offset, ordinal: fact.ordinal };
      if (fact.kind === "workspace" && fact.command.operation.action === "execute") {
        if (!(await this.#workspace(entry, session, expected, position, fact))) return;
        expected = position;
        continue;
      }
      const moved = await this.positions.advance(
        owner,
        session,
        expected,
        position,
        wake.bound.databaseStart,
        fact.external ? undefined : (tx) => this.control(tx, session, fact),
      );
      if (!moved) return;
      if (fact.external) await this.external(owner, session, fact);
      expected = position;
    }
  }
  async #workspace(entry, session, expected, position, fact) {
    const { owner } = entry;
    for (;;) {
      const wake = entry.wake;
      if (
        this.#closed ||
        entry.draining ||
        !wake.current() ||
        BigInt(fact.offset) > BigInt(wake.bound.throughOffset)
      )
        return false;
      const attempt = await this.positions.workspaceAttempt(
        owner,
        session,
        expected,
        fact,
        wake.bound.databaseStart,
      );
      if (!attempt) return false;
      if (attempt.failure) {
        try {
          await this.workspaceFailure(fact, attempt.failure);
        } catch (error) {
          if (Date.now() < fact.command.operation.reply.deadlineAt) throw error;
          this.onError(error, session);
        }
      } else {
        try {
          await this.external(owner, session, fact);
        } catch (error) {
          this.onError(error, session);
          await delay(100 * attempt.attempts);
          continue;
        }
      }
      return this.positions.advance(
        owner,
        session,
        expected,
        position,
        wake.bound.databaseStart,
        (tx) => this.positions.finishWorkspace(tx, owner, session, fact),
      );
    }
  }

  // The routing service disables wakes for this term before draining it. An
  // already claimed operation gets through its handoff before ownership moves.
  async drain(owner) {
    const tasks = [];
    for (const entry of this.#active.values()) {
      if (!sameOwner(entry.owner, owner)) continue;
      entry.draining = true;
      tasks.push(entry.task);
    }
    await Promise.allSettled(tasks);
  }

  async close() {
    this.#closed = true;
    await Promise.allSettled([...this.#active.values()].map((entry) => entry.task));
  }
}
