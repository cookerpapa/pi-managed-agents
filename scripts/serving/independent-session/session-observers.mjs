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

  constructor({ positions, readNext, control, external, onError, capacity }) {
    if (!Number.isSafeInteger(capacity) || capacity < 1) throw Error("Invalid observer capacity");
    Object.assign(this, { positions, readNext, control, external, onError, capacity });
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
