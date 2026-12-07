import { randomUUID } from "node:crypto";
import { afterEach, beforeEach, expect, it, vi } from "vitest";
import { SessionObserverRouting } from "./session-observer-routing.mjs";
import { SessionObservers } from "./session-observers.mjs";

const partition = 3;
const sourceId = "test-session-source";
const tenantId = randomUUID();
const session = () => ({ tenantId, sessionId: randomUUID() });
const notice = (work, offset) => ({ ...work, partition, offset: BigInt(offset) });

function fixture() {
  const replicaId = randomUUID();
  const owner = { partition, sourceId, ownerId: replicaId, term: "1" };
  const store = {
    heartbeat: vi.fn(async () => [replicaId]),
    acquire: vi.fn(async () => owner),
    renew: vi.fn(async () => true),
    release: vi.fn(async () => {}),
    removeReplica: vi.fn(async () => {}),
  };
  const facts = { discover: vi.fn(async () => []) };
  const snapshot = {
    sourceId,
    databaseStart: "1",
    partitions: [{ partition, assignment: "projector-a", throughObservationOffset: "100" }],
  };
  const pull = vi.fn(async () => snapshot);
  const onError = vi.fn();
  const makeRouting = (observers, id = replicaId) =>
    new SessionObserverRouting({
      store,
      observers,
      facts,
      pull,
      firstOffsets: new Map([[partition, "90"]]),
      sourceId,
      replicaId: id,
      onError,
    });
  return { store, facts, snapshot, pull, onError, makeRouting };
}

const fakePool = () => ({
  wake: vi.fn(() => true),
  drain: vi.fn(async () => {}),
  close: vi.fn(async () => {}),
});

beforeEach(() => vi.useFakeTimers());
afterEach(() => vi.useRealTimers());

it("wakes named Sessions from a shared bound refresh and ignores hints for unowned partitions", async () => {
  const f = fixture();
  const pool = fakePool(),
    otherPool = fakePool();
  const routing = f.makeRouting(pool),
    other = f.makeRouting(otherPool, randomUUID());
  const a = session(),
    b = session();
  try {
    await routing.sweep();
    await other.sweep();
    vi.clearAllMocks();
    f.snapshot.partitions[0].throughObservationOffset = "103";
    for (const hint of [notice(a, 100), notice(b, 101), notice(a, 103), notice(a, 102)]) {
      routing.hint(hint);
      other.hint(hint);
    }
    await vi.advanceTimersByTimeAsync(100);
    expect(f.pull).toHaveBeenCalledTimes(1);
    expect(f.store.heartbeat).not.toHaveBeenCalled();
    expect(f.store.renew).not.toHaveBeenCalled();
    expect(f.facts.discover).not.toHaveBeenCalled();
    expect(otherPool.wake).not.toHaveBeenCalled();
    expect(pool.wake.mock.calls.map(([wake]) => wake.session)).toEqual([a, b]);
    expect(pool.wake.mock.calls.map(([wake]) => wake.bound.throughOffset)).toEqual(["103", "103"]);
    expect(pool.wake.mock.calls.every(([wake]) => wake.current())).toBe(true);

    vi.clearAllMocks();
    routing.hint(notice(b, 103));
    await vi.advanceTimersByTimeAsync(100);
    expect(f.pull).not.toHaveBeenCalled();
    expect(pool.wake.mock.calls.map(([wake]) => wake.session)).toEqual([b]);
    expect(f.onError).not.toHaveBeenCalled();
  } finally {
    await Promise.all([routing.close(), other.close()]);
  }
});

it("keeps a hint advisory while the Projector bound is behind and recovers through discovery", async () => {
  const f = fixture();
  const pool = fakePool();
  const routing = f.makeRouting(pool);
  const hinted = session(),
    missed = session();
  try {
    await routing.sweep();
    vi.clearAllMocks();
    routing.hint(notice(hinted, 102));
    await vi.advanceTimersByTimeAsync(100);
    expect(f.pull).toHaveBeenCalledTimes(1);
    expect(f.facts.discover).not.toHaveBeenCalled();
    expect(pool.wake).not.toHaveBeenCalled();

    f.snapshot.partitions[0].throughObservationOffset = "102";
    f.facts.discover.mockResolvedValue([hinted, missed]);
    await routing.sweep();
    expect(f.facts.discover).toHaveBeenCalledTimes(1);
    expect(pool.wake.mock.calls.map(([wake]) => wake.session)).toEqual([hinted, missed]);
    expect(f.onError).not.toHaveBeenCalled();
  } finally {
    await routing.close();
  }
});

it("shares an in-flight bounds refresh with the sweep and drops a hint when ownership is lost", async () => {
  const f = fixture();
  const pool = fakePool();
  const routing = f.makeRouting(pool);
  const pending = Promise.withResolvers();
  try {
    await routing.sweep();
    vi.clearAllMocks();
    f.pull.mockImplementationOnce(() => pending.promise);
    routing.hint(notice(session(), 101));
    await vi.advanceTimersByTimeAsync(100);
    expect(f.pull).toHaveBeenCalledTimes(1);

    f.store.renew.mockResolvedValueOnce(false);
    const sweep = routing.sweep();
    await vi.advanceTimersByTimeAsync(0);
    expect(pool.drain).toHaveBeenCalledTimes(1);
    expect(f.pull).toHaveBeenCalledTimes(1);
    f.snapshot.partitions[0].throughObservationOffset = "101";
    pending.resolve(f.snapshot);
    await sweep;
    expect(pool.wake).not.toHaveBeenCalled();
    expect(f.facts.discover).not.toHaveBeenCalled();
    expect(f.onError).not.toHaveBeenCalled();
  } finally {
    pending.resolve(f.snapshot);
    await routing.close();
  }
});

it("recovers a named Session that could not acquire a pool slot", async () => {
  const f = fixture();
  const a = session(),
    b = session();
  const handoff = Promise.withResolvers();
  const handled = new Map();
  const observers = new SessionObservers({
    positions: {
      async position(_owner, work) {
        return handled.get(work.sessionId);
      },
      async advance(_owner, work, _expected, next) {
        handled.set(work.sessionId, next);
        return true;
      },
    },
    capacity: 1,
    async readNext(_owner, work, previous) {
      if (!previous)
        return {
          offset: work.sessionId === a.sessionId ? "100" : "101",
          ordinal: 0,
          external: true,
        };
    },
    async external(_owner, work) {
      if (work.sessionId === a.sessionId) await handoff.promise;
    },
    onError: f.onError,
  });
  const routing = f.makeRouting(observers);
  try {
    await routing.sweep();
    f.snapshot.partitions[0].throughObservationOffset = "101";
    routing.hint(notice(a, 100));
    routing.hint(notice(b, 101));
    await vi.advanceTimersByTimeAsync(100);
    expect([...handled.keys()]).toEqual([a.sessionId]);

    handoff.resolve();
    await vi.advanceTimersByTimeAsync(0);
    f.facts.discover.mockResolvedValue([b]);
    await routing.sweep();
    await vi.advanceTimersByTimeAsync(0);
    expect([...handled.keys()]).toEqual([a.sessionId, b.sessionId]);
    expect(f.onError).not.toHaveBeenCalled();
  } finally {
    handoff.resolve();
    await routing.close();
  }
});
