import { randomUUID } from "node:crypto";
import { readFile } from "node:fs/promises";
import { Kysely, PostgresDialect, sql } from "kysely";
import pg from "pg";
import { afterAll, beforeAll, expect, it } from "vitest";
import { testPostgres } from "../../lib/test-postgres.mjs";
import { projectionNotices, watchProjectionNotices } from "./projection-notices.mjs";
import { SessionObservationStore } from "./session-observation-store.mjs";
import { SessionObservers } from "./session-observers.mjs";
import { SessionObserverRouting } from "./session-observer-routing.mjs";

let fixture, root, db, store, databaseStart;
const schema = "observer_" + randomUUID().replaceAll("-", "");
const sourceId = "test-session-topic";
const session = () => ({ tenantId: randomUUID(), sessionId: randomUUID() });
const position = (offset, ordinal = 0) => ({ offset: String(offset), ordinal });
const grant = (partition) => store.acquire(sourceId, partition, randomUUID(), 30_000);

beforeAll(async () => {
  fixture = await testPostgres();
  root = new pg.Pool({ connectionString: fixture.url });
  await root.query(`create schema ${schema}`);
  db = new Kysely({
    dialect: new PostgresDialect({
      pool: new pg.Pool({ connectionString: fixture.url, options: "-c search_path=" + schema }),
    }),
  });
  const ddl = await readFile(new URL("./session-observation.sql", import.meta.url), "utf8");
  for (const statement of ddl
    .split(";")
    .map((value) => value.trim())
    .filter(Boolean))
    await sql.raw(statement).execute(db);
  await sql
    .raw(await readFile(new URL("./workspace-handoffs.sql", import.meta.url), "utf8"))
    .execute(db);
  const {
    rows: [{ started }],
  } = await sql`
    select (extract(epoch from pg_postmaster_start_time()) * 1000000)::bigint::text as started
  `.execute(db);
  databaseStart = started;
  store = new SessionObservationStore(db);
}, 45_000);

afterAll(async () => {
  await db?.destroy();
  if (root) {
    await root.query(`drop schema ${schema} cascade`);
    await root.end();
  }
  await fixture?.close();
}, 30_000);

it("delivers the greatest position for each Session in one Projector notification batch", async () => {
  const a = session(),
    b = { ...a, sessionId: randomUUID() },
    c = { ...a, tenantId: randomUUID() };
  const received = [];
  const published = [];
  const notices = projectionNotices({
    query(...args) {
      published.push(args[1][1]);
      return root.query(...args);
    },
  });
  const stop = watchProjectionNotices(fixture.url, (notice) => received.push(notice));
  try {
    await expect
      .poll(async () => {
        const { rowCount } = await root.query(`select from pg_stat_activity
          where application_name='pma_session_observation_hint' and state='idle' and query like 'listen %'`);
        return rowCount;
      })
      .toBeGreaterThan(0);
    await root.query("select pg_notify('pma_session_observation_hint','invalid:notice')");
    notices.note(3, a, 9_007_199_254_740_992n);
    notices.note(3, b, 9_007_199_254_740_993n);
    notices.note(3, a, 9_007_199_254_740_994n);
    notices.note(3, a, 9_007_199_254_740_992n);
    notices.note(3, c, 9_007_199_254_740_995n);
    await expect.poll(() => received.length).toBe(3);
    expect(published.map((batch) => batch.length)).toEqual([3]);
    expect(received).toEqual([
      { ...a, partition: 3, offset: 9_007_199_254_740_994n },
      { ...b, partition: 3, offset: 9_007_199_254_740_993n },
      { ...c, partition: 3, offset: 9_007_199_254_740_995n },
    ]);
  } finally {
    await Promise.all([stop(), notices.close()]);
  }
});

it("allows independent Session positions and uses compare-and-swap for a batch ordinal", async () => {
  const owner = await grant(0);
  const a = session(),
    b = session();
  const at100 = position(100),
    at100Second = position(100, 1),
    at101 = position(101);
  expect(await store.advance(owner, b, null, at101, databaseStart)).toBe(true);
  expect(await store.advance(owner, a, null, at100, databaseStart)).toBe(true);
  const claimed = await Promise.all(
    Array.from({ length: 2 }, () => store.advance(owner, a, at100, at100Second, databaseStart)),
  );
  expect(claimed.sort()).toEqual([false, true]);
  expect(await store.advance(owner, a, at100Second, at100Second, databaseStart)).toBe(false);
  expect(await store.position(owner, a)).toEqual(at100Second);
});

it("rolls back progress with a failed mutation and rejects an earlier observer term", async () => {
  const a = await grant(1);
  const work = session(),
    first = position(100),
    second = position(101);
  await expect(
    store.advance(a, work, null, first, databaseStart, () => {
      throw Error("settlement failed");
    }),
  ).rejects.toThrow("settlement failed");
  expect(await store.position(a, work)).toBeNull();
  expect(await store.advance(a, work, null, first, databaseStart)).toBe(true);
  expect(await grant(1)).toBeUndefined();
  await store.release(a);
  const b = await grant(1);
  expect(BigInt(b.term)).toBe(BigInt(a.term) + 1n);
  expect(await store.renew(a, 30_000)).toBeUndefined();
  expect(await store.advance(a, work, first, second, databaseStart)).toBe(false);
  expect(await store.position(b, work)).toEqual(first);
  expect(await store.advance(b, work, first, second, "0")).toBe(false);
  expect(await store.advance(b, work, first, second, databaseStart)).toBe(true);
});

it.each([
  { partition: 30, accepted: true, pinned: true },
  { partition: 31, accepted: false, pinned: true },
  { partition: 33, accepted: false, pinned: false },
])(
  "advances a Workspace cursor after acknowledgement or bounded failure (%s)",
  async ({ partition, accepted, pinned }) => {
    const owner = await grant(partition);
    const work = session(),
      operationId = randomUUID(),
      next = position(100);
    const operation = { action: "execute", operationId, reply: { deadlineAt: Date.now() + 5000 } };
    const trace = [];
    const settled = Promise.withResolvers();
    const errors = [];
    const observer = new SessionObservers({
      positions: store,
      capacity: 1,
      async readNext(_owner, _work, previous) {
        if (!previous)
          return { ...next, kind: "workspace", external: true, command: { operation } };
        settled.resolve();
      },
      async external(_owner, _work, fact) {
        expect(fact.command.operation.operationId).toBe(operationId);
        expect(await store.position(owner, work)).toBeNull();
        trace.push("send");
        // This is the resource-side commit before a request is delivered to the Guest.
        if (pinned)
          await sql`update session_workspace_handoffs set guest_key='original-boot'
        where operation_id=${operationId}::uuid`.execute(db);
        if (!accepted || trace.length === 1) throw Error("Guest acknowledgement lost");
      },
      async workspaceFailure(_fact, failure) {
        expect(await store.position(owner, work)).toBeNull();
        trace.push(failure.effect);
      },
      onError(error) {
        errors.push(error.message);
        if (error.message !== "Guest acknowledgement lost") settled.reject(error);
      },
    });
    try {
      observer.wake({
        owner,
        session: work,
        bound: { databaseStart, throughOffset: "100" },
        current: () => true,
      });
      await settled.promise;
      expect(await store.position(owner, work)).toEqual(next);
      expect(
        await store.workspaceAttempt(
          owner,
          work,
          next,
          { ...next, command: { operation } },
          databaseStart,
        ),
      ).toBeUndefined();
      expect(
        (
          await sql`select from session_workspace_handoffs where operation_id=${operationId}::uuid`.execute(
            db,
          )
        ).rows,
      ).toHaveLength(0);
      expect(trace).toEqual(
        accepted ? ["send", "send"] : ["send", "send", "send", pinned ? "unknown" : "not_started"],
      );
      expect(errors).toHaveLength(accepted ? 1 : 3);
    } finally {
      await observer.close();
    }
  },
);

it("continues the bounded Workspace attempt count in the replacement term", async () => {
  const a = await grant(32);
  const work = session();
  const fact = {
    ...position(100),
    command: { operation: { operationId: randomUUID(), reply: { deadlineAt: Date.now() + 5000 } } },
  };
  expect((await store.workspaceAttempt(a, work, null, fact, databaseStart)).attempts).toBe(1);
  await store.release(a);
  const b = await grant(32);
  expect(await store.workspaceAttempt(a, work, null, fact, databaseStart)).toBeUndefined();
  expect((await store.workspaceAttempt(b, work, null, fact, databaseStart)).attempts).toBe(2);
  expect(await store.position(b, work)).toBeNull();
});

it("waits for one Session's handoff while a peer in the same partition settles", async () => {
  const owner = await grant(2);
  const a = session(),
    b = session();
  const handedOff = Promise.withResolvers();
  const release = Promise.withResolvers();
  const peerSettled = Promise.withResolvers();
  const aSettled = Promise.withResolvers();
  const trace = [];
  const errors = [];
  const observer = new SessionObservers({
    positions: store,
    capacity: 2,
    async readNext(_owner, work, previous) {
      if (work === a) {
        if (previous === null) return { ...position(100), external: true };
        if (previous.offset === "100") return position(102);
      }
      if (work === b && previous === null) return position(101);
    },
    async external(granted, work, fact) {
      trace.push(Number(fact.offset));
      handedOff.resolve(await store.position(granted, work));
      await release.promise;
    },
    async control(_tx, work, fact) {
      trace.push(Number(fact.offset));
      (work === a ? aSettled : peerSettled).resolve();
    },
    onError: (error) => errors.push(error),
  });
  const wake = (work) =>
    observer.wake({
      owner,
      session: work,
      bound: { databaseStart, throughOffset: "102" },
      current: () => true,
    });
  try {
    expect(wake(a)).toBe(true);
    expect(await handedOff.promise).toEqual(position(100));
    expect(wake(a)).toBe(true);
    expect(wake(b)).toBe(true);
    await peerSettled.promise;
    expect(trace).toEqual([100, 101]);
    release.resolve();
    await aSettled.promise;
  } finally {
    release.resolve();
    await observer.close();
  }
  expect(trace).toEqual([100, 101, 102]);
  expect(errors).toEqual([]);
  expect(await store.position(owner, a)).toEqual(position(102));
  expect(await store.position(owner, b)).toEqual(position(101));
});

it("drains the current handoff before a new term resumes", async () => {
  const a = await grant(3);
  const work = session();
  const handedOff = Promise.withResolvers();
  const release = Promise.withResolvers();
  const settled = Promise.withResolvers();
  const trace = [];
  const errors = [];
  let currentTerm = a.term;
  const observer = new SessionObservers({
    positions: store,
    capacity: 2,
    async readNext(_owner, _work, previous) {
      if (previous === null) return { ...position(100), external: true };
      if (previous.offset === "100") return position(101);
    },
    async external(owner) {
      trace.push([owner.term, 100]);
      handedOff.resolve();
      await release.promise;
    },
    async control(_tx, _work, fact) {
      trace.push([currentTerm, Number(fact.offset)]);
      settled.resolve();
    },
    onError: (error) => errors.push(error),
  });
  const wake = (owner) =>
    observer.wake({
      owner,
      session: work,
      bound: { databaseStart, throughOffset: "102" },
      current: () => owner.term === currentTerm,
    });
  try {
    expect(wake(a)).toBe(true);
    await handedOff.promise;
    currentTerm = undefined;
    const drain = observer.drain(a);
    expect(await grant(3)).toBeUndefined();
    expect(await store.position(a, work)).toEqual(position(100));
    release.resolve();
    await drain;
    await store.release(a);
    const b = await grant(3);
    currentTerm = b.term;
    expect(wake(b)).toBe(true);
    await settled.promise;
    await observer.drain(b);
    expect(await store.position(b, work)).toEqual(position(101));
    expect(trace).toEqual([
      [a.term, 100],
      [b.term, 101],
    ]);
    expect(errors).toEqual([]);
  } finally {
    release.resolve();
    await observer.close();
  }
});

it("does not hand off an operation again after its receipt was lost", async () => {
  const a = await grant(4);
  const work = session();
  const errorSeen = Promise.withResolvers();
  const nextHandoff = Promise.withResolvers();
  const attempts = [];
  const unknown = new Error("Guest receipt lost");
  const makeObserver = (onError, external) =>
    new SessionObservers({
      positions: store,
      capacity: 1,
      async readNext(_owner, _work, previous) {
        if (previous?.offset === "101") return;
        return { ...position(previous ? 101 : 100), external: true };
      },
      external,
      onError,
    });
  const original = makeObserver(errorSeen.resolve, async (_owner, _work, fact) => {
    attempts.push(fact.offset);
    throw unknown;
  });
  const replacement = makeObserver(nextHandoff.reject, async (_owner, _work, fact) => {
    attempts.push(fact.offset);
    nextHandoff.resolve(fact.offset);
  });
  const wake = (observer, owner) =>
    observer.wake({
      owner,
      session: work,
      bound: { databaseStart, throughOffset: "102" },
      current: () => true,
    });
  try {
    expect(wake(original, a)).toBe(true);
    expect(await errorSeen.promise).toBe(unknown);
    await original.close();
    expect(await store.position(a, work)).toEqual(position(100));
    await store.release(a);
    const b = await grant(4);
    expect(wake(replacement, b)).toBe(true);
    expect(await nextHandoff.promise).toEqual("101");
    expect(attempts).toEqual(["100", "101"]);
  } finally {
    await Promise.all([original.close(), replacement.close()]);
  }
});

it("never claims a fact beyond the Projector's certified bound", async () => {
  const owner = await grant(5);
  const work = session();
  const errorSeen = Promise.withResolvers();
  let attempted = false;
  const observer = new SessionObservers({
    positions: store,
    capacity: 1,
    async readNext() {
      return { ...position(103), external: true };
    },
    async external() {
      attempted = true;
    },
    onError: errorSeen.resolve,
  });
  try {
    expect(
      observer.wake({
        owner,
        session: work,
        bound: { databaseStart, throughOffset: "102" },
        current: () => true,
      }),
    ).toBe(true);
    expect((await errorSeen.promise).message).toContain("beyond the certified projection range");
    expect(await store.position(owner, work)).toBeNull();
    expect(attempted).toBe(false);
  } finally {
    await observer.close();
  }
});

it("resumes Session positions after replica transfer and Kafka retention advances", async () => {
  const source = sourceId + "-routing";
  const keys = Array.from({ length: 12 }, (_, n) => n);
  const firstOffsets = new Map(keys.map((n) => [n, "90"]));
  const sessions = new Map(keys.map((n) => [n, session()]));
  const failures = [];
  const settledAfterRotation = [];
  let through = "100";
  let rotatedPartition;
  const pull = () => ({
    sourceId: source,
    databaseStart,
    partitions: keys.map((partition) => ({
      partition,
      assignment: partition === rotatedPartition ? "replacement-owner" : "source-owner",
      replayFrom: partition === rotatedPartition ? "103" : "0",
      throughObservationOffset: through,
    })),
  });
  const snapshots = async () =>
    (
      await sql`select partition,owner_id as id,term::text from session_observer_partitions
    where source_id=${source} and valid_until>clock_timestamp() order by partition`.execute(db)
    ).rows;
  const create = (replicaId) => {
    const facts = {
      async discover(owner, bound) {
        const work = sessions.get(owner.partition);
        const progress = await store.position(owner, work);
        return progress?.offset === bound.throughOffset ? [] : [work];
      },
    };
    const observers = new SessionObservers({
      positions: store,
      capacity: keys.length,
      async readNext(owner, _session, previous, bound) {
        if (previous?.offset === bound.throughOffset) return;
        if (
          owner.partition === rotatedPartition &&
          previous?.offset === "101" &&
          BigInt(bound.firstOffset) <= 102n
        )
          return position(102);
        return position(bound.throughOffset);
      },
      control: async (_tx, work, fact) => {
        if (work === sessions.get(rotatedPartition)) settledAfterRotation.push(fact.offset);
      },
      onError: (error) => failures.push(error),
    });
    return new SessionObserverRouting({
      sourceId: source,
      replicaId,
      firstOffsets,
      store,
      facts,
      observers,
      pull,
      onError: (error) => failures.push(error),
    });
  };
  const a = create("72bde160-1c0a-4671-8071-ab221f188101");
  const b = create("72bde160-1c0a-4671-8071-ab221f188102");
  try {
    await a.sweep();
    expect(await snapshots()).toEqual(
      keys.map((partition) => ({ partition, id: a.replicaId, term: "1" })),
    );
    await expect
      .poll(
        async () =>
          (
            await sql`select count(*)::int as count from session_observation_positions
      where source_id=${source} and source_offset=100`.execute(db)
          ).rows[0].count,
      )
      .toBe(keys.length);
    await b.sweep();
    expect((await snapshots()).every((p) => p.id === a.replicaId)).toBe(true);
    through = "101";
    await a.sweep();
    await expect.poll(async () => (await snapshots()).length).toBeLessThan(keys.length);
    await b.sweep();
    const moved = (await snapshots()).filter((p) => p.id === b.replicaId);
    expect(moved.length).toBeGreaterThan(0);
    expect(moved.every((p) => p.term === "2")).toBe(true);
    await expect
      .poll(
        async () =>
          (
            await sql`select count(*)::int as count from session_observation_positions
      where source_id=${source} and source_offset=101`.execute(db)
          ).rows[0].count,
      )
      .toBe(keys.length);
    rotatedPartition = moved[0].partition;
    through = "103";
    await a.sweep();
    await b.sweep();
    await expect
      .poll(
        async () =>
          (
            await sql`select count(*)::int as count from session_observation_positions
      where source_id=${source} and source_offset=103`.execute(db)
          ).rows[0].count,
      )
      .toBe(keys.length);
    expect(settledAfterRotation).toEqual(["102", "103"]);
    expect(failures).toEqual([]);
  } finally {
    await Promise.all([a.close(), b.close()]);
  }
});
