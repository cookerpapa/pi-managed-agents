import { randomUUID } from "node:crypto";
import { readFile } from "node:fs/promises";
import { Kysely, PostgresDialect, sql } from "kysely";
import pg from "pg";
import { afterAll, beforeAll, expect, it } from "vitest";
import { testPostgres } from "../../lib/test-postgres.mjs";
import { SessionObservationStore } from "./session-observation-store.mjs";
import { SessionObservers } from "./session-observers.mjs";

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
