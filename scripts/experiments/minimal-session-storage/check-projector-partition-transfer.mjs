// The default trial measures assignment and cold replay. Ordered race trials also count a loopback Tool call.
import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { setTimeout as delay } from "node:timers/promises";
import pg from "pg";
import native from "@confluentinc/kafka-javascript";
import { KafkaWorkerProducer } from "@pi-cloud/event-log";
import { kafkaProducerLane } from "@pi-cloud/runtime-core/kafka-accepted-fact";
import { createDatabase } from "@pi-cloud/database";
import { createPrivateTenant } from "../../../packages/control-plane/src/tenant-administration.ts";
import { registerTestWorker } from "../../../packages/control-plane/test/fixtures/registered-worker.ts";
import { migrate } from "../../serving/independent-session/migrate.mjs";
import { paths } from "../../serving/independent-session/config.mjs";
import { testPostgres } from "../../lib/test-postgres.mjs";
import { testKafka } from "../../lib/test-kafka.mjs";
import { IndependentSessionRuntime } from "./independent-session-runtime.mjs";
import { captureNativeUsage } from "./native-usage-fixture.mjs";
import { writerStarted, encodeWorkspaceFact } from "./workspace-operations.mjs";

const order = process.argv[2];
assert(
  !order || ["before-read", "after-read", "replacement-first", "after-seal"].includes(order),
  "Unknown handoff trial",
);
assert(process.argv.length <= (order ? 3 : 2));
const dbFixture = await testPostgres({});
let race;
let cluster, db, registration, producer, admin;
const members = [];
const topic = "pma.segment.transfer-" + randomUUID();
const partitions = [0, 1, 2, 3];
async function until(check) {
  const timeout = AbortSignal.timeout(45000);
  while (!check()) await delay(45, undefined, { signal: timeout });
}
try {
  cluster = await testKafka({});
  await migrate({ url: dbFixture.url, topic, partitions: partitions.length });
  db = createDatabase({ connectionString: dbFixture.url });
  admin = new native.KafkaJS.Kafka({
    kafkaJS: { brokers: cluster.brokers, logLevel: native.KafkaJS.logLevel.NOTHING },
  }).admin();
  await admin.connect();
  await admin.createTopics({
    topics: [{ topic, numPartitions: partitions.length, replicationFactor: 3 }],
  });
  if (order) {
    const { openRecordRace } = await import("./projector-record-race.mjs");
    race = await openRecordRace(dbFixture.url, order);
  }
  async function member(id) {
    const pool = new pg.Pool({
      connectionString: paths(dbFixture.url).write,
      application_name: id,
    });
    const rt = new IndependentSessionRuntime({ pool, topic, partitions: partitions.length });
    const resets = [],
      recoveries = [],
      counts = new Map();
    const reset = rt.reset.bind(rt),
      recover = rt.replayOffsets.bind(rt),
      consume = rt.consume.bind(rt);
    rt.reset = (partitions) => {
      const before = new Set(rt.projection.view.sessions.keys());
      reset(partitions);
      resets.push([...before].filter((id) => !rt.projection.view.sessions.has(id)));
    };
    rt.replayOffsets = async (bounds) => {
      recoveries.push(bounds.map((b) => b.partition));
      return recover(bounds);
    };
    rt.consume = async (r, ...args) => {
      const result = await consume(r, ...args);
      const key = r.partition + "/" + r.offset;
      counts.set(key, (counts.get(key) ?? 0) + 1);
      return result;
    };
    race?.observe(rt, id);
    const reader = rt.reader({
      brokers: cluster.brokers,
      clientId: id,
      groupId: topic + "-projector",
    });
    const m = {
      rt,
      reader,
      counts,
      recoveries,
      resets,
      owned: () => partitions.filter((p) => reader.ownsPartition(p)),
    };
    members.push(m);
    await reader.start();
    return m;
  }
  const a = await member("projector-a");
  await until(() => a.owned().length === 4);
  const { tenantId, ownerUserId } = await createPrivateTenant(db, {
    slug: "transfer-test",
    ownerDisplayName: "Fixture",
  });
  const sessions = new Map();
  while (sessions.size < 4) {
    const id = randomUUID();
    sessions.set(kafkaProducerLane(id, 4), id);
  }
  await a.rt.store.register(tenantId, [...sessions.values()]);
  for (const session of sessions.values())
    await a.rt.inputs.admit({
      tenant: tenantId,
      session,
      sender: ownerUserId,
      id: randomUUID(),
      source: "user",
      mode: "input",
      text: order ? "Inspect twice, then answer." : "transfer",
    });
  const workerId = randomUUID(),
    bootId = randomUUID();
  await db
    .insertInto("workers")
    .values({
      id: workerId,
      supervisor_id: workerId,
      boot_id: bootId,
      state: "ready",
      max_concurrent_sessions: 4,
    })
    .execute();
  await registerTestWorker(db, workerId);
  registration = a.rt.worker({ workerId, bootId, capacity: 4, leaseDurationMs: 120000 });
  const jobs = await registration.claimBatch(4);
  assert.equal(jobs.length, 4);
  const { commits } = await captureNativeUsage(randomUUID(), 1);
  producer = new KafkaWorkerProducer({
    brokers: cluster.brokers,
    topic,
    clientId: "transfer-fixture",
  });
  await producer.start();
  async function publish(scope, fact) {
    await producer.append(kafkaProducerLane(scope.sessionId, 4), {
      factId: fact.factId,
      sessionId: scope.sessionId,
      value: encodeWorkspaceFact(fact),
    });
  }
  function nativeCommit(scope, commit) {
    return {
      kind: "durable_commit",
      scope,
      commit,
      factId: randomUUID(),
      occurredAt: new Date().toISOString(),
      tools: [],
      origins: [],
      display: [],
      cancellations: [],
    };
  }
  for (const { scope } of jobs) {
    await publish(scope, writerStarted(scope));
    await publish(scope, nativeCommit(scope, commits[0]));
  }
  await until(
    () =>
      a.rt.projection.view.sessions.size === 4 &&
      partitions.every((p) => a.counts.get(p + "/1") === 1),
  );
  if (race) {
    await race.run({ a, member, producer, jobs });
  } else {
    const before = a.resets.length,
      bootstrap = a.recoveries.length;
    const b = await member("projector-b");
    const turnByPartition = new Map(
      jobs.map(({ scope }) => [kafkaProducerLane(scope.sessionId, 4), scope.runId]),
    );
    const restored = (member) =>
      member.owned().length === 2 &&
      member.owned().every((p) => member.rt.projection.view.sessions.has(turnByPartition.get(p)));
    await until(() => restored(a) && restored(b));
    const retained = a.owned(),
      moved = b.owned();
    assert.equal(new Set([...retained, ...moved]).size, 4);
    const oldReads = retained.map((p) => a.counts.get(p + "/1"));
    assert.deepEqual(oldReads, [1, 1], "Retained partitions must keep their live views");
    await b.reader.close();
    await until(() => a.owned().length === 4 && moved.every((p) => a.counts.get(p + "/1") === 2));
    assert.deepEqual(
      retained.map((p) => a.counts.get(p + "/1")),
      [1, 1],
    );
    for (const { scope } of jobs) await publish(scope, nativeCommit(scope, commits[1]));
    await until(() => partitions.every((p) => a.counts.get(p + "/2") === 1));
    const startRows = (
      await a.rt.store.pool.query(
        "select count(*)::int as n from messages where opening_writer_id is not null",
      )
    ).rows[0].n;
    assert.equal(startRows, 4);
    console.log(
      JSON.stringify({
        partitions: 4,
        retained,
        moved,
        oldOwnerClearedViews: a.resets.slice(before).map((ids) => ids.length),
        oldOwnerRecovered: a.recoveries.slice(bootstrap),
        oldOwnerNativeReads: retained.map((p) => a.counts.get(p + "/1")),
        newOwnerNativeReads: moved.map((p) => b.counts.get(p + "/1")),
        startRows,
        freshReadsAfterReturn: partitions.map((p) => a.counts.get(p + "/2")),
      }),
    );
  }
} finally {
  await race?.release();
  await Promise.allSettled(members.map((m) => m.reader.close()));
  await registration?.close();
  await producer?.close();
  await admin?.disconnect();
  for (const m of members) await m.rt.store.db.destroy();
  await db?.destroy();
  await cluster?.close();
  await dbFixture.close();
}
