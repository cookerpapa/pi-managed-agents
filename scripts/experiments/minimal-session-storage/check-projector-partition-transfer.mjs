import { KafkaDraftLog } from "./kafka-draft-log.mjs";
import { ExecutionLogTopic } from "../../../packages/runtime-core/src/execution-log-topic.ts";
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
import { migrateHistoricalFixture as migrate } from "../../serving/independent-session/migrate.mjs";
import { paths } from "../../serving/independent-session/config.mjs";
import { testPostgres } from "../../lib/test-postgres.mjs";
import { testKafka } from "../../lib/test-kafka.mjs";
import { IndependentSessionRuntime } from "./historical-session-fixture.mjs";
import { FamilyPresentation } from "./family-presentation.mjs";
import { captureNativeUsage } from "./native-usage-fixture.mjs";
import { encodeWorkspaceFact } from "./workspace-operations.mjs";

const order = process.argv[2];
assert(
  !order ||
    [
      "before-read",
      "after-read",
      "replacement-first",
      "after-seal",
      "observed-seal-window",
      "draft-first",
      "shared-drafts",
      "shared-rotated-seal",
      "quiet-native-cut",
    ].includes(order),
  "Unknown handoff trial",
);
assert(process.argv.length <= (order ? 3 : 2));
const dbFixture = await testPostgres({}, { crashable: order === "observed-seal-window" });
let holdBeforeProjection;
let race;
let cluster, db, registration, producer, admin, sourceLog;
let holdDraft, unblockDraft, uncertainDraftProducer;
const members = [];
const topic = "pma.segment.transfer-" + randomUUID();
const partitions = [0, 1, 2, 3];
async function until(check) {
  const timeout = AbortSignal.timeout(45000);
  while (!(await check())) await delay(45, undefined, { signal: timeout });
}
try {
  cluster = await testKafka({});
  await migrate({ url: dbFixture.url, topic, partitions: partitions.length });
  db = createDatabase({ connectionString: dbFixture.url });
  admin = new native.KafkaJS.Kafka({
    kafkaJS: { brokers: cluster.brokers, logLevel: native.KafkaJS.logLevel.NOTHING },
  }).admin();
  await admin.connect();
  if (["shared-drafts", "shared-rotated-seal"].includes(order)) {
    sourceLog = new ExecutionLogTopic(
      {
        topic,
        brokers: cluster.brokers,
        partitions: 4,
        replicas: 3,
        clientId: "draft-source",
        independentSessionLog: true,
      },
      7 * 86400000,
    );
    await sourceLog.start();
  } else
    await admin.createTopics({
      topics: [{ topic, numPartitions: partitions.length, replicationFactor: 3 }],
    });
  if (
    order &&
    !["observed-seal-window", "draft-first", "quiet-native-cut", "shared-drafts"].includes(order)
  ) {
    const { openRecordRace } = await import("./projector-record-race.mjs");
    race = await openRecordRace(
      dbFixture.url,
      order === "shared-rotated-seal" ? "after-seal" : order,
    );
  }
  async function member(id) {
    const pool = new pg.Pool({
      connectionString: paths(dbFixture.url).write,
      application_name: id,
    });
    const rt = new IndependentSessionRuntime({ pool, topic, partitions: partitions.length });
    if (sourceLog) {
      rt.draftLog = await KafkaDraftLog.start(sourceLog, {
        topic,
        brokers: cluster.brokers,
        partitions: 4,
        replicas: 3,
      });
      const open = rt.draftLog.open.bind(rt.draftLog);
      rt.draftLog.open = (options) =>
        open({
          ...options,
          commit: async (...args) => {
            if (id === "projector-a" && holdDraft) await holdDraft;
            if (!options.current()) throw Error("Test retired draft owner");
            return options.commit(...args);
          },
        });
    }
    const displayed = new Map();
    if (["draft-first", "shared-drafts"].includes(order))
      rt.browser = {
        accept: (_tenant, e) => {
          if (e.type === "assistant.text.delta")
            displayed.set(e.sessionId, (displayed.get(e.sessionId) ?? "") + e.payload.text);
        },
        cover: () => {},
        reset: () => displayed.clear(),
      };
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
      await holdBeforeProjection?.(id, pool, r);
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
      displayed,
      owned: () => partitions.filter((p) => reader.ownsPartition(p)),
    };
    if (race) rt.startSealObserver();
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
  const sessionIds = [...sessions.values()];
  if (["draft-first", "quiet-native-cut", "shared-drafts"].includes(order)) {
    const p = kafkaProducerLane(sessionIds[0], 4);
    do {
      sessionIds[1] = randomUUID();
    } while (kafkaProducerLane(sessionIds[1], 4) !== p);
  }
  await a.rt.store.register(tenantId, sessionIds);
  for (const session of sessionIds)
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
    return producer.append(kafkaProducerLane(scope.sessionId, 4), {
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
  if (order === "quiet-native-cut") {
    const partition = kafkaProducerLane(sessionIds[0], 4);
    const writes = [];
    for (const id of sessionIds.slice(0, 2)) {
      const { scope } = jobs.find((j) => j.scope.sessionId === id);
      const input = await a.rt.inputs.selectAt(scope, "start");
      const { commits } = await captureNativeUsage(input.id, 1);
      const display = new FamilyPresentation();
      display.bind(1, scope);
      writes.push(async (n) => {
        const commit = commits[n - 1],
          view = display.prepare(commit);
        if (n === 5) {
          assert.deepEqual(
            commit.writes.map((w) => [w.type, w.content?.ops]),
            [["document.change", [["s", ["generation"], { attempt: 1 }]]]],
          );
          assert(
            !view.display.some((d) =>
              d.events.some((e) => e.event.type === "assistant.text.delta"),
            ),
          );
        }
        await publish(scope, { ...nativeCommit(scope, commit), display: view.display });
        view.confirmed();
      });
    }
    for (let n = 1; n <= 3; n++) {
      await writes[0](n);
      await writes[1](n);
    }
    await writes[0](4);
    await writes[0](5);
    await writes[1](4);
    await a.reader.waitForPartition(partition, 30000, 8n);
    const inspect = () =>
      a.rt.store.pool.query(
        `select t.id,max(m.commit_seq)::int as stable_seq,
        count(*) filter(where m.role='pma.interrupted-text')::int as interrupted
      from turns t join messages m on m.run_id=t.id where t.session_id=any($1::uuid[]) group by t.id`,
        [sessionIds.slice(0, 2)],
      );
    const before = (await inspect()).rows;
    assert.equal(before.length, 2);
    assert(before.every((r) => r.stable_seq === 4 && r.interrupted === 0));
    assert.equal(
      (
        await a.rt.store.pool.query("select retained_projection_next($1,$2)::int as n", [
          topic,
          partition,
        ])
      ).rows[0].n,
      9,
    );
    await a.reader.close();
    const b = await member("projector-b");
    await b.reader.waitForAssignedReplay();
    const measured = jobs.filter((j) => sessionIds.slice(0, 2).includes(j.scope.sessionId));
    await b.rt.store.pool.query(
      "update session_leases set valid_until=clock_timestamp() where lease_id=any($1::uuid[])",
      [measured.map((j) => j.scope.writerId)],
    );
    for (const seal of await b.rt.leases.expired()) await publish(seal.scope, seal);
    await b.reader.waitForPartition(partition, 30000, 10n);
    const values = Object.fromEntries(
      (
        await b.rt.store.pool.query(
          `select content::jsonb->>'sessionId' as session,(content::jsonb->>'nativeSequence')::int as seq
        from messages where sealed_writer_id=any($1::uuid[])`,
          [measured.map((j) => j.scope.writerId)],
        )
      ).rows.map((r) => [r.session, r.seq]),
    );
    assert.deepEqual(
      sessionIds.slice(0, 2).map((id) => values[id]),
      [5, 4],
    );
    console.log(
      JSON.stringify({
        scenario: order,
        pgNative: [4, 4],
        visibleText: [0, 0],
        pgNext: 9,
        quietSource: 7,
        cutoffs: [5, 4],
      }),
    );
  } else if (["draft-first", "shared-drafts"].includes(order)) {
    const scope = jobs.find((j) => j.scope.sessionId === sessionIds[0]).scope;
    const other = jobs.find((j) => j.scope.sessionId === sessionIds[1]).scope;
    const partition = kafkaProducerLane(scope.sessionId, 4);
    const present = new FamilyPresentation();
    present.bind(1, scope);
    const send = async (commit) => {
      const d = present.prepare(commit);
      await publish(scope, { ...nativeCommit(scope, commit), display: d.display });
      d.confirmed();
    };
    const init = commits[0];
    await send(init);
    await a.reader.waitForPartition(partition, 30000, 0n);
    const count = async () =>
      (
        await a.rt.store.pool.query("select count(*)::int as n from messages where run_id=$1", [
          scope.runId,
        ])
      ).rows[0].n;
    const baseRows = await count();
    const answer = commits
      .flatMap((c) => c.writes)
      .findLast((w) => w.type === "entry" && w.value.kind === "pi.assistant").value;
    const liveId = init.writes.find((w) => w.record?.kind === "pi.live").record.id;
    function partial(seq, text) {
      return {
        seq,
        nextId: init.nextId,
        writes: [
          {
            type: "document.change",
            id: liveId,
            content: {
              kind: "base",
              version: 1,
              value: {
                run: { taskId: answer.byTaskId },
                generation: {
                  attempt: 1,
                  message: { ...answer.model[0], content: [{ type: "text", text }] },
                },
              },
            },
          },
        ],
      };
    }
    await send(partial(2, "支付"));
    await a.reader.waitForPartition(partition, 30000, 1n);
    const bounds = async (m) =>
      (await m.rt.sealBounds()).partitions.find((b) => b.partition === partition);
    if (sourceLog) {
      await until(async () => (await bounds(a))?.draftThrough === "1");
      const gate = Promise.withResolvers();
      holdDraft = gate.promise;
      unblockDraft = gate.resolve;
    }
    await send(partial(3, "支付成功"));
    await publish(other, nativeCommit(other, init));
    await a.reader.waitForPartition(partition, 30000, 3n);
    assert.equal(await count(), baseRows);
    assert.equal(
      (
        await a.rt.store.pool.query("select retained_projection_next($1,$2)::int as n", [
          topic,
          partition,
        ])
      ).rows[0].n,
      4,
    );
    await a.reader.close();
    unblockDraft?.();
    await a.rt.closeDrafts();
    if (sourceLog) {
      // A broker-delivered chunk in an uncommitted transaction survives its
      // producer process long enough for the new incarnation to fence it.
      const tx = new native.Producer({
        "metadata.broker.list": cluster.brokers.join(","),
        "transactional.id": a.rt.draftLog.name + "-" + partition,
        acks: -1,
      });
      uncertainDraftProducer = tx;
      tx.on("event.error", () => {});
      const call = (f) => new Promise((ok, fail) => f((e, v) => (e ? fail(e) : ok(v))));
      await call((cb) => tx.connect({ timeout: 10000 }, cb));
      await call((cb) => tx.initTransactions(10000, cb));
      tx.setPollInterval(5);
      await call((cb) => tx.beginTransaction(cb));
      tx.produce(
        a.rt.draftLog.name,
        partition,
        Buffer.from("incomplete chunk"),
        Buffer.from("aborted"),
      );
      await call((cb) => tx.flush(10000, cb));
    }
    const b = await member("projector-b");
    await b.reader.waitForAssignedReplay();
    assert.equal(b.displayed.get(scope.sessionId), "支付成功");
    assert.equal(await count(), baseRows);
    const bound = await bounds(b);
    if (sourceLog) {
      assert.equal(bound.restoredDraftThrough, "1");
      assert.equal(bound.restoredDraftBlocks, 1);
      assert.equal(bound.adoptedDraftBlocks, 1);
      await b.rt.store.pool.query(
        "update session_leases set valid_until=clock_timestamp() where lease_id=$1",
        [scope.writerId],
      );
      const seal = (await b.rt.leases.expired()).find((f) => f.scope.writerId === scope.writerId);
      assert(seal);
      await publish(scope, seal);
      await b.reader.waitForPartition(partition, 30000, 4n);
      const { rows } = await b.rt.store.pool.query(
        "select content from messages where run_id=$1 and role='pma.interrupted-text'",
        [scope.runId],
      );
      assert.equal(rows.length, 1);
      assert.equal(JSON.parse(rows[0].content).blocks[0].text, "支付成功");
      await until(async () => (await bounds(b))?.draftThrough === "4");
      await b.reader.close();
      await b.rt.closeDrafts();
      const c = await member("projector-c");
      await c.reader.waitForAssignedReplay();
      assert.equal((await bounds(c)).restoredDraftBlocks, 0);
    }
    console.log(
      JSON.stringify({
        scenario: order,
        sharedThrough: bound.restoredDraftThrough ?? null,
        adopted: bound.adoptedDraftBlocks ?? 0,
        pgNext: 4,
        nativeReplayFrom: bound.replayFrom,
        draftPgWrites: 0,
        text: "支付成功",
        frozenAndRetired: !!sourceLog,
      }),
    );
  } else {
    for (const { scope } of jobs) {
      await publish(scope, nativeCommit(scope, commits[0]));
    }
    await until(
      () =>
        a.rt.projection.view.sessions.size === 4 &&
        partitions.every((p) => a.counts.get(p + "/0") === 1),
    );
    if (order === "observed-seal-window") {
      // Stage precisely the new intermediate state in the real serving schema:
      // history has the effective seal, control has not released this lease yet.
      // Nothing in this fixture decides that a replacement may claim it.
      const { scope } = jobs[0];
      const partition = kafkaProducerLane(scope.sessionId, partitions.length);
      await a.reader.close();
      const seal = {
        kind: "execution_seal",
        factId: randomUUID(),
        scope,
        agentId: "root",
        baseSequence: 0,
        recover: true,
        occurredAt: new Date().toISOString(),
      };
      const sealOffset = (await admin.fetchTopicOffsets(topic)).find(
        (row) => row.partition === partition,
      ).offset;
      await publish(scope, seal);
      const pool = a.rt.store.pool;
      const inserted = await pool.query(
        `insert into messages(tenant_id,pi_session_id,run_id,role,content,
        sealed_writer_id,source_topic,source_partition,source_offset)
      select t.tenant_id,t.session_id,t.id,'pma.writer-seal',$1,t.lease_id,$2,$3,$7
      from turns t where t.id=$4 and t.lease_id=$5 and t.fencing_token=$6 and t.state='running'`,
        [
          JSON.stringify({
            sealId: seal.factId,
            sessionId: scope.sessionId,
            fencingToken: scope.fencingToken,
            outcome: "worker_lost",
            nativeSequence: commits[0].seq,
            occurredAt: seal.occurredAt,
          }),
          topic,
          partition,
          scope.runId,
          scope.writerId,
          scope.fencingToken,
          sealOffset,
        ],
      );
      assert.equal(inserted.rowCount, 1);
      // Exercise the real daily collector while PG history has the seal but
      // control has not settled it. Roll back only this injected control step.
      const g = await pool.connect();
      try {
        await g.query("begin");
        const {
          rows: [{ flow }],
        } = await g.query("select session_id as flow from turns where tenant_id=$1 and id=$2", [
          scope.tenantId,
          scope.runId,
        ]);
        await g.query("insert into fork_gc(tenant_id,flow_id,not_before) values($1,$2,now())", [
          scope.tenantId,
          flow,
        ]);
        const collect = async () =>
          (await g.query("select collect_flow_batch($1) as processed", [scope.tenantId])).rows[0]
            .processed;
        assert.equal(await collect(), false);
        assert.equal(
          (
            await g.query("select from fork_gc where tenant_id=$1 and flow_id=$2", [
              scope.tenantId,
              flow,
            ])
          ).rowCount,
          1,
        );
        await g.query(
          "update session_leases set writer_seal_offset=$2,writer_sealed_at=now(),released_at=now() where lease_id=$1",
          [scope.writerId, sealOffset],
        );
        await g.query(
          "update turns set state='queued',lease_id=null,fencing_token=null where id=$1",
          [scope.runId],
        );
        assert.equal(await collect(), true);
      } finally {
        await g.query("rollback");
        g.release();
      }

      await publish(scope, nativeCommit(scope, commits[1]));
      const lateSeal = {
        kind: "work_finished",
        factId: randomUUID(),
        scope,
        agentId: "root",
        nativeSequence: commits[0].seq,
        baseSequence: 0,
        terminal: { type: "turn.completed", payload: { stopReason: "stop" } },
        occurredAt: new Date().toISOString(),
      };
      await publish(scope, lateSeal);
      await publish(scope, seal);
      // PG already exposes position 1. Hold the *preceding* source handler in SQL
      // while the replacement cold-replays. An index MAX would certify 1 too soon.
      const lock = await pool.connect();
      const key = 515203;
      let reached = false,
        b;
      try {
        await lock.query("select pg_advisory_lock($1)", [key]);
        holdBeforeProjection = async (id, pool, r) => {
          if (id === "projector-b" && r.partition === partition && r.offset === 0n) {
            reached = true;
            await pool.query("select pg_advisory_xact_lock($1)", [key]);
          }
        };
        b = await member("projector-b");
        await until(() => reached);
        assert(!(await b.rt.sealBounds()).partitions.some((p) => p.partition === partition));
      } finally {
        holdBeforeProjection = undefined;
        await lock.query("select pg_advisory_unlock($1)", [key]);
        lock.release();
      }
      await b.reader.waitForAssignedReplay();
      const boundOf = (s) => s.partitions.find((p) => p.partition === partition);
      const first = await b.rt.sealBounds();
      assert.equal(boundOf(first).throughSealOffset, String(sealOffset));
      assert.equal(boundOf(first).replayFrom, "0");
      assert.equal((await a.rt.sealBounds()).partitions.length, 0);
      // No new Kafka input. The old proof must disappear while the primary is
      // down, then the *same* effective source must be rediscovered after redo.
      await dbFixture.crash();
      await assert.rejects(b.rt.sealBounds());
      assert(!b.reader.ownsPartition(partition));
      await dbFixture.restart();
      let restored;
      await until(async () => {
        restored = await b.rt.sealBounds();
        return boundOf(restored)?.throughSealOffset === String(sealOffset);
      });
      assert.notEqual(first.databaseStart, restored.databaseStart);
      assert.notEqual(boundOf(first).assignment, boundOf(restored).assignment);
      // Disconnect only the scheduler LISTEN socket. PG, the idle pool and Kafka stay up.
      const scheduler = await b.rt.serveScheduler({
        connectionString: paths(dbFixture.url).write,
        token: randomUUID(),
      });
      try {
        let listener;
        await until(async () => {
          listener = (
            await pool.query(
              "select pid from pg_stat_activity where application_name like 'pma_segment_ready_%' and state='idle' and query like 'listen %pi_cloud_scoped_directories%'",
            )
          ).rows[0];
          return listener;
        });
        await pool.query("select pg_terminate_backend($1)", [listener.pid]);
        await until(async () => {
          const snapshot = await b.rt.sealBounds();
          const current = boundOf(snapshot);
          return (
            snapshot.databaseStart === restored.databaseStart &&
            current?.throughSealOffset === String(sealOffset) &&
            current.assignment !== boundOf(restored).assignment
          );
        });
      } finally {
        await scheduler.close();
      }
      await until(() => b.counts.has(partition + "/4"));
      assert(
        !b.rt.projection.view.sessions.has(scope.runId),
        "A cold Projector reopened a writer whose effective seal is already in history",
      );
      const {
        rows: [evidence],
      } = await pool.query(
        `select
      (select count(*)::int from messages where run_id=$1 and sealed_writer_id=$2 and source_offset=1) effective,
      (select count(*)::int from messages where run_id=$1 and source_offset in (2,4)) obsolete_writes,
      (select count(*)::int from messages where run_id=$1 and source_offset=3 and role='pma.late-seal' and content::jsonb->>'sealId'=$3) late,
      (select count(*)::int from turns t join session_leases l on t.lease_id=l.lease_id where t.id=$1 and
        t.lease_id=$2 and l.released_at is null and t.state='running') still_leased`,
        [scope.runId, scope.writerId, lateSeal.factId],
      );
      assert.deepEqual(evidence, { effective: 1, obsolete_writes: 0, late: 1, still_leased: 1 });
      // A fresh Projector must reject ordinary output using only messages,
      // including while the old control lease remains valid.
      await pool.query(
        "create role seal_history_reader; grant usage on schema pma_segments to seal_history_reader; grant select on messages to seal_history_reader",
      );
      const auditPool = new pg.Pool({
        connectionString: dbFixture.url,
        options: "-c role=seal_history_reader -c search_path=pma_segments,public",
      });
      const audit = new IndependentSessionRuntime({ pool: auditPool, topic, partitions: 4 });
      try {
        const check = async (s) =>
          audit.consume(
            { topic, partition, offset: 7n, fact: nativeCommit(s, commits[1]) },
            () => true,
            () => assert.fail("an obsolete or unopened generation requested dispatch"),
          );
        assert.equal(await check(scope), false);
        await pool.query("revoke select on messages from seal_history_reader");
        assert.equal(await check(scope), false);
      } finally {
        await audit.store.db.destroy();
      }
      console.log(
        JSON.stringify({
          scenario: order,
          ...evidence,
          heldPrefixWithheld: true,
          recoveredThrough: boundOf(restored).throughSealOffset,
          latestSource: 4,
          idlePostgresRestart: true,
          idleListenerReconnect: true,
        }),
      );
    } else if (race) {
      await race.run({
        a,
        member,
        producer,
        jobs,
        admin,
        topic,
        claimAfter: async (id) => {
          await jobs.find((j) => j.scope.sessionId === id).release();
          await a.rt.inputs.admit({
            tenant: tenantId,
            session: id,
            sender: ownerUserId,
            id: randomUUID(),
            source: "user",
            mode: "input",
            text: "After retention",
          });
          const [job] = await registration.claimBatch(1);
          assert.equal(job.scope.sessionId, id);
          return job.scope;
        },
      });
    } else {
      const before = a.resets.length,
        bootstrap = a.recoveries.length;
      const terms = async (m) =>
        new Map((await m.rt.sealBounds()).partitions.map((p) => [p.partition, p.assignment]));
      const initialTerms = await terms(a);
      assert.equal(initialTerms.size, 4);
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
      const aTerms = await terms(a),
        bTerms = await terms(b);
      for (const p of retained) assert.equal(aTerms.get(p), initialTerms.get(p));
      for (const p of moved) {
        assert(!aTerms.has(p));
        assert(bTerms.has(p));
        assert.notEqual(bTerms.get(p), initialTerms.get(p));
      }
      const oldReads = retained.map((p) => a.counts.get(p + "/0"));
      assert.deepEqual(oldReads, [1, 1], "Retained partitions must keep their live views");
      await b.reader.close();
      await until(() => a.owned().length === 4 && moved.every((p) => a.counts.get(p + "/0") === 2));
      assert.deepEqual(
        retained.map((p) => a.counts.get(p + "/0")),
        [1, 1],
      );
      await a.reader.waitForAssignedReplay();
      const returnedTerms = await terms(a);
      assert.equal(returnedTerms.size, 4);
      for (const p of retained) assert.equal(returnedTerms.get(p), initialTerms.get(p));
      for (const p of moved)
        assert(![initialTerms.get(p), bTerms.get(p)].includes(returnedTerms.get(p)));
      for (const { scope } of jobs) await publish(scope, nativeCommit(scope, commits[1]));
      await until(() => partitions.every((p) => a.counts.get(p + "/1") === 1));
      const writersWithHistory = (
        await a.rt.store.pool.query(
          "select count(distinct source_writer_id)::int as n from messages where source_writer_id is not null",
        )
      ).rows[0].n;
      assert.equal(writersWithHistory, 4);
      console.log(
        JSON.stringify({
          partitions: 4,
          retained,
          moved,
          oldOwnerClearedViews: a.resets.slice(before).map((ids) => ids.length),
          oldOwnerRecovered: a.recoveries.slice(bootstrap),
          oldOwnerNativeReads: retained.map((p) => a.counts.get(p + "/0")),
          newOwnerNativeReads: moved.map((p) => b.counts.get(p + "/0")),
          writersWithHistory,
          freshReadsAfterReturn: partitions.map((p) => a.counts.get(p + "/1")),
        }),
      );
    }
  }
} finally {
  unblockDraft?.();
  if (uncertainDraftProducer)
    await new Promise((r) => uncertainDraftProducer.disconnect(() => r()));
  await race?.release();
  await Promise.allSettled(members.map((m) => m.rt.sealObserver?.close()));
  await Promise.allSettled(members.map((m) => m.reader.close()));
  await Promise.allSettled(members.map((m) => m.rt.closeDrafts()));
  await sourceLog?.close();
  await registration?.close();
  await producer?.close();
  await admin?.disconnect();
  for (const m of members) await m.rt.store.db.destroy();
  await db?.destroy();
  await cluster?.close();
  await dbFixture.close();
}
