import { projectWriterSeal } from "./flow-seal.mjs";
import { settleSealRange } from "./seal-observer.mjs";
import { projectFixtureBoundary, observeFixtureSeal } from "./seal-observation-fixture.mjs";
import { historyScope } from "./open-segment-native.mjs";
import assert from "node:assert/strict";
import { fork } from "node:child_process";
import { randomUUID } from "node:crypto";
import { once } from "node:events";
import nativeKafka from "@confluentinc/kafka-javascript";
import { KafkaWorkerProducer, KafkaToolReplyPublisher } from "@pi-cloud/event-log";
import { BACKGROUND_CONTEXT as ctx } from "@earendil-works/chord/context";
import { IndependentSessionRuntime } from "./independent-session-runtime.mjs";
import { readIndependentRecovery } from "./native-recovery.mjs";
import { verifyTurnSettings } from "./turn-settings-acceptance.mjs";
import { waitingDelegation, resumeParent } from "./direct-delegation-worker.mjs";
import { encodeWorkspaceFact } from "./workspace-operations.mjs";
import { setTimeout as delay } from "node:timers/promises";
import { fileURLToPath } from "node:url";
import { it } from "vitest";
import pg from "pg";
import { sql } from "kysely";
import { createDatabase, runMigrations } from "@pi-cloud/database";
import { createPrivateTenant } from "../../../packages/control-plane/src/tenant-administration.ts";
import { registerTestWorker } from "../../../packages/control-plane/test/fixtures/registered-worker.ts";
import { installForkTables, setForkLayout } from "./fork-storage.mjs";
import { installPagingProjection } from "./flow-paging-fixture.mjs";
import { SessionLeaseExpiry } from "./independent-session-leases.mjs";
import { installIndependentFixture } from "./independent-session-schema-fixture.mjs";
const endpoint = process.env.PI_CLOUD_POSTGRES_INTEGRATION_URL;

async function actor(db, url, capacity = 1, transport = {}) {
  const workerId = randomUUID(),
    bootId = randomUUID();
  await db
    .insertInto("workers")
    .values({
      id: workerId,
      supervisor_id: workerId,
      boot_id: bootId,
      state: "ready",
      max_concurrent_sessions: capacity,
    })
    .execute();
  await registerTestWorker(db, workerId);
  const child = fork(
    fileURLToPath(new URL("./independent-session-worker.mjs", import.meta.url)),
    [],
    { execArgv: ["--import", "tsx"], stdio: ["ignore", "inherit", "inherit", "ipc"] },
  );
  const ended = once(child, "exit");
  async function receive(stage = "next worker event") {
    // Cold Node/tsx startup precedes the first IPC request. Keep the runtime
    // operation deadline independent of loading the test Worker executable.
    const timeout = AbortSignal.timeout(
      stage === "worker startup"
        ? 60000
        : stage === "send_message and PG input placement"
          ? 45000
          : 12000,
    );
    const incoming = once(child, "message", { signal: timeout });
    const [r] = await Promise.race([incoming, ended]).catch((error) => {
      if (timeout.aborted) throw new Error("Worker IPC deadline during " + stage, { cause: error });
      throw error;
    });
    assert(r && r.kind !== "error", r?.message ?? "Worker exited");
    return r;
  }
  function ask(m) {
    // This milestone includes an actual Tool round trip and placement on the
    // recovered Worker. Other IPC operations have their own shorter deadline.
    const result = receive(
      m.holdAfterPlacement ? "send_message and PG input placement" : (m.op ?? "worker startup"),
    );
    child.send(m);
    return result;
  }
  async function kill() {
    if (child.exitCode === null && child.signalCode === null) child.kill("SIGKILL");
    await ended;
  }
  try {
    await ask({ url, workerId, bootId, capacity, leaseDurationMs: 2400, ...transport });
    return { workerId, ask, receive, kill };
  } catch (error) {
    await kill();
    throw error;
  }
}

it.skipIf(!endpoint)(
  "independently claims, renews, fences and replaces delegated Session writers",
  async () => {
    const schema = "independent_" + randomUUID().replaceAll("-", "");
    const url = new URL(endpoint);
    url.searchParams.set("options", "-c search_path=" + schema + ",public");
    const db = createDatabase({ connectionString: endpoint });
    const pool = new pg.Pool({ connectionString: url.href }),
      store = new IndependentSessionRuntime({ pool, topic: "independent" }).store;
    const topic = "segment-" + randomUUID(),
      projection = new SessionLeaseExpiry(store.db, topic, 1);
    const actors = [];
    async function nextWorker(capacity) {
      const w = await actor(db, url.href, capacity);
      actors.push(w);
      return w;
    }
    let offset = 0n;
    const consume = (fact, apply = async () => {}) =>
      projectFixtureBoundary(projection, { fact, topic, partition: 0, offset: offset++ }, apply);
    const finish = (s) => ({
      kind: "work_finished",
      factId: randomUUID(),
      scope: s,
      agentId: "root",
      baseSequence: 0,
      nativeSequence: 0,
      terminal: { type: "turn.completed", payload: { stopReason: "stop" } },
      occurredAt: new Date().toISOString(),
    });
    try {
      await runMigrations(db, "up");
      const { tenantId: t } = await createPrivateTenant(db, {
        slug: schema.replaceAll("_", "-"),
        ownerDisplayName: "Test",
      });
      await pool.query("create schema " + schema);
      await installPagingProjection(pool);
      await installForkTables(pool);
      await setForkLayout(pool, true, false);
      await installIndependentFixture(pool);
      await pool.query(`create function check_seal_precedes_control() returns trigger language plpgsql as $$
        begin
          if not exists (select from turns t join session_leases l on l.lease_id=t.lease_id and l.tenant_id=t.tenant_id
            where t.flow_id=new.flow_id and t.tenant_id=new.tenant_id and t.lease_id=new.sealed_writer_id
            and t.state in ('running','cancel_requested') and l.released_at is null) then
            raise exception 'control was settled before execution history';
          end if;
          return new;
        end $$;
        create trigger check_first_seal after insert on messages for each row when (new.sealed_writer_id is not null)
        execute function check_seal_precedes_control()`);
      const parent = randomUUID(),
        turn = randomUUID();
      await store.register(t, [parent]);
      await pool.query(
        "insert into turns(id,tenant_id,flow_id,mailbox_position,state) values($1,$2,$3,1,'queued')",
        [turn, t, parent],
      );
      const a = await nextWorker(),
        b = await nextWorker(),
        c = await nextWorker();
      const p = (await a.ask({ op: "claim" })).scope;
      assert.equal(p.sessionId, parent);
      const original = {
        id: 10,
        conversationId: 1,
        kind: "pi.user",
        model: [{ role: "user", content: "parent evidence", timestamp: 1 }],
      };
      await pool.query(
        "insert into messages(tenant_id,flow_id,conversation_id,entry_id,role,commit_seq,ordinal,content,source_topic,source_partition,source_offset) values($1,$2,1,10,'user',1,0,$3,'lease-fixture',0,1)",
        [t, parent, JSON.stringify(original)],
      );
      const caller = { writer: p.writerId, run: turn },
        key = randomUUID();
      const child = await store.delegate(
        t,
        parent,
        { entry: 10, lane: 1, run: turn },
        key,
        "tests",
        "child task",
        "fixture",
        caller,
      );
      assert.equal(
        await store.delegate(
          t,
          parent,
          { entry: 10, lane: 1, run: turn },
          key,
          "tests",
          "child task",
          "fixture",
          caller,
        ),
        child,
      );
      const results = await Promise.all([b.ask({ op: "claim" }), c.ask({ op: "claim" })]);
      assert.equal(results.filter((v) => v.scope).length, 1);
      const ix = results.findIndex((v) => v.scope),
        childOwner = [b, c][ix],
        spare = [b, c][1 - ix],
        first = results[ix].scope;
      assert.equal(first.sessionId, child);
      assert.notEqual(first.writerId, p.writerId);
      const renewAt = async (id) =>
        (
          await pool.query("select renewed_at from session_leases where lease_id=$1", [id])
        ).rows[0].renewed_at.getTime();
      const prior = await renewAt(first.writerId);
      await a.kill();
      let seals = [];
      for (let i = 0; i < 90 && !seals.length; i++) {
        await delay(80);
        seals = await projection.expired();
      }
      assert.deepEqual(
        seals.map((s) => s.scope.writerId),
        [p.writerId],
      );
      assert((await renewAt(first.writerId)) > prior);
      assert.equal(
        (await spare.ask({ op: "claim" })).scope,
        null,
        "expiry alone cannot transfer ownership",
      );
      await assert.rejects(
        consume(seals[0], async () => {
          throw Error("checkpoint failed");
        }),
        /checkpoint failed/,
      );
      assert.equal((await spare.ask({ op: "claim" })).scope, null);
      // Fail *after* the effective seal INSERT, when control tries to make
      // the Turn claimable. The same source record must remain retryable.
      await pool.query(`create function reject_handoff() returns trigger language plpgsql as $$
        begin
          if not exists(select from messages where flow_id=old.flow_id and sealed_writer_id=old.lease_id) then
            raise exception 'missing effective seal';
          end if;
          raise exception 'control settlement interrupted';
        end $$;
        create trigger fail_control before update of state on turns for each row
        when (old.lease_id is not null and new.state='queued') execute function reject_handoff()`);
      const position = { fact: seals[0], topic, partition: 0, offset };
      assert.equal(await projectWriterSeal(projection, position, async () => {}), true);
      assert.equal(await consume({ ...seals[0], factId: randomUUID() }), false);
      await assert.rejects(
        observeFixtureSeal(store.db, position),
        /control settlement interrupted/,
      );
      assert.equal(
        (
          await pool.query("select from messages where flow_id=$1 and sealed_writer_id=$2", [
            parent,
            p.writerId,
          ])
        ).rowCount,
        1,
      );
      assert.equal(
        (
          await pool.query("select from session_leases where lease_id=$1 and released_at is null", [
            p.writerId,
          ])
        ).rowCount,
        1,
      );
      assert.equal((await spare.ask({ op: "claim" })).scope, null);
      await pool.query("drop trigger fail_control on turns");
      assert(
        !(await projection.expired()).some((f) => f.scope.writerId === p.writerId),
        "A visible seal does not need another publication",
      );
      await observeFixtureSeal(store.db, position);
      offset++;
      assert.equal(await consume(seals[0]), false);
      const parent2 = (await spare.ask({ op: "claim" })).scope;
      assert.equal(parent2.turnId, turn);
      assert.equal(parent2.fencingToken, p.fencingToken + 1);
      assert.equal(await consume(finish(p)), false);
      const d = await nextWorker();
      await childOwner.kill();
      seals = [];
      for (let i = 0; i < 90 && !seals.length; i++) {
        await delay(80);
        seals = await projection.expired();
      }
      assert.deepEqual(
        seals.map((s) => s.scope.writerId),
        [first.writerId],
      );
      assert.equal((await d.ask({ op: "claim" })).scope, null);
      assert.equal(await consume(seals[0]), true);
      const second = (await d.ask({ op: "claim" })).scope;
      assert.equal(second.turnId, first.turnId);
      assert.equal(second.sessionId, child);
      assert.equal(second.fencingToken, first.fencingToken + 1);
      assert.equal(await consume(finish(first)), false);
      const firstTerminal = { fact: finish(parent2), topic, partition: 0, offset: offset++ };
      assert.equal(await projectWriterSeal(projection, firstTerminal, async () => {}), true);
      const reply = await d.ask({ op: "answer" });
      assert(reply.history.includes("parent evidence"));
      assert(reply.history.includes("child task"));
      assert.equal(reply.text, "checked: child task");
      // The lease-only harness synthesizes terminal facts. Deliver its real
      // native input receipt before that boundary, like the RF3 projector.
      await pool.query("select segment_input_receipts($1,$2,$3)", [
        t,
        second.turnId,
        JSON.stringify([reply.placement]),
      ]);
      const lastTerminal = { fact: finish(second), topic, partition: 0, offset: offset++ };
      assert.equal(await projectWriterSeal(projection, lastTerminal, async () => {}), true);
      const dbStart = (
        await pool.query(
          "select (extract(epoch from pg_postmaster_start_time())*1000000)::bigint::text as started",
        )
      ).rows[0].started;
      const snapshot = { topic, databaseStart: dbStart };
      const bound = {
        partition: 0,
        replayFrom: "0",
        throughSealOffset: String(lastTerminal.offset),
      };
      const page = () => settleSealRange(store.db, snapshot, bound, () => true, 1);
      assert.equal(await page(), firstTerminal.offset);
      assert.equal(
        (
          await pool.query("select released_at from session_leases where lease_id=$1", [
            second.writerId,
          ])
        ).rows[0].released_at,
        null,
      );
      assert.equal(await page(), lastTerminal.offset);
      assert.equal(
        await settleSealRange(
          store.db,
          snapshot,
          { ...bound, throughSealOffset: String(firstTerminal.offset) },
          () => true,
        ),
        lastTerminal.offset,
      );
      assert.deepEqual(
        (await pool.query("select state from turns order by id")).rows.map((r) => r.state),
        ["completed", "completed"],
      );
      assert.equal(
        (
          await pool.query(
            "select count(*)::int n from session_leases where tenant_id=$1 and released_at is null",
            [t],
          )
        ).rows[0].n,
        0,
      );
    } finally {
      await Promise.allSettled(actors.map((w) => w.kill()));
      try {
        await pool.query("drop schema if exists " + schema + " cascade");
      } finally {
        await store.db.destroy();
        await db.destroy();
      }
    }
  },
  90000,
);

const brokers = process.env.PI_CLOUD_KAFKA_INTEGRATION_BROKERS?.split(",");
it.skipIf(!endpoint || !brokers).each(["branch", "fresh", "parent-handoff", "turn-settings"])(
  "executes the independent Session %s scenario through RF3",
  async (mode) => {
    const schema = "segment_log_" + randomUUID().replaceAll("-", "");
    const url = new URL(endpoint);
    url.searchParams.set("options", "-c search_path=" + schema + ",public");
    const db = createDatabase({ connectionString: endpoint });
    const pool = new pg.Pool({ connectionString: url.href }),
      topic = "segment-" + randomUUID();
    const rt = new IndependentSessionRuntime({
      pool,
      topic,
    });
    const admin = new nativeKafka.KafkaJS.Kafka({
      kafkaJS: { brokers, logLevel: nativeKafka.KafkaJS.logLevel.NOTHING },
    }).admin();
    const writer = new KafkaWorkerProducer({ brokers, topic, clientId: topic });
    const replies = new KafkaToolReplyPublisher(brokers, topic + "-returns");
    let returns, scheduler;
    const token = randomUUID() + randomUUID();
    const actors = [];
    let reader, parent, nativeParent, failed, reconciliation;
    const stopControl = new AbortController(),
      publishedSeals = new Map();
    const send = (f) =>
      writer.append(0, {
        factId: f.factId,
        sessionId: f.scope.piSessionId,
        value: encodeWorkspaceFact(f),
      });
    rt.inputs.publishStopFact = send;
    async function until(fn) {
      const stop = Date.now() + 18000;
      while (Date.now() < stop) {
        if (failed) throw failed;
        const v = await fn();
        if (v) return v;
        await delay(35);
      }
      throw Error("Timeout waiting for independent Session projection");
    }
    try {
      await runMigrations(db, "up");
      const tenant = await createPrivateTenant(db, {
        slug: schema.replaceAll("_", "-"),
        ownerDisplayName: "Test",
      });
      const t = tenant.tenantId;
      await pool.query("create schema " + schema);
      await installPagingProjection(pool);
      await installForkTables(pool);
      await setForkLayout(pool, true, false);
      await installIndependentFixture(pool);
      assert.equal(
        (
          await pool.query(
            "select count(*)::int n from information_schema.columns where table_schema=$1 and table_name='turns' and column_name like 'projection_%'",
            [schema],
          )
        ).rows[0].n,
        0,
      );
      await admin.connect();
      await admin.createTopics({
        topics: [
          {
            topic,
            numPartitions: 1,
            replicationFactor: 3,
            configEntries: [{ name: "min.insync.replicas", value: "2" }],
          },
        ],
      });
      await writer.start();
      await replies.start();
      returns = await rt.serveDelegations({
        connectionString: url.href,
        publish: (dest, r) => replies.publish(dest, r),
        token,
      });
      rt.connectDelegations(returns.url, token);
      // Inspect the real broker records observed by this Projector, deduplicating
      // by position when a test deliberately restarts the reader.
      const observed = new Map(),
        consume = rt.consume.bind(rt);
      rt.consume = (record, ...args) => {
        for (const w of record.fact.commit?.writes ?? [])
          if (w.type === "submission" && w.value.requestId) {
            const key = w.value.requestId,
              positions = observed.get(key) ?? new Map();
            positions.set(String(record.offset) + "/" + w.value.status, w.value.status);
            observed.set(key, positions);
          }
        return consume(record, ...args);
      };
      const newReader = (id) =>
        rt.reader({
          brokers,
          clientId: id,
          groupId: topic,
          onError: (e) => {
            failed = e;
          },
        });
      rt.startSealObserver();
      reader = newReader(topic);
      await reader.start();
      await reader.waitForPartition(0);
      reconciliation = rt.leases.reconcile({
        signal: stopControl.signal,
        intervalMs: 100,
        publish: async (partition, f) => {
          assert.equal(partition, 0);
          await send(f);
          publishedSeals.set(f.scope.writerId, f);
        },
      });
      reconciliation.catch((e) => {
        failed = e;
      });
      if (mode === "turn-settings") {
        scheduler = await rt.serveScheduler({ connectionString: url.href, token, tickMs: 300 });
        await verifyTurnSettings({
          rt,
          pool,
          db,
          tenant,
          token,
          until,
          newWorker: async () => {
            const w = await actor(db, url.href, 1, {
              topic,
              brokers,
              scheduler: { url: scheduler.url, token },
              historyCache: { minBytes: 1 },
            });
            actors.push(w);
            return w;
          },
        });
        return;
      }
      const parentSession = randomUUID(),
        parentInput = randomUUID();
      await rt.store.register(t, [parentSession]);
      await rt.inputs.admit({
        tenant: t,
        session: parentSession,
        sender: tenant.ownerUserId,
        id: parentInput,
        source: "user",
        mode: "input",
        text: "Delegate",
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
          max_concurrent_sessions: 1,
        })
        .execute();
      await registerTestWorker(db, workerId);
      parent = rt.worker({ workerId, bootId, capacity: 1, leaseDurationMs: 12000 });
      const job = await parent.claimNext();
      const parentRun = job.scope.turnId;
      assert.equal((await rt.inputs.selectAt(job.scope, "start")).id, parentInput);
      nativeParent = await waitingDelegation(
        job.scope,
        mode === "parent-handoff" ? "branch" : mode,
        "review",
        parentInput,
        true,
      );
      scheduler = await rt.serveScheduler({ connectionString: url.href, token, tickMs: 60000 });
      const directed = { topic, brokers, scheduler: { url: scheduler.url, token } };
      const one = await actor(db, url.href, 1, directed);
      actors.push(one);
      await until(() => scheduler.snapshot().waiting === 1);
      for (const f of nativeParent.prefix) await send(f);
      const child = await until(
        async () =>
          (
            await pool.query(
              "select s.id,r.id as turn from sessions s join turns r on r.flow_id=s.flow_id and r.tenant_id=s.tenant_id where s.parent_session_id=$1",
              [parentSession],
            )
          ).rows[0],
      );
      const first = (await one.ask({ op: "claimed" })).scope;
      assert.equal(first.sessionId, child.id);
      if (mode === "parent-handoff") {
        // The child is already running on one. Stop the actual parent harness and
        // its renewer; the successor opens a different boot reply mailbox.
        const oldTopic = nativeParent.replyTopic;
        await parent.close();
        await nativeParent.close();
        nativeParent = undefined;
        await until(() => publishedSeals.get(job.scope.writerId));
        await until(
          async () =>
            (await pool.query("select 1 from turns where id=$1 and state='queued'", [parentRun]))
              .rowCount,
        );
        const id = randomUUID(),
          boot = randomUUID();
        await db
          .insertInto("workers")
          .values({
            id,
            supervisor_id: id,
            boot_id: boot,
            state: "ready",
            max_concurrent_sessions: 1,
          })
          .execute();
        await registerTestWorker(db, id);
        parent = rt.worker({ workerId: id, bootId: boot, capacity: 1, leaseDurationMs: 12000 });
        const replacement = await parent.claimNext(),
          scope = replacement.scope;
        assert.equal(scope.turnId, parentRun);
        assert.equal(scope.fencingToken, job.scope.fencingToken + 1);
        const family = await readIndependentRecovery(
          rt.store.db,
          historyScope(scope, replacement.flow_id),
          topic,
        );

        const restored = resumeParent(
          pool,
          rt.store.db,
          topic,
          scope,
          family,
          oldTopic,
          child.id,
          false,
          { publish: send, authority: replacement.authority },
          parentInput,
        );
        restored.catch((e) => {
          failed = e;
        });
        await until(
          async () =>
            (
              await pool.query(
                "select 1 from subagent_deliveries where writer=$1 and value->>'text' like '%' || $2 || '%' and destination<>$3",
                [scope.writerId, child.id, oldTopic],
              )
            ).rowCount,
        );
        const end = await restored;
        assert.equal(end.results.length, 1);
        assert(JSON.stringify(end.results).includes(child.id));
        await send({
          kind: "work_finished",
          scope,
          agentId: "root",
          factId: randomUUID(),
          nativeSequence: end.sequence,
          baseSequence: 0,
          terminal: { type: "turn.completed", payload: { stopReason: "stop" } },
          occurredAt: new Date().toISOString(),
        });
        await until(
          async () =>
            (await pool.query("select 1 from turns where id=$1 and state='completed'", [parentRun]))
              .rowCount,
        );
        const answer = await one.ask({ op: "execute" });
        assert(!answer.resumed);
        await until(
          async () =>
            (
              await pool.query(
                "select count(*)::int n from turns where tenant_id=$1 and state='completed'",
                [t],
              )
            ).rows[0].n === 2,
        );
        assert.equal(
          (
            await pool.query(
              "select count(*)::int n from session_leases where tenant_id=$1 and pi_session_id=$2",
              [t, child.id],
            )
          ).rows[0].n,
          1,
        );
        return;
      }
      const model = await one.ask({ op: "execute", hold: true });
      assert.equal(model.history.includes("New parent summary"), mode === "branch");
      assert(!model.history.includes("Earlier context"));
      if (mode === "branch") {
        await until(
          async () =>
            (
              await pool.query(
                "select source_offset from messages where flow_id=(select flow_id from turns where id=$1) and source_writer_id is not null",
                [child.turn],
              )
            ).rowCount,
        );
        await reader.close();
        rt.reset();
        reader = newReader(topic + "-replacement");
        await reader.start();
        await reader.waitForPartition(0);
      }
      // Lose the owner between PG handoff and the native submit. Withdrawal
      // is settled by the projected seal before a successor is eligible.
      const retryId = randomUUID(),
        lostId = randomUUID(),
        human = randomUUID();
      if (mode === "fresh") {
        await rt.inputs.admit({
          tenant: t,
          session: child.id,
          id: lostId,
          source: "user",
          sender: human,
          mode: "steer",
          text: "never deliver",
        });
        assert.equal((await rt.inputs.selectAt(first, "postTools", 700))?.id, lostId);
        assert((await rt.inputs.withdraw(t, child.id, human, lostId)).withdrawing);
        await rt.inputs.admit({
          tenant: t,
          session: child.id,
          id: retryId,
          sender: human,
          source: "user",
          mode: "steer",
          text: "survive unpublished reservation",
        });
        assert.equal((await rt.inputs.selectAt(first, "postTools", 701)).id, retryId);
      }
      await one.kill();
      const two = await actor(db, url.href, 1, directed);
      actors.push(two);
      await until(() => publishedSeals.get(first.writerId));
      const second = (await two.ask({ op: "claimed" })).scope;
      if (mode === "fresh")
        assert.equal(
          (await pool.query("select state from user_or_agent_messages where id=$1", [lostId]))
            .rows[0].state,
          "withdrawn",
        );
      assert.equal(second.turnId, first.turnId);
      assert.equal(second.fencingToken, first.fencingToken + 1);
      if (mode === "fresh") {
        const {
          rows: [retry],
        } = await pool.query("select state,boundary_task from user_or_agent_messages where id=$1", [
          retryId,
        ]);
        assert.deepEqual(retry, { state: "pending", boundary_task: null });
      }
      // The old boot can still put bytes into Kafka. Its receipt cannot append
      // a body, start a tool or settle the new owner's Run.
      await send({
        kind: "durable_commit",
        scope: first,
        factId: randomUUID(),
        occurredAt: new Date().toISOString(),
        commit: {
          seq: 1,
          nextId: 110002,
          writes: [
            {
              type: "entry",
              value: {
                kind: "pi.user",
                id: 110001,
                conversationId: 1,
                model: [{ role: "user", content: "late obsolete writer", timestamp: 1 }],
              },
            },
          ],
        },
        origins: [],
        tools: [],
        cancellations: [],
        display: [],
      });
      let successor = two;
      if (mode === "fresh") {
        await two.kill();
        await until(() => publishedSeals.get(second.writerId));
        await until(
          async () =>
            (await pool.query("select 1 from turns where id=$1 and state='queued'", [child.turn]))
              .rowCount,
        );
        successor = await actor(db, url.href, 1, directed);
        actors.push(successor);
        const third = (await successor.ask({ op: "claimed" })).scope;
        assert.equal(third.turnId, first.turnId);
        assert.equal(third.fencingToken, second.fencingToken + 1);
      }
      const steerIds = [randomUUID(), randomUUID()];
      if (mode === "branch") {
        for (const [i, id] of steerIds.entries())
          await rt.inputs.admit({
            tenant: t,
            session: child.id,
            sender: human,
            id,
            source: "user",
            mode: "steer",
            text: "boundary-steer-" + i,
          });
        await until(
          async () =>
            (
              await pool.query(
                "select 1 from user_or_agent_messages where id=$1 and steer_seen_epoch=$2",
                [steerIds[1], second.fencingToken],
              )
            ).rowCount,
        );
        const placed = await successor.ask({
          op: "execute",
          report: "Payment tests passed",
          holdAfterPlacement: true,
        });
        assert.equal(placed.kind, "at-boundary");
        await until(
          async () =>
            (
              await pool.query(
                "select 1 from messages where flow_id=(select flow_id from turns where id=$1) and source_input_id=$2",
                [child.turn, steerIds[0]],
              )
            ).rowCount,
        );
        await successor.kill();
        await until(() => publishedSeals.get(second.writerId));
        await until(
          async () =>
            (await pool.query("select 1 from turns where id=$1 and state='queued'", [child.turn]))
              .rowCount,
        );
        const lateAck = () =>
          pool.query(
            "select acknowledge_segment_steer(w.id,w.boot_id,$1,m.steer_notice) from workers w,user_or_agent_messages m where w.id=$2 and m.id=$3",
            [second.writerId, two.workerId, steerIds[1]],
          );
        await lateAck();
        assert.equal(
          (
            await pool.query("select steer_seen_epoch from user_or_agent_messages where id=$1", [
              steerIds[1],
            ])
          ).rows[0].steer_seen_epoch,
          null,
        );
        successor = await actor(db, url.href, 1, directed);
        actors.push(successor);
        const takeover = (await successor.ask({ op: "claimed" })).scope;
        assert.equal(takeover.fencingToken, second.fencingToken + 1);
        await until(
          async () =>
            (
              await pool.query(
                "select 1 from user_or_agent_messages where id=$1 and steer_seen_epoch=$2",
                [steerIds[1], takeover.fencingToken],
              )
            ).rowCount,
        );
        await lateAck();
        assert.equal(
          Number(
            (
              await pool.query("select steer_seen_epoch from user_or_agent_messages where id=$1", [
                steerIds[1],
              ])
            ).rows[0].steer_seen_epoch,
          ),
          takeover.fencingToken,
        );
      }
      const completed = await successor.ask({ op: "execute" });
      if (mode === "branch")
        await until(
          async () =>
            (
              await pool.query(
                "select 1 from user_or_agent_messages where session_id=$1 and sender_id=$2 and source='agent' and mode='follow_up' and body='Payment tests passed'",
                [parentSession, child.id],
              )
            ).rowCount,
        );
      assert.equal(
        (
          await pool.query(
            "select 1 from messages where flow_id=(select flow_id from turns where id=$1) and entry_id=110001",
            [child.turn],
          )
        ).rowCount,
        0,
      );
      if (mode === "fresh")
        await until(
          async () =>
            (
              await pool.query(
                "select 1 from user_or_agent_messages where id=$1 and state='withdrawn' and not withdrawing",
                [lostId],
              )
            ).rowCount,
        );
      assert.equal(completed.resumed, true);
      // A steer that missed the last tool round stays in the Session mailbox.
      // Only the next directed claim may adopt it as a new Turn's first input.
      const missed = mode === "fresh" ? retryId : steerIds[1];
      assert(!observed.has(missed));
      await successor.ask({ op: "release" });
      const next = (await successor.ask({ op: "claimed" })).scope;
      assert.equal(next.sessionId, child.id);
      assert.notEqual(next.turnId, child.turn);
      await successor.ask({ op: "execute" });
      const {
        rows: [nextMail],
      } = await pool.query("select turn_id,starts_turn from user_or_agent_messages where id=$1", [
        missed,
      ]);
      assert.equal(nextMail.turn_id, next.turnId);
      assert(nextMail.starts_turn);
      if (mode === "fresh") {
        await until(() => observed.get(retryId)?.size === 2);
        assert(!observed.has(lostId));
        assert.deepEqual([...observed.get(retryId).values()], ["placed", "done"]);
      } else
        for (const id of steerIds) {
          await until(() => observed.get(id)?.size === 2);
          assert.deepEqual([...observed.get(id).values()], ["placed", "done"]);
        }
      if (mode === "branch") {
        assert(
          completed.history.includes("boundary-steer-0") &&
            !completed.history.includes("boundary-steer-1"),
        );
        const rows = await until(async () => {
          const { rows } = await pool.query(
            "select state,boundary_task from user_or_agent_messages where id=any($1::uuid[]) order by position",
            [steerIds],
          );
          return (
            rows.length === steerIds.length && rows.every((mail) => mail.state === "placed") && rows
          );
        });
        assert.equal(rows[0].state, "placed");
        assert(rows[0].boundary_task);
        assert.equal(rows[1].state, "placed");
        assert.equal(rows[1].boundary_task, null);
      } else assert.deepEqual(completed.history, model.history);
      await until(
        async () =>
          (
            await pool.query(
              "select 1 from subagent_deliveries where value->>'text' like '%' || $1 || '%' and sent",
              [child.id],
            )
          ).rowCount,
      );
      await nativeParent.root.waitForIdle(ctx);
      const outcome = await nativeParent.submission.wait(ctx);
      assert.equal(outcome.status, "done");
      const canonical = nativeParent.facts
        .flatMap((f) => f.commit.writes)
        .filter((w) => w.type === "entry" && w.value.kind === "pi.tool-result");
      assert.equal(canonical.length, 1);
      assert(JSON.stringify(canonical[0]).includes(child.id));
      assert(!JSON.stringify(canonical[0]).includes("independent answer"));
      for (const f of nativeParent.facts.slice(nativeParent.prefix.length)) await send(f);
      await send({
        kind: "work_finished",
        factId: randomUUID(),
        scope: job.scope,
        agentId: "root",
        nativeSequence: nativeParent.facts.at(-1).commit.seq,
        baseSequence: 0,
        terminal: { type: "turn.completed", payload: { stopReason: "stop" } },
        occurredAt: new Date().toISOString(),
      });
      await until(
        async () =>
          (
            await pool.query(
              "select count(*)::int n from turns where tenant_id=$1 and state='completed'",
              [t],
            )
          ).rows[0].n === 3,
      );
      const { rows: boundaries } = await pool.query(
        `select sealed_writer_id as writer, (content::jsonb->>'fencingToken')::bigint as epoch
         from messages where flow_id=(select flow_id from turns where id=$1) and source_offset<= (select output_seal_offset from turns where id=$1) and source_offset>coalesce((select max(p.output_seal_offset) from turns t join turns p on p.tenant_id=t.tenant_id and p.flow_id=t.flow_id and p.mailbox_position<t.mailbox_position where t.id=$1),-1) and sealed_writer_id is not null order by source_offset`,
        [child.turn],
      );
      assert.equal(boundaries.length, 3);
      assert.equal(boundaries[0].writer, first.writerId);
      assert.deepEqual(
        boundaries.map((b) => Number(b.epoch)),
        [first.fencingToken, first.fencingToken + 1, first.fencingToken + 2],
      );
      assert.equal(
        (
          await pool.query(
            "select count(*)::int n from messages where flow_id=(select flow_id from turns where id=$1) and source_offset<= (select output_seal_offset from turns where id=$1) and source_offset>coalesce((select max(p.output_seal_offset) from turns t join turns p on p.tenant_id=t.tenant_id and p.flow_id=t.flow_id and p.mailbox_position<t.mailbox_position where t.id=$1),-1) and role='user'",
            [child.turn],
          )
        ).rows[0].n,
        mode === "branch" ? 2 : 1,
      );
    } finally {
      await Promise.allSettled(actors.map((w) => w.kill()));
      await scheduler?.close();
      stopControl.abort();
      await reconciliation;
      await parent?.close();
      await nativeParent?.close();
      await rt.sealObserver?.close();
      await reader?.close();
      await rt.subagents?.close();
      await returns?.close();
      await writer.close();
      await replies.close();
      try {
        await admin.deleteTopics({ topics: [topic] });
      } finally {
        await admin.disconnect();
        await pool.query("drop schema if exists " + schema + " cascade");
        await rt.store.db.destroy();
        await db.destroy();
      }
    }
  },
  150000,
);

it.skipIf(!endpoint)(
  "uses the ordinary Worker slots for nested children and preserves Session epochs after pruning",
  async () => {
    const schema = "segment_slots_" + randomUUID().replaceAll("-", ""),
      url = new URL(endpoint);
    url.searchParams.set("options", "-c search_path=" + schema + ",public");
    const db = createDatabase({ connectionString: endpoint }),
      pool = new pg.Pool({ connectionString: url.href });
    const runtime = new IndependentSessionRuntime({ pool, topic: "slots", partitions: 1 }),
      store = runtime.store;
    const workerId = randomUUID(),
      bootId = randomUUID();
    const worker = runtime.worker({ workerId, bootId, capacity: 2, leaseDurationMs: 6000 });
    const token = randomUUID() + randomUUID(),
      abort = new AbortController();
    let scheduler;
    const jobs = [],
      releases = [],
      finished = [];
    let server,
      offset = 0n;
    const callers = (job) => ({ run: job.id, writer: job.scope.writerId });
    async function waitCount(n) {
      for (let i = 0; jobs.length < n && i < 300; i++) await delay(15);
      assert.equal(jobs.length, n);
    }
    async function close(job, entry) {
      const fact = {
        kind: "work_finished",
        factId: randomUUID(),
        scope: job.scope,
        agentId: "root",
        nativeSequence: 1,
        baseSequence: 0,
        terminal: { type: "turn.completed", payload: { stopReason: "stop" } },
        occurredAt: new Date().toISOString(),
      };
      assert(
        await projectFixtureBoundary(
          runtime.leases,
          { fact, topic: "slots", partition: 0, offset: offset++ },
          async (tx) => {
            const value = {
              id: entry,
              conversationId: 1,
              kind: "pi.assistant",
              model: [{ role: "assistant", stopReason: "stop", timestamp: 0, content: [] }],
            };
            await sql`insert into messages(tenant_id,flow_id,conversation_id,entry_id,role,commit_seq,ordinal,content,source_topic,source_partition,source_offset)
        values(${job.tenant_id}::uuid,${job.flow_id}::uuid,1,${entry},'assistant',1,0,${JSON.stringify(value)},'slots',0,${String(offset - 1n)}::bigint)`.execute(
              tx,
            );
            return { version: fact.factId, seq: 1, nextId: entry + 1 };
          },
        ),
      );
      releases[jobs.indexOf(job)].resolve();
    }
    try {
      await runMigrations(db, "up");
      const { tenantId: t } = await createPrivateTenant(db, {
        slug: schema.replaceAll("_", "-"),
        ownerDisplayName: "Test",
      });
      await pool.query("create schema " + schema);
      await installPagingProjection(pool);
      await installForkTables(pool);
      await setForkLayout(pool, true, false);
      await installIndependentFixture(pool);
      await db
        .insertInto("workers")
        .values({
          id: workerId,
          supervisor_id: workerId,
          boot_id: bootId,
          state: "ready",
          max_concurrent_sessions: 2,
        })
        .execute();
      await registerTestWorker(db, workerId);
      const root = randomUUID();
      await store.register(t, [root]);
      async function enqueue(flow, pos) {
        const id = randomUUID();
        await pool.query(
          "insert into turns(id,tenant_id,flow_id,mailbox_position,state) values($1,$2,$3,$4,'queued')",
          [id, t, flow, pos],
        );
        return id;
      }
      scheduler = await runtime.serveScheduler({ connectionString: url.href, token });
      server = worker.serve({
        scheduler: { url: scheduler.url, token },
        signal: abort.signal,
        onError: (e) => {
          finished.push(e);
        },
        execute: async (job) => {
          // This scheduling-only fixture stands in for Pi's first input placement.
          const m = await runtime.inputs.selectAt(job.scope, "start");
          if (m)
            await pool.query("select segment_input_receipts($1,$2,$3)", [
              job.tenant_id,
              job.id,
              JSON.stringify([{ id: m.id, state: "placed", native_id: 2 }]),
            ]);
          jobs.push(job);
          const r = Promise.withResolvers();
          releases.push(r);
          await r.promise;
        },
      });
      await enqueue(root, 1);
      await waitCount(1);
      const child = await store.delegate(
        t,
        root,
        null,
        randomUUID(),
        "research",
        "research",
        "fixture",
        callers(jobs[0]),
      );
      await waitCount(2);
      const grand = await store.delegate(
        t,
        child,
        null,
        randomUUID(),
        "notes",
        "notes",
        "fixture",
        callers(jobs[1]),
      );
      assert.equal(await worker.claimNext(), undefined);
      assert.equal(jobs[1].family_id, root);
      await close(jobs[0], 6);
      await waitCount(3);
      assert.equal(jobs[2].logical_id, grand);
      assert.equal(jobs[2].parent_session_id, child);
      assert.equal(jobs[2].family_id, root);
      await close(jobs[2], 8);
      await close(jobs[1], 7);
      const flow = await store.retire(t, child, { run: jobs[1].id, lane: 1, entry: 7 });
      const later = await enqueue(flow, 1);
      await waitCount(4);
      assert.equal(jobs[3].id, later);
      assert.equal(jobs[3].logical_id, child);
      assert.equal(jobs[3].flow_id, flow);
      assert.equal(jobs[3].scope.fencingToken, jobs[1].scope.fencingToken + 1);
      assert.equal(
        (
          await pool.query(
            "select count(*)::int n from session_leases where tenant_id=$1 and released_at is null",
            [t],
          )
        ).rows[0].n,
        1,
      );
      await close(jobs[3], 9);
      assert.deepEqual(finished, []);
    } finally {
      abort.abort();
      for (const r of releases) r.resolve();
      await server;
      await worker.close();
      await scheduler?.close();
      await pool.query("drop schema if exists " + schema + " cascade");
      await store.db.destroy();
      await db.destroy();
    }
  },
  60000,
);
