// Interrupt an accepted manual compaction during chat, then complete it on a cold Worker.
import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { setTimeout as delay } from "node:timers/promises";
import pg from "pg";
import native from "@confluentinc/kafka-javascript";
import {
  BACKGROUND_CONTEXT as ctx,
  awaitWithContext,
  withAbortSignal,
} from "@earendil-works/chord/context";
import { createModels } from "@earendil-works/pi-ai/models";
import { fauxAssistantMessage, fauxProvider } from "@earendil-works/pi-ai/providers/faux";
import { createDatabase } from "@pi-cloud/database";
import { KafkaWorkerProducer } from "@pi-cloud/event-log";
import { createPrivateTenant } from "../../../packages/control-plane/src/tenant-administration.ts";
import { registerTestWorker } from "../../../packages/control-plane/test/fixtures/registered-worker.ts";
import { compactFingerprint } from "../../../packages/control-plane/src/conversation-command-identity.ts";
import { DurableAgentSession } from "../../../packages/sandbox-supervisor/src/durable/agent-session.ts";
import {
  admitManualCompaction,
  manualCompactionState,
} from "../../../packages/sandbox-supervisor/src/durable/manual-compaction.ts";
import { testPostgres } from "../../lib/test-postgres.mjs";
import { testKafka } from "../../lib/test-kafka.mjs";
import { migrate } from "../../serving/independent-session/migrate.mjs";
import { paths } from "../../serving/independent-session/config.mjs";
import { IndependentSessionRuntime, openSegmentNative } from "./independent-session-runtime.mjs";
import { encodeWorkspaceFact, writerStarted } from "./workspace-operations.mjs";
import { FamilyPresentation } from "./family-presentation.mjs";

const pgFixture = await testPostgres({});
let kafka, db, rt, admin, reader, producer, worker, harness;
const topic = "pma.segment.compact-" + randomUUID(),
  stop = AbortSignal.timeout(90000);
try {
  kafka = await testKafka({});
  await migrate({ url: pgFixture.url, topic, partitions: 1 });
  db = createDatabase({ connectionString: pgFixture.url });
  admin = new native.KafkaJS.Kafka({
    kafkaJS: { brokers: kafka.brokers, logLevel: native.KafkaJS.logLevel.NOTHING },
  }).admin();
  await admin.connect();
  await admin.createTopics({ topics: [{ topic, numPartitions: 1, replicationFactor: 3 }] });
  const pool = new pg.Pool({ connectionString: paths(pgFixture.url).write });
  rt = new IndependentSessionRuntime({ pool, topic });
  reader = rt.reader({
    brokers: kafka.brokers,
    clientId: "compact-source",
    groupId: topic + "-projector",
  });
  await reader.start();
  await reader.waitForPartition(0);
  const { tenantId, ownerUserId } = await createPrivateTenant(db, {
    slug: "compact-source",
    ownerDisplayName: "Fixture",
  });
  const session = randomUUID();
  await rt.store.register(tenantId, [session]);
  async function newWorker() {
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
    return rt.worker({ workerId, bootId, capacity: 1, leaseDurationMs: 120000 });
  }
  worker = await newWorker();
  const id = randomUUID();
  await rt.inputs.admit({
    tenant: tenantId,
    session,
    sender: ownerUserId,
    id,
    source: "user",
    mode: "input",
    text: "Continue reviewing the code",
  });
  const job = await worker.claimNext(),
    scope = job.scope;
  await rt.inputs.selectAt(scope, "start");
  producer = new KafkaWorkerProducer({ brokers: kafka.brokers, topic, clientId: "compact-writer" });
  await producer.start();
  const send = (f) =>
    producer.append(0, { factId: f.factId, sessionId: session, value: encodeWorkspaceFact(f) });
  async function startStorage(claim) {
    await send(writerStarted(claim.scope));
    const presenter = new FamilyPresentation();
    presenter.bind(1, claim.scope);
    presenter.sequences.set(session, Number(claim.display_base));
    let last = 0;
    const opened = await openSegmentNative(rt.store, claim, topic, async (commit) => {
      const batch = presenter.prepare(commit);
      await send({
        kind: "durable_commit",
        scope: claim.scope,
        commit,
        origins: [],
        tools: [],
        cancellations: [],
        display: batch.display,
        factId: randomUUID(),
        occurredAt: new Date().toISOString(),
      });
      batch.confirmed();
      last = commit.seq;
    });
    if (opened.family)
      for (const { write: w } of opened.family.handoff.state.records) {
        if (w.type === "document.create" && w.record.kind === "pi.live")
          presenter.live[w.record.id] = { conversation: 1, value: w.content.value };
      }
    return { opened, presenter, sequence: () => last };
  }
  const { opened } = await startStorage(job);
  const models = createModels(),
    mock = fauxProvider({ tokensPerSecond: 0 });
  models.setProvider(mock.provider);
  const model = { ...mock.getModel(), contextWindow: 1000000, maxTokens: 1024 };
  const options = {
    models,
    remoteTools: [],
    settings: {
      retry: { maxRetries: 0 },
      compaction: { enabled: false, reserveTokens: 1024, keepRecentTokens: 64 },
    },
  };
  harness = await DurableAgentSession.open(opened.storage, options);
  const entered = new Set(),
    waiting = Promise.withResolvers(),
    marker = randomUUID(),
    instructions = "只保留验收标准 “quote”\nPreserve marker " + marker;
  let summarySawInstructions = false;
  const binding = {
    runId: job.id,
    conversationId: 1,
    initialRequestId: id,
    model,
    agent: {},
    context: {},
    tools: [],
    remoteTools: () => [],
    assertCurrent: () => job.authority.assertCurrent(),
    prepareRemote: async () => assert.fail("No Tool expected"),
  };
  const root = await harness.bind({
    ...binding,
    openModel: async (request, nativeTask) => {
      entered.add(nativeTask.purpose);
      if (nativeTask.purpose === "context_maintenance")
        summarySawInstructions = JSON.stringify(request.input).includes(
          JSON.stringify(instructions).slice(1, -1),
        );
      await awaitWithContext(waiting.promise, withAbortSignal(request.options.signal, ctx));
      return { model, options: request.options, release() {} };
    },
  });
  await root.commit(async (tx) => {
    for (let n = 0; n < 4; n++) {
      await tx.appendEntry(root.id, {
        kind: "pi.user",
        model: [{ role: "user", content: "retained work ".repeat(500), timestamp: n }],
      });
      await tx.appendEntry(root.id, {
        kind: "pi.assistant",
        model: [fauxAssistantMessage("old answer")],
      });
    }
  }, ctx);
  await root.submit({ type: "input", requestId: id, content: "Continue reviewing the code" }, ctx);
  while (!entered.has("agent")) await delay(20, undefined, { signal: stop });
  const requestId = randomUUID(),
    fingerprint = compactFingerprint(instructions);
  const receipt = await admitManualCompaction(harness.harness, opened.storage, root, {
    requestId,
    runId: job.id,
    requestedAt: new Date().toISOString(),
    fingerprint,
    instructions,
  });
  while (!entered.has("context_maintenance")) await delay(20, undefined, { signal: stop });
  assert(summarySawInstructions);
  await pool.query(
    "update public.session_leases set valid_until=clock_timestamp() where lease_id=$1",
    [scope.writerId],
  );
  const [seal] = await rt.leases.expired();
  assert(seal);
  await send(seal);
  let result;
  do {
    result = (
      await pool.query(
        `select t.root_compacts#>>array['requests',$2,'fingerprint'] as fingerprint,
      t.root_compacts#>>array['requests',$2,'taskId'] as task,
      t.root_compacts#>>array['tasks',$4,'state','status'] as status,
      exists(select from messages m where m.run_id=t.id and strpos(to_jsonb(m)::text,$3)>0) as history,
      exists(select from user_or_agent_messages u where u.turn_id=t.id and strpos(to_jsonb(u)::text,$3)>0) as mail,
      exists(select from public.turn_control_requests u where u.target_run_id=t.id and strpos(to_jsonb(u)::text,$3)>0) as control,
      strpos((to_jsonb(t)-'native_work_handoff')::text,$3)>0 as turn,
      strpos(t.native_work_handoff->>'nativeText',$3)>0 as envelope
      from turns t where t.id=$1 and t.state='queued' and exists(select from messages b where b.run_id=t.id and b.sealed_writer_id=$5)`,
        [job.id, requestId, marker, String(receipt.taskId), scope.writerId],
      )
    ).rows[0];
    if (!result) await delay(30, undefined, { signal: stop });
  } while (!result);
  assert.equal(result.fingerprint, fingerprint);
  assert.equal(Number(result.task), receipt.taskId);
  assert.equal(result.status, "running");
  assert.deepEqual(
    [result.history, result.mail, result.control, result.turn, result.envelope],
    [true, false, false, false, false],
  );
  const commands = () =>
    pool.query(
      "select content,entry_id,source_input_id from messages where run_id=$1 and compact_request_id=$2",
      [job.id, requestId],
    );
  const stored = (await commands()).rows;
  assert.equal(stored.length, 1);
  assert.equal(JSON.parse(stored[0].content).instructions, instructions);
  assert.equal(stored[0].entry_id, null);
  assert.equal(stored[0].source_input_id, null);
  await harness.close();
  harness = undefined;
  await worker.close();
  worker = await newWorker();
  const replacement = await worker.claimNext();
  assert.equal(replacement.scope.runId, scope.runId);
  assert.equal(replacement.scope.fencingToken, scope.fencingToken + 1);
  assert(replacement.recovering);
  const restored = await startStorage(replacement);
  harness = await DurableAgentSession.open(restored.opened.storage, options);
  const generation = Promise.withResolvers();
  const resumedTasks = [];
  mock.setResponses([
    fauxAssistantMessage("summary kept the acceptance criterion"),
    fauxAssistantMessage("continued chat"),
  ]);
  const resumed = await harness.bind(
    {
      ...binding,
      assertCurrent: () => replacement.authority.assertCurrent(),
      openModel: async (request, task) => {
        if (task.purpose === "context_maintenance") {
          assert(JSON.stringify(request.input).includes(JSON.stringify(instructions).slice(1, -1)));
          resumedTasks.push(task.taskId);
        } else {
          assert(
            !JSON.stringify(request.input).includes(marker),
            "Compact instructions entered ordinary chat",
          );
          await awaitWithContext(generation.promise, withAbortSignal(request.options.signal, ctx));
        }
        return { model, options: request.options, release() {} };
      },
    },
    "reattach",
  );
  harness.harness.resume();
  const retried = await admitManualCompaction(harness.harness, harness.storage, resumed, {
    requestId,
    runId: job.id,
    fingerprint,
    instructions,
    requestedAt: new Date().toISOString(),
  });
  assert.equal(retried.taskId, receipt.taskId);
  assert(retried.replayed);
  await harness.harness.waitForTask(receipt.taskId, withAbortSignal(stop, ctx));
  generation.resolve();
  await resumed.waitForIdle(withAbortSignal(stop, ctx));
  assert.deepEqual(resumedTasks, [receipt.taskId]);
  const final = await manualCompactionState(harness.harness, 1, requestId);
  assert.equal(final.state, "applied");
  await send({
    kind: "work_finished",
    scope: replacement.scope,
    agentId: "root",
    factId: randomUUID(),
    occurredAt: new Date().toISOString(),
    nativeSequence: restored.sequence(),
    baseSequence: restored.presenter.sequences.get(session),
    terminal: { type: "turn.completed", payload: { stopReason: "stop" } },
  });
  while (
    !(await pool.query("select from turns where id=$1 and state='completed'", [job.id])).rowCount
  )
    await delay(30, undefined, { signal: stop });
  assert.equal((await commands()).rowCount, 1);
  console.log(
    JSON.stringify({
      sameTurn: true,
      originalTask: receipt.taskId,
      summaryTaskOnReplacement: resumedTasks[0],
      commandRows: 1,
      oldEnvelopeContainsInstructions: result.envelope,
      retryReusedTask: retried.replayed,
      final: final.state,
    }),
  );
} finally {
  await harness?.close();
  await worker?.close();
  await reader?.close();
  await producer?.close();
  await admin?.disconnect();
  await rt?.store.db.destroy();
  await db?.destroy();
  await kafka?.close();
  await pgFixture.close();
}
