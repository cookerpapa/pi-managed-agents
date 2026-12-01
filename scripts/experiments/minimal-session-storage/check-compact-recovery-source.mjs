import { ConversationCompactService } from "../../../packages/control-plane/src/conversation-compact-service.ts";
import { ControlPlaneStore } from "../../../packages/control-plane/src/control-plane-store.ts";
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
import { encodeWorkspaceFact } from "./workspace-operations.mjs";
import { collectAfterGrace } from "./fork-gc-fixture.mjs";
import { FamilyPresentation } from "./family-presentation.mjs";

const duringBackoff = process.argv.includes("--during-backoff");
let deadline;
const beforeSelection = process.argv.includes("--before-selection");
const releaseRead = Promise.withResolvers();
const pgFixture = await testPostgres({});
let kafka, db, rt, admin, reader, producer, worker, harness;
const topic = "pma.segment.compact-" + randomUUID(),
  stop = AbortSignal.timeout(90000);
async function exercise() {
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
  const account = await createPrivateTenant(db, {
    slug: "compact-source",
    ownerDisplayName: "Fixture",
  });
  const { tenantId, ownerUserId } = account;
  const control = new ControlPlaneStore({ database: db, ...account });
  const { projectId, workspaceId } = await control.createProject({
    name: "compaction source",
    source: { kind: "empty" },
  });
  const { sessionId: session } = await control.createSession(
    projectId,
    workspaceId,
    "compaction source",
    "elastic",
  );
  const report = new ConversationCompactService({
    database: db,
    independentReadDatabase: rt.store.db,
  });
  await rt.store.register(tenantId, [session]);
  assert.equal(await report.get(tenantId, session), null);
  await assert.rejects(report.get(randomUUID(), session), /not found/);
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
    const presenter = new FamilyPresentation();
    presenter.bind(1, claim.scope);
    presenter.sequences.set(session, Number(claim.display_base));
    let last = 0;
    const opened = await openSegmentNative(
      rt.store,
      claim,
      topic,
      async (commit) => {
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
      },
      {
        onRestoreCommit(commit) {
          presenter.restore({ commit });
        },
      },
    );
    if (opened.resumed) last = opened.sealedSequence;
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
      retry: { enabled: true, maxRetries: 1, baseDelayMs: duringBackoff ? 6000 : 1 },
      compaction: { enabled: false, reserveTokens: 1024, keepRecentTokens: 64 },
    },
  };
  harness = await DurableAgentSession.open(opened.storage, options);
  const entered = new Set(),
    waiting = Promise.withResolvers(),
    releaseAnswer = Promise.withResolvers(),
    lateMarker = "Result arrived after selection " + randomUUID(),
    marker = randomUUID(),
    instructions = "只保留验收标准 “quote”\nPreserve marker " + marker;
  let summarySawInstructions = false,
    originalSummaryPrompt;
  mock.setResponses([
    ...(duringBackoff
      ? [fauxAssistantMessage("", { stopReason: "error", errorMessage: "503 Service Unavailable" })]
      : []),
    fauxAssistantMessage(lateMarker + " new information".repeat(180)),
  ]);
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
      if (nativeTask.purpose === "context_maintenance")
        originalSummaryPrompt = request.input.messages.map((m) => m.content);
      if (!duringBackoff || nativeTask.purpose !== "context_maintenance")
        await awaitWithContext(
          nativeTask.purpose === "context_maintenance" ? waiting.promise : releaseAnswer.promise,
          withAbortSignal(request.options.signal, ctx),
        );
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
  const chat = await root.submit(
    { type: "input", requestId: id, content: "Continue reviewing the code" },
    ctx,
  );
  while (!entered.has("agent")) await delay(20, undefined, { signal: stop });
  const selecting = Promise.withResolvers();
  if (beforeSelection) {
    const scan = opened.storage.scanEntries.bind(opened.storage);
    let pause = true;
    opened.storage.scanEntries = async (query, limit, cursor, context) => {
      const result = await scan(query, limit, cursor, context);
      if (pause && query.maxEntryId !== undefined && limit > 1) {
        pause = false;
        selecting.resolve();
        await awaitWithContext(releaseRead.promise, context);
      }
      return result;
    };
  }
  const requestId = randomUUID(),
    fingerprint = compactFingerprint(instructions);
  const receipt = await admitManualCompaction(harness.harness, opened.storage, root, {
    requestId,
    runId: job.id,
    requestedAt: new Date().toISOString(),
    fingerprint,
    instructions,
  });
  if (beforeSelection) await awaitWithContext(selecting.promise, withAbortSignal(stop, ctx));
  else {
    while (!entered.has("context_maintenance")) await delay(20, undefined, { signal: stop });
    assert(summarySawInstructions);
  }
  if (process.argv.includes("--awaiting-placement")) {
    // The ordinary model request is still blocked. Let only the summary finish.
    waiting.resolve();
    await harness.harness.waitForTask(receipt.taskId, withAbortSignal(stop, ctx));
    while ((await report.get(tenantId, session, requestId))?.state !== "awaiting_placement")
      await delay(20, undefined, { signal: stop });
    const summaries = () =>
      pool.query(
        "select content from messages where run_id=$1 and entry_id is not null and (content::jsonb->>'kind')='pi.compaction'",
        [job.id],
      );
    assert.equal((await summaries()).rowCount, 0);
    const internalQueue = () =>
      pool.query(
        "select items from native_inbox_payloads where tenant_id=$1 and pi_session_id=$2",
        [tenantId, session],
      );
    const queued = await internalQueue();
    assert.equal(queued.rowCount, 1);
    assert(
      queued.rows[0].items.some(
        (item) => item.mode === "write" && JSON.stringify(item.entry).includes(lateMarker),
      ),
    );
    assert.equal(
      (
        await pool.query(
          "select from user_or_agent_messages where tenant_id=$1 and session_id=$2 and strpos(body,$3)>0",
          [tenantId, session, lateMarker],
        )
      ).rowCount,
      0,
    );
    await pool.query(
      "update public.session_leases set valid_until=clock_timestamp() where lease_id=$1",
      [scope.writerId],
    );
    const [seal] = await rt.leases.expired();
    assert(seal);
    await send(seal);
    while (
      !(
        await pool.query("select from turns where id=$1 and state='queued' and lease_id is null", [
          job.id,
        ])
      ).rowCount
    )
      await delay(20, undefined, { signal: stop });
    await harness.close();
    harness = undefined;
    await worker.close();
    worker = await newWorker();
    const replacement = await worker.claimNext();
    assert.equal(replacement.id, job.id);
    assert(replacement.recovering);
    const restored = await startStorage(replacement);
    harness = await DurableAgentSession.open(restored.opened.storage, options);
    mock.setResponses([fauxAssistantMessage("continued chat")]);
    const purposes = [];
    const resumed = await harness.bind(
      {
        ...binding,
        assertCurrent: () => replacement.authority.assertCurrent(),
        openModel: async (request, task) => {
          purposes.push(task.purpose);
          assert.equal(task.purpose, "agent");
          return { model, options: request.options, release() {} };
        },
      },
      "reattach",
    );
    harness.harness.resume();
    await resumed.waitForIdle(withAbortSignal(stop, ctx));
    while ((await report.get(tenantId, session, requestId))?.state !== "applied")
      await delay(20, undefined, { signal: stop });
    const result = await summaries();
    assert.equal(result.rowCount, 1);
    assert(result.rows[0].content.includes(lateMarker));
    assert.deepEqual(purposes, ["agent"]);
    assert.equal((await internalQueue()).rowCount, 0);
    console.log(
      JSON.stringify({
        sameTurn: true,
        task: receipt.taskId,
        atSeal: "awaiting_placement",
        afterTakeover: "applied",
        summaryCallsOnReplacement: 0,
        internalPayloadRowsAfterPlacement: 0,
        externalMailWithSummary: 0,
        summaryEntries: 1,
      }),
    );
    return;
  }
  let selectedTask = await harness.harness.getTask(receipt.taskId, ctx);
  if (duringBackoff) {
    while (selectedTask.state.checkpoint.phase !== "retry") {
      await delay(20, undefined, { signal: stop });
      selectedTask = await harness.harness.getTask(receipt.taskId, ctx);
    }
    deadline = selectedTask.state.checkpoint.until;
  }
  let { firstKept, tail } = selectedTask.state.checkpoint;
  assert.equal(
    selectedTask.state.checkpoint.phase,
    beforeSelection ? "select" : duringBackoff ? "retry" : "summarize",
  );
  releaseAnswer.resolve();
  assert.equal((await chat.wait(withAbortSignal(stop, ctx))).status, "done");
  const late = (
    await opened.storage.scanEntries({ conversationId: 1 }, 128, undefined, ctx)
  ).items.find((e) => JSON.stringify(e.model).includes(lateMarker));
  assert(late && (beforeSelection || late.id > tail));
  assert.equal((await harness.harness.getTask(receipt.taskId, ctx)).state.status, "running");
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
        `select (select content::jsonb->>'fingerprint' from messages where run_id=t.id and compact_request_id=$2::uuid) as fingerprint,
      (select content::jsonb->>'taskId' from messages where run_id=t.id and compact_request_id=$2::uuid) as task,
      (select content::jsonb#>>'{record,state,status}' from messages where run_id=t.id and compact_task_id=$4::bigint and role='pma.compact-task' order by commit_seq desc limit 1) as status,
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
  const seen = await report.get(tenantId, session, requestId);
  assert.equal(seen?.commandId, requestId);
  assert.equal(seen?.turnId, job.id);
  assert.equal(seen?.state, "summarizing");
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
  const selection =
    "run_id=$1 and compact_task_id=$2 and role='pma.compact-task' and content::jsonb#>>'{record,state,checkpoint,phase}'='summarize' and content::jsonb#>>'{record,state,checkpoint,attempt}'='1'";
  const selectionRows = () =>
    pool.query(
      `select content,source_offset,entry_id from messages where ${selection} order by commit_seq limit 1`,
      [job.id, receipt.taskId],
    );
  const rangeRows = (await selectionRows()).rows;
  assert.equal(rangeRows.length, beforeSelection ? 0 : 1);
  if (!beforeSelection) {
    const cp = JSON.parse(rangeRows[0].content).record.state.checkpoint;
    assert.deepEqual({ firstKept: cp.firstKept, tail: cp.tail }, { firstKept, tail });
    assert.equal(rangeRows[0].entry_id, null);
  }
  const sealed = (
    await pool.query("select native_work_handoff->>'nativeText' as state from turns where id=$1", [
      job.id,
    ])
  ).rows[0];
  const saved = JSON.parse(sealed.state).records.filter(
    ({ write: w }) => w.type === "task" && w.value.id === receipt.taskId,
  );
  assert.equal(saved.length, 0);
  releaseRead.resolve();
  await harness.close();
  harness = undefined;
  await worker.close();
  worker = await newWorker();
  const replacement = await worker.claimNext();
  assert.equal(replacement.scope.runId, scope.runId);
  assert.equal(replacement.scope.fencingToken, scope.fencingToken + 1);
  assert(replacement.recovering);
  // A committed selection declares a usable range. Check malformed contents.
  // Arbitrary deletion of just the newest row is outside the crash model.
  if (!beforeSelection) {
    const fault = await pool.connect();
    const scopeArgs = [job.id, receipt.taskId];
    try {
      await fault.query(
        `create temporary table selected_transition as select * from messages where run_id=$1 and compact_task_id=$2
        and role='pma.compact-task' order by commit_seq desc,ordinal desc limit 1`,
        scopeArgs,
      );
      const broken =
        await fault.query(`update messages m set content=(m.content::jsonb #- '{record,state,checkpoint,firstKept}')::text
        from selected_transition x where m.run_id=x.run_id and m.commit_seq=x.commit_seq and m.ordinal=x.ordinal`);
      assert.equal(broken.rowCount, 1);
      await assert.rejects(
        openSegmentNative(rt.store, replacement, topic, async () =>
          assert.fail("Cold read published a new commit"),
        ),
        /Missing selected manual compaction range/,
      );
    } finally {
      await fault.query(
        "update messages m set content=x.content from selected_transition x where m.run_id=x.run_id and m.commit_seq=x.commit_seq and m.ordinal=x.ordinal",
      );
      fault.release(true);
    }
  }
  const missing = await pool.connect();
  try {
    await missing.query(
      "create temporary table withheld_task as select * from messages where run_id=$1 and compact_task_id=$2 and role='pma.compact-task'",
      [job.id, receipt.taskId],
    );
    assert(
      (
        await missing.query(
          "delete from messages where run_id=$1 and compact_task_id=$2 and role='pma.compact-task'",
          [job.id, receipt.taskId],
        )
      ).rowCount > 0,
    );
    await assert.rejects(
      openSegmentNative(rt.store, replacement, topic, async () =>
        assert.fail("Cold read published a new commit"),
      ),
      /Missing manual compaction transition/,
    );
  } finally {
    await missing.query("insert into messages select * from withheld_task");
    missing.release(true);
  }
  if (duringBackoff) {
    const {
      rows: [r],
    } = await pool.query(
      "select content from messages where run_id=$1 and compact_task_id=$2 and role='pma.compact-task' and content::jsonb#>>'{record,state,checkpoint,phase}'='retry' order by commit_seq desc limit 1",
      [job.id, receipt.taskId],
    );
    const retry = JSON.parse(r.content).record.state.checkpoint;
    assert.equal(retry.until, deadline);
    assert.equal(retry.attempt, 1);
  }
  const restored = await startStorage(replacement);
  harness = await DurableAgentSession.open(restored.opened.storage, options);
  const generation = Promise.withResolvers();
  const resumedTasks = [];
  mock.setResponses([
    ...(duringBackoff
      ? []
      : [
          fauxAssistantMessage("", {
            stopReason: "error",
            errorMessage: "503 Service Unavailable",
          }),
        ]),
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
          if (!beforeSelection)
            assert.deepEqual(
              request.input.messages.map((m) => m.content),
              originalSummaryPrompt,
            );
          assert(!JSON.stringify(request.input).includes(lateMarker));
          if (duringBackoff)
            assert(Date.now() >= deadline, "Replacement retried before the original deadline");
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
  assert.deepEqual(
    resumedTasks,
    duringBackoff ? [receipt.taskId] : [receipt.taskId, receipt.taskId],
  );
  const final = await manualCompactionState(harness.harness, 1, requestId);
  assert.equal(final.state, "applied");
  const finalRange = (await selectionRows()).rows;
  assert.equal(finalRange.length, 1);
  if (beforeSelection) {
    ({ firstKept, tail } = JSON.parse(finalRange[0].content).record.state.checkpoint);
    assert.equal(tail, late.id);
  } else assert.deepEqual(finalRange, rangeRows);
  const context = await resumed.context(ctx);
  assert.equal(context.entries.find((e) => e.kind === "pi.compaction")?.head, firstKept);
  assert(
    context.entries.some((e) => e.id === late.id && JSON.stringify(e.model).includes(lateMarker)),
  );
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
  // Exercise the installed conflict path even if the cursor would normally
  // skip a redelivery. Both synthetic positions are rolled back.
  const replay = await pool.connect();
  try {
    await replay.query("begin");
    const row = (
      await replay.query(`select * from messages where ${selection} order by commit_seq limit 1`, [
        job.id,
        receipt.taskId,
      ])
    ).rows[0];
    const n = BigInt(
      (await replay.query("select retained_projection_next($1,0) as next_offset", [topic])).rows[0]
        .next_offset,
    );
    async function projectRange(pos, bounds) {
      const args = [
        row.tenant_id,
        row.pi_session_id,
        row.run_id,
        row.conversation_id,
        row.commit_seq,
        row.ordinal,
        receipt.taskId,
        "pma.compact-task",
        JSON.stringify({
          ...JSON.parse(row.content),
          record: {
            ...JSON.parse(row.content).record,
            state: {
              ...JSON.parse(row.content).record.state,
              checkpoint: { ...JSON.parse(row.content).record.state.checkpoint, ...bounds },
            },
          },
        }),
      ];
      return replay.query("select project_ready($1,0,$2,$3,$4) as result", [
        topic,
        String(pos),
        String(pos + 1n),
        JSON.stringify([
          { offset: String(pos), ops: [{ kind: "compact-transition", args, count: 1 }] },
        ]),
      ]);
    }
    assert.equal((await projectRange(n, { firstKept, tail })).rows[0].result, "applied");
    assert.equal(
      (
        await replay.query(
          `select source_offset from messages where ${selection} order by commit_seq limit 1`,
          [job.id, receipt.taskId],
        )
      ).rows[0].source_offset,
      row.source_offset,
    );
    await assert.rejects(projectRange(n + 1n, { firstKept, tail: tail + 1 }), { code: "PZ002" });
  } finally {
    await replay.query("rollback");
    replay.release();
  }

  assert.equal((await report.get(tenantId, session))?.state, "applied");
  assert.equal(await report.get(tenantId, session, randomUUID()), null);
  const fork = await rt.store.fork(tenantId, session, { entry: late.id, lane: 1, run: job.id });
  await rt.store.retire(tenantId, session);
  await collectAfterGrace(rt.store, tenantId);
  assert.equal((await commands()).rowCount, 1);
  assert.deepEqual((await selectionRows()).rows, finalRange);
  await rt.store.retire(tenantId, fork);
  await collectAfterGrace(rt.store, tenantId);
  assert.equal((await commands()).rowCount, 0);
  assert.equal((await selectionRows()).rowCount, 0);
  console.log(
    JSON.stringify({
      sameTurn: true,
      originalTask: receipt.taskId,
      summaryTaskOnReplacement: resumedTasks[0],
      commandRows: 1,
      rangeRows: finalRange.length,
      selectedBy: beforeSelection ? "B" : "A",
      summaryAttemptsOnReplacement: resumedTasks.length,
      originalBackoff: duringBackoff,
      firstKept,
      tail,
      lateEntry: late.id,
      identicalSummaryPrompt: beforeSelection ? undefined : true,
      oldEnvelopeContainsInstructions: result.envelope,
      retryReusedTask: retried.replayed,
      final: final.state,
    }),
  );
}
try {
  await exercise();
} finally {
  releaseRead.resolve();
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
