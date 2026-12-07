import { consumeFixtureRecord } from "./seal-observation-fixture.mjs";
import { DurableRemoteTools } from "../../../packages/sandbox-supervisor/src/durable/remote-tools.ts";
import { fixedRemoteToolDefinitions } from "../../../packages/sandbox-supervisor/src/fixed-remote-tool-definitions.ts";
// Compare two legal admission orders for the same parallel send_message proposal.
import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { BACKGROUND_CONTEXT as ctx, withAbortSignal } from "@earendil-works/chord/context";
import { createModels } from "@earendil-works/pi-ai/models";
import {
  fauxAssistantMessage,
  fauxProvider,
  fauxToolCall,
} from "@earendil-works/pi-ai/providers/faux";
import {
  createRegistry,
  defineExtension,
  Harness,
  hook,
  MemoryStorage,
  ToolTask,
} from "@earendil-works/pi-durable";
import { infrastructureToolDefinitions } from "@pi-cloud/protocol";

import pg from "pg";
import { createDatabase } from "@pi-cloud/database";
import { createPrivateTenant } from "../../../packages/control-plane/src/tenant-administration.ts";
import { registerTestWorker } from "../../../packages/control-plane/test/fixtures/registered-worker.ts";
import { testPostgres } from "../../lib/test-postgres.mjs";
import { migrateHistoricalFixture as migrate } from "../../serving/independent-session/migrate.mjs";
import { paths } from "../../serving/independent-session/config.mjs";
import { IndependentSessionRuntime, openSegmentNative } from "./historical-session-fixture.mjs";
import { FamilyPresentation } from "./family-presentation.mjs";
import { encodeWorkspaceFact, decodeWorkspaceFact } from "./workspace-operations.mjs";
import { toolReplyTopic } from "@pi-cloud/event-log";
const stamp = 1700000000000;
const bash = process.argv.includes("--bash");
const hasResult = bash && process.argv.includes("--known-result");
const ordinary = bash || process.argv.includes("--ordinary-host");
const definition = bash
  ? fixedRemoteToolDefinitions().find((t) => t.name === "bash")
  : {
      ...infrastructureToolDefinitions(true, true).find((t) => t.name === "send_message"),
      name: ordinary ? "fixture_host_tool" : "send_message",
    };

async function capture(first, input) {
  const models = createModels(),
    fake = fauxProvider({ api: "admission-check", tokensPerSecond: 0 });
  models.setProvider(fake.provider);
  const registry = createRegistry(),
    waiting = Promise.withResolvers(),
    release = Promise.withResolvers();
  const frames = [];
  class Capture extends MemoryStorage {
    async commit(writes) {
      const batch = this.prepareCommit(writes);
      frames.push({ seq: batch.seq, nextId: this.nextId, writes: structuredClone(batch.writes) });
      return batch.apply();
    }
  }
  registry.install(
    defineExtension({
      name: "admission-order",
      tools: [
        {
          ...definition,
          execute: async (args) => {
            if (bash && hasResult && args.command === first)
              return { content: [{ type: "text", text: "ORIGINAL_BASH_RESULT" }] };
            if ((bash ? args.command : args.text) === first) waiting.resolve(frames.slice());
            await release.promise;
            return { content: [{ type: "text", text: "delivered" }] };
          },
        },
      ],
      hooks: [
        hook(ToolTask, {
          beforeTool: async (call) => {
            if ((bash ? call.arguments.command : call.arguments.text) !== first) {
              if (hasResult) waiting.resolve(frames.slice());
              await release.promise;
            }
          },
        }),
      ],
    }),
  );
  const calls = ["red", "blue"].map((text) =>
    fauxToolCall(
      definition.name,
      bash ? { command: text, timeout: 10 } : { to: "root", text, priority: "normal" },
      { id: text },
    ),
  );
  fake.setResponses([
    fauxAssistantMessage(calls, { stopReason: "toolUse", timestamp: stamp }),
    fauxAssistantMessage("done"),
  ]);
  const h = await Harness.open(
    new Capture(),
    {
      models,
      registry,
      now: () => stamp,
      settings: { compaction: { enabled: false }, toolExecution: "parallel" },
    },
    ctx,
  );
  try {
    const m = fake.getModel(),
      root = await h.root(ctx, { agent: { model: { provider: m.provider, modelId: m.id } } });
    await root.submit({ type: "input", requestId: input, content: "Send both notes." }, ctx);
    const timer = AbortSignal.timeout(10000);
    return await Promise.race([
      waiting.promise,
      new Promise((_, reject) =>
        timer.addEventListener("abort", () => reject(Error("Parallel tools did not start")), {
          once: true,
        }),
      ),
    ]);
  } finally {
    release.resolve();
    await h.close(ctx);
  }
}
// Positive control: resume the actual successor storage. The executor records
// which note Pi would dispatch; no message reaches a user or another Agent.
async function resume(rt) {
  const worker = rt.worker({
    workerId: successor,
    bootId: successorBoot,
    capacity: 1,
    leaseDurationMs: 120000,
  });
  let h;
  try {
    const job = await worker.claimNext();
    assert(job?.recovering);
    const c = await rt.store.pool.connect();
    try {
      await c.query(
        "create temp table withheld_admission as select * from messages where role='pma.tool-intent' and run_id=$1",
        [job.id],
      );
      await c.query("delete from messages where role='pma.tool-intent' and run_id=$1", [job.id]);
      if (!hasResult)
        await assert.rejects(
          openSegmentNative(rt.store, job, topic, async () => {}),
          /Missing original tool admission/,
        );
      await c.query("insert into messages select * from withheld_admission");
    } finally {
      c.release(true);
    }
    const opened = await openSegmentNative(rt.store, job, topic, async () => {});
    const models = createModels(),
      fake = fauxProvider({ api: "admission-check", tokensPerSecond: 0 });
    models.setProvider(fake.provider);
    let nextInput;
    fake.setResponses([
      (context) => {
        nextInput = context.messages;
        return fauxAssistantMessage("done", { timestamp: stamp });
      },
    ]);
    const restoredBash =
      bash &&
      new DurableRemoteTools({
        definitions: [definition],
        isInterruptedWorkspaceTool: opened.isInterruptedWorkspaceTool,
        prepare: () => assert.fail("An already admitted Bash cannot be dispatched twice"),
        recover: () => assert.fail("Bash recovery must not reopen the predecessor mailbox"),
      }).definitions[0];
    const registry = createRegistry(),
      sent = [];
    registry.install(
      defineExtension({
        name: "admission-order",
        tools: [
          {
            ...definition,
            execute: async (args, api, context) => {
              if (
                bash &&
                opened.isInterruptedWorkspaceTool(
                  api.taskId,
                  api.conversationId,
                  api.callId,
                  "bash",
                )
              )
                return restoredBash.execute(args, api, context);
              sent.push(bash ? args.command : args.text);
              return { content: [{ type: "text", text: "delivered" }] };
            },
          },
        ],
      }),
    );
    h = await Harness.open(
      opened.storage,
      {
        models,
        registry,
        now: () => stamp,
        settings: { compaction: { enabled: false }, toolExecution: "parallel" },
      },
      ctx,
    );
    const root = await h.root(ctx);
    h.resume();
    await root.waitForIdle(withAbortSignal(AbortSignal.timeout(10000), ctx));
    if (bash) {
      const result = nextInput.filter((m) => m.role === "toolResult" && m.toolCallId === "red");
      assert.equal(result.length, 1);
      if (hasResult) assert(JSON.stringify(result[0].content).includes("ORIGINAL_BASH_RESULT"));
      else assert(JSON.stringify(result[0].content).includes("may have run"));
    }
    return sent;
  } finally {
    await h?.close(ctx);
    await worker.close();
  }
}
const topic = "pma.segment.send-source",
  partitions = 1,
  input = randomUUID(),
  session = randomUUID(),
  workerId = randomUUID(),
  bootId = randomUUID(),
  successor = randomUUID(),
  successorBoot = randomUUID();
const fixture = await testPostgres({});
const dbUrl = (name) => {
  const u = new URL(fixture.url);
  u.pathname = "/" + name;
  return u.href;
};
const runtime = (url) =>
  new IndependentSessionRuntime({
    pool: new pg.Pool({ connectionString: paths(url).write }),
    topic,
    partitions,
  });
const admin = new pg.Pool({ connectionString: dbUrl("template1") });
try {
  await migrate({ url: fixture.url, topic, partitions });
  const db = createDatabase({ connectionString: fixture.url }),
    rt = runtime(fixture.url);
  let scope, seal, worker;
  try {
    const { tenantId, ownerUserId } = await createPrivateTenant(db, {
      slug: "admission",
      ownerDisplayName: "fixture",
    });
    await rt.store.register(tenantId, [session]);
    await rt.inputs.admit({
      tenant: tenantId,
      session,
      sender: ownerUserId,
      id: input,
      source: "user",
      mode: "input",
      text: "Send both notes.",
    });
    for (const [id, boot] of [
      [workerId, bootId],
      [successor, successorBoot],
    ]) {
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
    }
    worker = rt.worker({ workerId, bootId, capacity: 1, leaseDurationMs: 120000 });
    const job = await worker.claimNext();
    scope = job.scope;
    assert(await rt.inputs.selectAt(scope, "start"));
    await worker.close();
    worker = null;
    await rt.store.pool.query(
      "update session_leases set valid_until=clock_timestamp() where lease_id=$1",
      [scope.writerId],
    );
    [seal] = await rt.leases.expired();
    assert(seal);
  } finally {
    await worker?.close();
    await db.destroy();
    await rt.store.db.destroy();
  }
  const arms = [];
  const ids = Array.from({ length: 100 }, () => randomUUID()),
    ops = { red: randomUUID(), blue: randomUUID() };
  for (const first of bash ? ["red"] : ["red", "blue"]) {
    await admin.query("create database " + first + " template postgres");
    const rt = runtime(dbUrl(first));
    try {
      const frames = await capture(first, input),
        display = new FamilyPresentation(),
        offered = [];
      display.bind(1, scope);
      rt.subagents = {
        offer(_fact, ref) {
          offered.push(ref.operationId);
        },
      };
      if (ordinary)
        rt.hostTools = {
          async consume(r, current, grant) {
            if (
              r.fact.kind === "durable_commit" &&
              r.fact.tools.length &&
              current() &&
              (await grant())
            )
              offered.push(...r.fact.tools.map((ref) => ref.operationId));
          },
        };
      await rt.replayOffsets([{ partition: 0, low: 0n, high: BigInt(frames.length + 1) }]);
      for (const [i, commit] of frames.entries()) {
        const refs = [];
        for (const w of commit.writes) {
          if (
            w.type !== "task" ||
            w.value.kind !== "pi.tool" ||
            w.value.state.checkpoint?.phase !== "execute"
          )
            continue;
          const id = w.value.input.callId;
          refs.push({
            target: "control",
            scope,
            taskId: w.value.id,
            conversationId: 1,
            toolName: definition.name,
            contextAnchor: null,
            operationId: ops[id],
            replyTopic: toolReplyTopic(bootId),
            implementation: { generation: 1, releaseId: "a".repeat(64), replay: "never" },
          });
        }
        const presented = display.prepare(commit);
        const fact = decodeWorkspaceFact(
          encodeWorkspaceFact({
            kind: "durable_commit",
            scope,
            commit,
            tools: refs,
            display: presented.display,
            origins: [],
            cancellations: [],
            factId: ids[i],
            occurredAt: new Date(stamp).toISOString(),
          }),
        ).fact;
        assert(
          await consumeFixtureRecord(
            rt,
            { fact, topic, partition: 0, offset: BigInt(i) },
            () => true,
            async () => {
              for (const ref of refs) {
                const v = await rt.store.pool.query(
                  "select content::jsonb->>'operationId' as op from messages where run_id=$1 and role='pma.tool-intent' and tool_task_id=$2",
                  [scope.runId, ref.taskId],
                );
                assert.deepEqual(v.rows, [{ op: ref.operationId }]);
              }
              return true;
            },
          ),
        );
        presented.confirmed();
      }
      assert.deepEqual(offered, [ops[first]]);
      assert(
        await consumeFixtureRecord(
          rt,
          { fact: seal, topic, partition: 0, offset: BigInt(frames.length) },
          () => true,
          async () => true,
        ),
      );
      const query = async (q) => (await rt.store.pool.query(q)).rows;
      const history = await query(
        "select to_jsonb(m)-'created_at' as message from messages m order by source_offset,ordinal",
      );
      const [turn] = await query("select to_jsonb(t) as material from turns t");
      assert(!Object.hasOwn(turn.material, "native_work_handoff"));
      const latest = new Map();
      for (const row of history.filter((r) => r.message.role === "pi.native")) {
        for (const { write: w } of JSON.parse(row.message.content).writes)
          if (w.type === "task" && w.value.kind === "pi.tool")
            latest.set(w.value.input.callId, w.value.state.checkpoint?.phase);
      }
      const tasks = [...latest].map(([id, phase]) => ({ id, phase }));
      const mail = await query(
        "select id,turn_id,state,body,source from user_or_agent_messages order by id",
      );
      const receipts = await query("select operation_id from subagent_deliveries");
      const queues = await query("select * from inboxes order by doc_id");
      const resent = await resume(rt);
      assert.deepEqual(resent, [first === "red" ? "blue" : "red"]);
      arms.push({ history, turn, mail, receipts, queues, tasks, resent });
    } finally {
      await rt.store.db.destroy();
    }
  }
  if (bash) {
    assert.deepEqual(arms[0].resent, ["blue"]);
    console.log(
      JSON.stringify({
        tool: "bash",
        source: hasResult ? "settled" : "unknown",
        originalCalls: 1,
        newCalls: ["blue"],
        matchedOriginalResultInNextModel: true,
      }),
    );
  } else {
    const [red, blue] = arms;
    for (const key of ["turn", "mail", "receipts", "queues"]) assert.deepEqual(red[key], blue[key]);
    const other = (arm) =>
      arm.history.filter((r) => !["pi.native", "pma.tool-intent"].includes(r.message.role));
    assert.deepEqual(other(red), other(blue));
    for (const [arm, first] of [
      [red, "red"],
      [blue, "blue"],
    ]) {
      const admissions = arm.history.filter((r) => r.message.role === "pma.tool-intent");
      assert.equal(admissions.length, 1);
      const row = admissions[0].message,
        source = JSON.parse(row.content);
      assert.equal(source.nativeCallId, first);
      assert.equal(source.operationId, ops[first]);
      assert.equal(row.commit_seq, 8);
      assert.equal(arm.tasks.length, 2);
      for (const t of arm.tasks) assert.equal(t.phase, t.id === first ? "execute" : "call");
      assert.deepEqual(arm.resent, [first === "red" ? "blue" : "red"]);
    }
    console.log(
      JSON.stringify({
        tool: definition.name,
        admitted: ["red", "blue"],
        sentOnTakeover: arms.map((a) => a.resent),
        intentRowsPerRun: 1,
      }),
    );
  }
} finally {
  await admin.end();
  await fixture.close();
}
