// Delay selection at a read-only hook or enqueue an append just after the
// native task is running. The hook supplies no replacement policy or summary.
import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import {
  BACKGROUND_CONTEXT as ctx,
  withAbortSignal,
  awaitWithContext,
} from "@earendil-works/chord/context";
import { Type } from "@earendil-works/pi-ai";
import { createModels } from "@earendil-works/pi-ai/models";
import {
  fauxAssistantMessage,
  fauxProvider,
  fauxToolCall,
} from "@earendil-works/pi-ai/providers/faux";
import {
  Harness,
  MemoryStorage,
  createRegistry,
  defineExtension,
  defineTool,
  hook,
  CompactionTask,
} from "@earendil-works/pi-durable";
import { admitManualCompaction } from "../../../packages/sandbox-supervisor/src/durable/manual-compaction.ts";
import { compactFingerprint } from "@pi-cloud/pi-session-postgres/durable";
import { foldRootPresentation } from "./root-presentation-frame.mjs";
const runId = "00000000-0000-4000-8000-000000000052";
const requestId = "00000000-0000-4000-8000-000000000100";
const instructions = "Preserve the test result";
const added = "A NEW CONFIRMED RESULT";
const stamp = 10000000,
  stop = AbortSignal.timeout(12000);
async function trial(order) {
  let root,
    started = false,
    appended = false,
    selection;
  const writes = [],
    visible = [],
    selected = Promise.withResolvers(),
    resumeSelect = Promise.withResolvers(),
    newEntries = Promise.withResolvers();
  const registry = createRegistry(),
    models = createModels(),
    fake = fauxProvider({ tokensPerSecond: 0 });
  models.setProvider(fake.provider);
  const model = fake.getModel();
  const addLate = async () => {
    if (appended) return;
    appended = true;
    await root.commit(async (tx) => {
      for (let i = 0; i < 2; i++)
        await tx.appendEntry(root.id, {
          kind: "pi.user",
          model: [
            {
              role: "user",
              content: added + " " + i + " " + "new material ".repeat(130),
              timestamp: stamp,
            },
          ],
        });
    }, ctx);
    newEntries.resolve();
  };
  const extension = defineExtension({
    name: "observe_selection",
    hooks: [
      hook(CompactionTask, {
        beforeCompact: async (info) => {
          selected.resolve();
          if (order === "earlier") await resumeSelect.promise;
        },
      }),
    ],
  });
  registry.install(extension);
  class Storage extends MemoryStorage {
    async commit(batch) {
      const p = this.prepareCommit(batch);
      const committed = p.apply();
      writes.push({ seq: p.seq, nextId: this.nextId, writes: p.writes });
      for (const w of p.writes)
        if (w.type === "task" && w.value.kind === "pi.compaction") {
          const state = w.value.state;
          if (!started && state.status === "running" && state.checkpoint?.phase === "select") {
            started = true;
            if (order === "later")
              queueMicrotask(() => addLate().catch((e) => newEntries.reject(e)));
          }
          if (state.checkpoint?.phase === "summarize" && !selection)
            selection = { ...state.checkpoint, seq: p.seq };
        }
      return committed;
    }
  }
  const storage = new Storage();
  const harness = await Harness.open(
    storage,
    {
      models,
      registry,
      now: () => stamp,
      settings: {
        compaction: { enabled: false, reserveTokens: 1024, keepRecentTokens: 64 },
        retry: { maxRetries: 0 },
      },
    },
    ctx,
  );
  let input;
  try {
    root = await harness.root(ctx, {
      agent: { model: { provider: model.provider, modelId: model.id } },
    });
    await root.commit(async (tx) => {
      for (let i = 0; i < 6; i++)
        await tx.appendEntry(root.id, {
          kind: "pi.user",
          model: [
            {
              role: "user",
              content: "seed " + i + " " + "base material ".repeat(140),
              timestamp: stamp,
            },
          ],
        });
    }, ctx);
    fake.setResponses([
      async (context) => {
        input = context.messages;
        return fauxAssistantMessage("synthetic summary");
      },
    ]);
    const receipt = await admitManualCompaction(harness, storage, root, {
      requestId,
      runId,
      requestedAt: new Date(stamp).toISOString(),
      fingerprint: compactFingerprint(instructions),
      instructions,
    });
    await awaitWithContext(selected.promise, withAbortSignal(stop, ctx));
    if (order === "earlier") await addLate();
    await awaitWithContext(newEntries.promise, withAbortSignal(stop, ctx));
    resumeSelect.resolve();
    await harness.waitForTask(receipt.taskId, withAbortSignal(stop, ctx));
    assert(selection && input);
    const view = {};
    for (const commit of writes.filter((c) => c.seq <= selection.seq)) {
      const frame = { ops: [] };
      foldRootPresentation(
        view,
        { scope: { tenantId: runId, piSessionId: runId, runId }, commit },
        frame,
        true,
      );
      const kept = commit.writes.filter(
        (w) =>
          w.type === "entry" ||
          w.type === "conversation" ||
          (w.type === "document.create" && w.record.kind === "pi.agent"),
      );
      visible.push({ seq: commit.seq, nextId: commit.nextId, entries: kept, ops: frame.ops });
    }
    const ledger = structuredClone(writes.filter((c) => c.seq <= selection.seq));
    for (const c of ledger)
      for (const w of c.writes) {
        if (
          w.type === "task" &&
          w.value.kind === "pi.compaction" &&
          w.value.state.checkpoint?.phase === "summarize"
        ) {
          delete w.value.state.checkpoint.tail;
          delete w.value.state.checkpoint.firstKept;
        }
      }
    return {
      tail: selection.tail,
      firstKept: selection.firstKept,
      selectedAt: selection.seq,
      summaryIncludesNew: JSON.stringify(input).includes(added),
      visible,
      ledger,
    };
  } finally {
    resumeSelect.resolve();
    await harness.close(ctx);
  }
}
const a = await trial("earlier"),
  b = await trial("later");
const digest = (v) => createHash("sha256").update(JSON.stringify(v)).digest("hex");
console.log(
  JSON.stringify(
    [a, b].map(({ visible, ledger, ...info }) => ({
      ...info,
      digest: digest(visible),
      nativeDigestWithoutBounds: digest(ledger),
      frames: visible.length,
    })),
  ),
);
const selected = (op) =>
  op.kind === "compact-transition" &&
  op.args[7] === "pma.compact-task" &&
  JSON.parse(op.args[8]).record.state.checkpoint?.phase === "summarize";
for (const r of [a, b]) {
  const facts = r.visible.flatMap((c) => c.ops.filter(selected));
  assert.equal(facts.length, 1);
  const cp = JSON.parse(facts[0].args[8]).record.state.checkpoint;
  assert.deepEqual(
    { firstKept: cp.firstKept, tail: cp.tail },
    { firstKept: r.firstKept, tail: r.tail },
  );
}
const withoutRange = (v) =>
  v.visible.map((frame) => ({
    ...frame,
    ops: frame.ops.map((op) => {
      if (!selected(op)) return op;
      const val = JSON.parse(op.args[8]);
      delete val.record.state.checkpoint.firstKept;
      delete val.record.state.checkpoint.tail;
      return { ...op, args: [...op.args.slice(0, 8), JSON.stringify(val)] };
    }),
  }));
assert.deepEqual(withoutRange(a), withoutRange(b));
assert.deepEqual(a.ledger, b.ledger);
assert.notEqual(a.tail, b.tail);
assert.notEqual(a.firstKept, b.firstKept);
assert(!a.summaryIncludesNew && b.summaryIncludesNew);

// Exercise a normal way for chat history to grow after manual compaction starts:
// the already dispatched tool returns during the summary model request.
async function toolCompletesDuringSummary() {
  const model = createModels(),
    fake = fauxProvider({ tokensPerSecond: 0 }),
    registry = createRegistry(),
    storage = new MemoryStorage();
  model.setProvider(fake.provider);
  const started = Promise.withResolvers(),
    finishTool = Promise.withResolvers(),
    summarizing = Promise.withResolvers(),
    finishSummary = Promise.withResolvers(),
    afterTool = Promise.withResolvers();
  registry.install(
    defineExtension({
      name: "native_tool",
      tools: [
        defineTool({
          name: "inspect",
          description: "Return a held test result",
          parameters: Type.Object({}),
          async execute() {
            started.resolve();
            await finishTool.promise;
            return { content: [{ type: "text", text: "Two tests failed" }] };
          },
        }),
      ],
    }),
  );
  fake.setResponses([
    fauxAssistantMessage(fauxToolCall("inspect", {}, { id: "check-tests" }), {
      stopReason: "toolUse",
    }),
    async () => {
      summarizing.resolve();
      await finishSummary.promise;
      return fauxAssistantMessage("summary");
    },
    async () => {
      afterTool.resolve();
      return fauxAssistantMessage("Tests have finished");
    },
  ]);
  const h = await Harness.open(
    storage,
    {
      models: model,
      registry,
      settings: {
        compaction: { enabled: false, reserveTokens: 1024, keepRecentTokens: 64 },
        retry: { maxRetries: 0 },
      },
    },
    ctx,
  );
  const limit = withAbortSignal(AbortSignal.timeout(10000), ctx);
  try {
    const m = fake.getModel(),
      root = await h.root(ctx, { agent: { model: { provider: m.provider, modelId: m.id } } });
    await root.commit(async (tx) => {
      for (let i = 0; i < 6; i++)
        await tx.appendEntry(root.id, {
          kind: "pi.user",
          model: [{ role: "user", content: "earlier context ".repeat(130), timestamp: stamp + i }],
        });
    }, ctx);
    await root.submit({ type: "input", requestId: runId, content: "Run the tests" }, ctx);
    await awaitWithContext(started.promise, limit);
    const receipt = await admitManualCompaction(h, storage, root, {
      requestId,
      runId,
      fingerprint: compactFingerprint(instructions),
      instructions,
      requestedAt: new Date(stamp).toISOString(),
    });
    await awaitWithContext(summarizing.promise, limit);
    const before = (await storage.scanEntries({ conversationId: root.id }, 128, undefined, ctx))
      .items;
    finishTool.resolve();
    await awaitWithContext(afterTool.promise, limit);
    const after = (await storage.scanEntries({ conversationId: root.id }, 128, undefined, ctx))
      .items;
    const additions = after.filter((e) => !before.some((b) => b.id === e.id));
    const tool = additions.find((e) => e.kind === "pi.tool-result");
    assert(tool && JSON.stringify(tool.model).includes("Two tests failed"));
    assert(!additions.some((e) => e.kind === "pi.user"));
    assert.equal((await h.getTask(receipt.taskId, ctx)).state.status, "running");
    console.log(
      JSON.stringify({ summaryStillRunning: true, newToolResult: tool.id, newUserEntries: 0 }),
    );
  } finally {
    finishTool.resolve();
    finishSummary.resolve();
    await h.close(ctx);
  }
}
await toolCompletesDuringSummary();
