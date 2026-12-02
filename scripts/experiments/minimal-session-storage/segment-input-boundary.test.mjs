// Each case runs the pinned native tool loop. The in-memory mailbox isolates Pi
// semantics; the PostgreSQL/RF3 suites exercise real reservation and fencing.
import assert from "node:assert/strict";
import { it } from "vitest";
import { Type } from "@earendil-works/pi-ai";
import { createModels } from "@earendil-works/pi-ai/models";
import {
  fauxProvider,
  fauxAssistantMessage,
  fauxToolCall,
} from "@earendil-works/pi-ai/providers/faux";
import {
  Harness,
  MemoryStorage,
  createRegistry,
  defineExtension,
  defineTool,
  hook,
  GenerationTask,
  InboxDoc,
  LiveDoc,
} from "@earendil-works/pi-durable";
import { BACKGROUND_CONTEXT as ctx } from "@earendil-works/chord/context";
import { SteerHint } from "./steer-hint.mjs";
import { connectSessionCompaction } from "./segment-compact-worker.mjs";
import { connectSessionInputs } from "./segment-input-worker.mjs";

it.each(["ordinary", "terminate", "handoff", "reset"])(
  "places external input at the %s native boundary",
  async (mode) => {
    const started = Promise.withResolvers(),
      release = Promise.withResolvers(),
      registry = createRegistry(),
      models = createModels(),
      fake = fauxProvider({ tokensPerSecond: 0 });
    const decisions = [],
      seen = [],
      store = new MemoryStorage();
    let boundary;
    registry.install(
      defineExtension({
        name: "test",
        hooks: [
          hook(GenerationTask, {
            afterTools: (_a, _r, api, c) => boundary.postTools(api.taskId, c),
            onYield: (_answer, api) => boundary.onYield(api.taskId),
          }),
        ],
        tools: [
          defineTool({
            name: "gate",
            description: "Finish on demand",
            parameters: Type.Object({}),
            execute: async () => {
              started.resolve();
              await release.promise;
              return {
                content: [{ type: "text", text: "result" }],
                ...(mode === "terminate"
                  ? { control: { terminate: true } }
                  : mode === "handoff"
                    ? { control: { handoff: "new context" } }
                    : {}),
              };
            },
          }),
        ],
      }),
    );
    models.setProvider(fake.provider);
    fake.setResponses([
      fauxAssistantMessage(fauxToolCall("gate", {}, { id: "gate-1" }), { stopReason: "toolUse" }),
      async (context) => {
        seen.push(context.messages);
        return fauxAssistantMessage("done");
      },
    ]);
    const h = await Harness.open(
      store,
      { registry, models, settings: { compaction: { enabled: false } } },
      ctx,
    );
    try {
      const m = fake.getModel(),
        root = await h.root(ctx, { agent: { model: { provider: m.provider, modelId: m.id } } });
      const mail = {
        state: "pending",
        id: "external",
        mode: "steer",
        source: "user",
        body: "steer-once",
        uploads: [],
      };
      boundary = connectSessionInputs({
        conversation: root,
        harness: h,
        storage: store,
        job: { scope: {}, steerHint: new SteerHint(), authority: { assertActive() {} } },
        inputs: {
          async selectAt(_s, at) {
            if (mail.state !== "pending" || at !== "postTools") return;
            mail.state = "sending";
            decisions.push(at);
            return mail;
          },
          async releaseBeforePlacement() {
            mail.state = "pending";
          },
        },
      });
      const first = await root.submit(
        { type: "input", requestId: "first", content: "use tool" },
        ctx,
      );
      await started.promise;
      if (mode === "reset")
        await root.submit(
          {
            type: "write",
            entry: {
              kind: "test.reset",
              head: "self",
              model: [{ role: "user", content: "new context", timestamp: 1 }],
            },
          },
          ctx,
        );
      release.resolve();
      await boundary.finish();
      assert.equal(seen.length, mode === "ordinary" ? 1 : 0);
      if (mode === "ordinary")
        assert.equal(JSON.stringify(seen[0]).split("steer-once").length - 1, 1);
      assert.deepEqual(decisions, ["postTools"]);
      const result = await store.submissionByRequest(root.id, "external", ctx);
      assert.equal(result?.status, mode === "ordinary" ? "done" : undefined);
      const initial = await first.wait(ctx);
      if (mode === "ordinary") assert.equal(result.answer, initial.answer);
      else assert.equal(mail.state, "pending");
      assert.deepEqual((await h.snapshot(InboxDoc, root.id, ctx)).items, []);
    } finally {
      release.resolve();
      await h.close(ctx);
    }
  },
);

it("leaves subsequent mail in PG when the original native input fails", async () => {
  const store = new MemoryStorage(),
    harness = await Harness.open(
      store,
      { registry: createRegistry(), models: createModels() },
      ctx,
    );
  try {
    const root = await harness.root(ctx),
      selections = [];
    const boundary = connectSessionInputs({
      job: { scope: {}, steerHint: new SteerHint(), authority: { assertActive() {} } },
      storage: store,
      harness,
      conversation: root,
      inputs: {
        async selectAt(_s, at) {
          selections.push(at);
          assert.equal(at, "start");
          return { id: "no-model", source: "user", mode: "input", body: "hello", uploads: [] };
        },
      },
    });
    await boundary.start();
    assert.equal((await boundary.finish()).status, "unanswered");
    assert.deepEqual(selections, ["start"]);
  } finally {
    await harness.close(ctx);
  }
});

it("releases a reservation on definite attachment preparation failure", async () => {
  let released;
  const boundary = connectSessionInputs({
    job: { scope: {}, steerHint: new SteerHint(), authority: { assertActive() {} } },
    inputs: {
      async selectAt() {
        return { id: "attachment", body: "image", uploads: [] };
      },
      async releaseBeforePlacement(_scope, id) {
        released = id;
      },
    },
    prepare: async () => {
      throw Error("attachment unavailable");
    },
  });
  await assert.rejects(boundary.start(), /attachment unavailable/);
  assert.equal(released, "attachment");
});

it("skips clean tool boundaries and preserves a notice arriving during an empty check", async () => {
  const hint = new SteerHint();
  hint.clear(hint.ticket);
  let reads = 0;
  const started = Promise.withResolvers(),
    resume = Promise.withResolvers();
  const boundary = connectSessionInputs({
    job: { scope: {}, steerHint: hint, authority: { assertActive() {} } },
    inputs: {
      async selectAt(_s, _at, _task, onEmpty) {
        reads++;
        started.resolve();
        await resume.promise;
        onEmpty();
      },
    },
  });
  for (let i = 0; i < 100; i++) await boundary.postTools(i + 1, ctx);
  assert.equal(reads, 0);
  hint.mark();
  const first = boundary.postTools(101, ctx);
  await started.promise;
  hint.mark();
  resume.resolve();
  await first;
  assert.notEqual(hint.ticket, null);
  await boundary.postTools(102, ctx);
  assert.equal(hint.ticket, null);
  assert.equal(reads, 2);
});

it("keeps a new hint received while the previous last steer is being prepared", async () => {
  const hint = new SteerHint(),
    prepare = Promise.withResolvers(),
    proceed = Promise.withResolvers();
  const boundary = connectSessionInputs({
    job: { scope: {}, steerHint: hint, authority: { assertActive() {} } },
    inputs: {
      async selectAt() {
        return { id: "last", source: "user", body: "test", uploads: [], more_steers: false };
      },
    },
    conversation: {
      async commit() {
        return true;
      },
    },
    prepare: async () => {
      prepare.resolve();
      await proceed.promise;
      return "test";
    },
  });
  const applying = boundary.postTools(1, ctx);
  await prepare.promise;
  hint.mark();
  proceed.resolve();
  await applying;
  assert.notEqual(hint.ticket, null);
});

it("defers a manual compact through a tool round and places its summary while chat is idle", async () => {
  const entered = Promise.withResolvers(),
    release = Promise.withResolvers();
  const models = createModels(),
    fake = fauxProvider({ tokensPerSecond: 0 });
  models.setProvider(fake.provider);
  const registry = createRegistry(),
    store = new MemoryStorage();
  let compacts,
    signalMail,
    pending,
    selections = 0;
  registry.install(
    defineExtension({
      name: "compact-tool-boundary",
      hooks: [
        hook(GenerationTask, { afterTools: (_a, _r, api) => compacts.postTools(api.taskId) }),
      ],
      tools: [
        defineTool({
          name: "gate",
          description: "Finish on demand",
          parameters: Type.Object({}),
          execute: async () => {
            entered.resolve();
            await release.promise;
            return { content: [{ type: "text", text: "settled tool result" }] };
          },
        }),
      ],
    }),
  );
  const h = await Harness.open(
    store,
    {
      registry,
      models,
      settings: {
        compaction: { enabled: false, keepRecentTokens: 64 },
      },
    },
    ctx,
  );
  try {
    const model = fake.getModel();
    const root = await h.root(ctx, {
      agent: { model: { provider: model.provider, modelId: model.id } },
    });
    await root.commit(async (tx) => {
      for (let i = 0; i < 4; i++) {
        await tx.appendEntry(root.id, {
          kind: "pi.user",
          model: [{ role: "user", content: "old context ".repeat(450), timestamp: i }],
        });
        await tx.appendEntry(root.id, {
          kind: "pi.assistant",
          model: [fauxAssistantMessage("old response")],
        });
      }
    }, ctx);
    const fresh = async () => (await root.context(ctx)).entries;
    fake.setResponses([
      fauxAssistantMessage(
        [
          { type: "text", text: "I will check the payment log." },
          fauxToolCall("gate", {}, { id: "current-tool" }),
        ],
        { stopReason: "toolUse" },
      ),
      async () => {
        assert.equal((await h.snapshot(LiveDoc, root.id, ctx)).run, undefined);
        return fauxAssistantMessage("serial summary");
      },
    ]);
    compacts = connectSessionCompaction(
      {
        id: "chat-turn",
        scope: {},
        authority: { assertCurrent() {} },
        stopSignal: new AbortController().signal,
        watchCompact(f) {
          signalMail = f;
          return () => {};
        },
      },
      {
        async selectAt(_scope, at) {
          assert.equal(at, "compact");
          selections++;
          const mail = pending;
          pending = undefined;
          return mail;
        },
      },
      { harness: h },
      root,
      store,
    );
    const first = await root.submit(
      { type: "input", requestId: "chat", content: "run the tool" },
      ctx,
    );
    await entered.promise;
    assert(
      (await fresh()).some((e) =>
        e.model.some(
          (m) =>
            m.role === "assistant" &&
            m.content.some((c) => c.type === "text" && c.text === "I will check the payment log."),
        ),
      ),
    );
    pending = {
      id: "compact-request",
      fingerprint: "hash",
      accepted_at: new Date(),
      body: "Keep only criteria",
    };
    signalMail();
    assert.equal(selections, 0);
    release.resolve();
    await root.waitForIdle(ctx);
    assert.equal((await first.status(ctx)).reason, "aborted");
    assert((await fresh()).some((e) => e.model.some((m) => m.role === "toolResult")));
    assert.equal(await compacts.finishAtIdle(), "applied");
    assert.equal(selections, 1);
    const history = await fresh();
    assert.equal(history.filter((e) => e.kind === "pi.compaction").length, 1);
    assert.deepEqual((await h.snapshot(InboxDoc, root.id, ctx)).items, []);
  } finally {
    release.resolve();
    compacts?.close();
    await h.close(ctx);
  }
});
