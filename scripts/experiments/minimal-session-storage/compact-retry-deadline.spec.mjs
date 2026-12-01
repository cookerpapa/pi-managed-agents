import assert from "node:assert/strict";
import { it } from "vitest";
import { Harness, MemoryStorage, createRegistry } from "@earendil-works/pi-durable";
import { createModels } from "@earendil-works/pi-ai/models";
import { fauxProvider, fauxAssistantMessage } from "@earendil-works/pi-ai/providers/faux";
import { BACKGROUND_CONTEXT as ctx } from "@earendil-works/chord/context";
import { admitManualCompaction } from "../../../packages/sandbox-supervisor/src/durable/manual-compaction.ts";
import { compactFingerprint } from "@pi-cloud/pi-session-postgres/durable";
import { foldRootPresentation } from "./root-presentation-frame.mjs";
const base = 10_000_000,
  runId = "00000000-0000-4000-8000-000000000052",
  requestId = "00000000-0000-4000-8000-000000000100";
async function trial(latency) {
  let now = base;
  const seen = Promise.withResolvers(),
    records = [],
    facts = [];
  let retry;
  class Storage extends MemoryStorage {
    async commit(writes) {
      const p = this.prepareCommit(writes);
      p.apply();
      const c = { seq: p.seq, nextId: this.nextId, writes: structuredClone(p.writes) };
      records.push(c);
      const frame = { ops: [] };
      foldRootPresentation(
        {},
        { scope: { tenantId: runId, piSessionId: runId, runId }, commit: c },
        frame,
        true,
      );
      facts.push({
        seq: c.seq,
        entries: c.writes.filter((w) => w.type === "entry" || w.record?.kind === "pi.agent"),
        ops: frame.ops,
      });
      for (const w of c.writes)
        if (w.type === "task" && w.value.state.checkpoint?.phase === "retry") {
          retry = w.value.state.checkpoint;
          seen.resolve();
        }
      return p.seq;
    }
  }
  const storage = new Storage(),
    models = createModels(),
    m = fauxProvider({ tokensPerSecond: 0 });
  const model = m.getModel();
  models.setProvider(m.provider);
  const settings = {
    compaction: { enabled: false, reserveTokens: 1024, keepRecentTokens: 64 },
    retry: { enabled: true, maxRetries: 1, baseDelayMs: 400 },
  };
  const h = await Harness.open(
    storage,
    { models, registry: createRegistry(), now: () => now, settings },
    ctx,
  );
  try {
    const c = await h.root(ctx, {
      agent: { model: { provider: model.provider, modelId: model.id } },
    });
    await c.commit(async (tx) => {
      for (let i = 0; i < 6; i++)
        await tx.appendEntry(c.id, {
          kind: "pi.user",
          model: [
            {
              role: "user",
              content: "fixture " + i + " " + "bounded material ".repeat(130),
              timestamp: base,
            },
          ],
        });
    }, ctx);
    m.setResponses([
      async () => {
        now = base + latency;
        return fauxAssistantMessage("", {
          stopReason: "error",
          errorMessage: "503 Service Unavailable",
          timestamp: base,
        });
      },
    ]);
    await admitManualCompaction(h, storage, c, {
      requestId,
      runId,
      requestedAt: new Date(base).toISOString(),
      fingerprint: compactFingerprint("retain constraints"),
      instructions: "retain constraints",
    });
    await Promise.race([
      seen.promise,
      new Promise((_, reject) => {
        const t = setTimeout(() => reject(Error("no retry")), 4000);
        t.unref();
      }),
    ]);
    return { facts: structuredClone(facts), records: structuredClone(records), retry, settings };
  } finally {
    await h.close(ctx);
  }
}
it("distinguishes the native retry deadline from a compaction's selected history", async () => {
  const a = await trial(0),
    b = await trial(1600);
  const withoutRetryTime = (trial) =>
    trial.facts.map((f) => ({
      ...f,
      ops: f.ops.map((op) => {
        if (op.kind !== "compact-transition") return op;
        const fact = JSON.parse(op.args[8]);
        const checkpoint = fact.record.state?.checkpoint;
        if (checkpoint?.phase !== "retry") return op;
        assert.equal(checkpoint.until, trial.retry.until);
        delete checkpoint.until;
        return { ...op, args: [...op.args.slice(0, 8), fact] };
      }),
    }));
  assert.deepEqual(withoutRetryTime(a), withoutRetryTime(b));
  for (const x of [a, b]) {
    const retry = x.facts.flatMap((f) =>
      f.ops
        .filter((op) => op.kind === "compact-transition")
        .map((op) => JSON.parse(op.args[8]).record.state?.checkpoint)
        .filter((cp) => cp?.phase === "retry"),
    );
    assert.equal(retry.length, 1);
    assert.equal(retry[0].attempt, 1);
    assert.equal(retry[0].until, x.retry.until);
  }
  assert.equal(a.records.at(-1).seq, b.records.at(-1).seq);
  assert.equal(a.records.at(-1).nextId, b.records.at(-1).nextId);
  const recoveredAt = base + 950;
  async function reopen(trace) {
    const storage = new MemoryStorage();
    for (const c of trace.records) {
      storage.nextId = c.nextId;
      storage.prepareCommit(c.writes, c.seq).apply();
    }
    const models = createModels(),
      fake = fauxProvider({ tokensPerSecond: 0 });
    models.setProvider(fake.provider);
    const called = Promise.withResolvers();
    fake.setResponses([
      async () => {
        called.resolve();
        return fauxAssistantMessage("summary");
      },
    ]);
    const h = await Harness.open(
      storage,
      { models, registry: createRegistry(), now: () => recoveredAt, settings: trace.settings },
      ctx,
    );
    try {
      h.resume();
      return await Promise.race([
        called.promise.then(() => true),
        new Promise((r) => setTimeout(() => r(false), 180)),
      ]);
    } finally {
      await h.close(ctx);
    }
  }
  const immediateA = await reopen(a),
    immediateB = await reopen(b);
  assert(immediateA && !immediateB);
  console.log(
    JSON.stringify({
      identicalProjectedChanges: true,
      nativeCutoff: a.records.at(-1).seq,
      range: [a.retry.firstKept, a.retry.tail],
      retryA: a.retry.until - base,
      retryB: b.retry.until - base,
      replacementAt: recoveredAt - base,
      immediateA,
      immediateB,
    }),
  );
});
