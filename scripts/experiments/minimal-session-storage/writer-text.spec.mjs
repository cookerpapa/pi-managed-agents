import { describe, it, expect } from "vitest";
import { randomUUID } from "node:crypto";
import { resolveDurableText } from "@pi-cloud/protocol";
import { captureNativeUsage } from "./native-usage-fixture.mjs";
import { FamilyPresentation } from "./family-presentation.mjs";
import { WriterText } from "./writer-text.mjs";

describe("independent Session interrupted text", () => {
  it("recovers the displayed prefix from its own source records after exceeding the memory budget", async () => {
    const { commits } = await captureNativeUsage(randomUUID());
    const session = randomUUID(),
      turn = randomUUID();
    const presenter = new FamilyPresentation();
    presenter.bind(1, {
      sessionId: session,
      turnId: turn,
      piSessionId: session,
      runId: turn,
      tenantId: randomUUID(),
      writerId: randomUUID(),
      fencingToken: 1,
    });
    const retained = new Map(),
      tail = new WriterText(16);
    let expected = "",
      replays = 0,
      frozen,
      appendReferences = 0;
    for (const commit of commits) {
      const change = presenter.prepare(commit);
      const fact = { commit, display: change.display };
      const offset = BigInt(commit.seq);
      retained.set(offset, fact);
      for (const d of change.display
        .flatMap((x) => x.events)
        .filter((x) => x.event.type === "assistant.text.delta")) {
        const event = resolveDurableText(commit, d, () => {
          throw Error("Unexpected previous document read");
        });
        if (!event.payload.settledMessageId) {
          expected = event.payload.replace ? event.payload.text : expected + event.payload.text;
          if (d.source.kind === "write") appendReferences++;
        }
      }
      tail.accept(fact, offset);
      tail.accept(fact, offset);
      expect(tail.bytes).toBeLessThanOrEqual(16);
      if (!frozen && expected.length > 64 && tail.blocks.size) {
        frozen = await tail.freeze(async (first, last, apply) => {
          replays++;
          for (let i = first; i <= last; i++) apply(retained.get(i), i);
        });
        expect(frozen.map((b) => b.text).join("")).toBe(expected);
      }
      change.confirmed();
    }
    expect(frozen).toBeDefined();
    expect(appendReferences).toBeGreaterThan(0);
    expect(replays).toBe(1);
    expect(
      await tail.freeze(() => {
        throw Error("Settled text was retained");
      }),
    ).toEqual([]);
  }, 20000);
});
