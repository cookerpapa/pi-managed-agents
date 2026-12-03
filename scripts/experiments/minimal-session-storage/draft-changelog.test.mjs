import { describe, it, expect } from "vitest";
import { DraftChangelog } from "./draft-changelog.mjs";
import { WriterText } from "./writer-text.mjs";

function disk() {
  const records = [],
    transactions = [];
  let retirement;
  const wire = {
    async scan(until, visit) {
      const n = until ?? BigInt(records.length);
      for (let i = 0; i < Number(n); i++) {
        const [k, v] = records[i];
        visit(k, v, BigInt(i));
      }
      return n;
    },
    async write(edits) {
      const batch = [...edits];
      transactions.push(batch);
      records.push(...batch);
    },
    async confirmRetirement() {
      await retirement;
    },
    async close() {},
  };
  return {
    records,
    transactions,
    open: (floor = 0n) =>
      DraftChangelog.open(
        "cluster/source/2",
        wire,
        () => true,
        () => {},
        floor,
      ),
    hold(p) {
      retirement = p;
    },
  };
}
const owner = {
  tenant: "t",
  session: "s",
  turn: "r",
  flow_id: "f",
  writer: "w",
  epoch: 1,
  firstOffset: 0n,
};
const edit = (text, seq, id = "answer", clear = false) => ({
  owner,
  id,
  text,
  seq,
  eventId: "e" + seq,
  clear,
});
const fail = () => {
  throw Error("Unnecessary source read");
};

describe("broker draft checkpoint", () => {
  it("keeps all large Unicode chunks, rewrites only the bounded tail, and fences cleanup behind WAL durability", async () => {
    const store = disk(),
      a = await store.open();
    const text = "a".repeat(16383) + "😀" + "支付".repeat(710000);
    await a.record(0n, [edit(text, 1)]);
    await a.flush();
    const initial = store.transactions.at(-1);
    expect(initial.length).toBeGreaterThan(70);
    expect(initial.every(([, v]) => v.length < 128 * 1024)).toBe(true);
    await a.record(1n, [edit("完", 2)]);
    await a.flush();
    expect(store.transactions.at(-1)).toHaveLength(2);
    expect(store.transactions.at(-1).some(([k]) => k === "coverage")).toBe(true);
    const b = await store.open();
    const saved = b.seedFor(owner).get("answer");
    expect(saved.parts).toBeUndefined();
    expect(saved.contentHash).toBeTruthy();
    const parts = new Map();
    for (const [k, v] of store.records)
      if (k !== "coverage") parts.set(JSON.parse(k)[2], JSON.parse(v).text);
    expect([...parts.values()].join("")).toBe(text + "完");
    const gate = Promise.withResolvers();
    store.hold(gate.promise);
    await a.record(2n, [{ owner, kind: "close" }]);
    const finishing = a.flush();
    await new Promise((r) => setTimeout(r, 5));
    expect(a.durableThrough).toBe(1n);
    const before = await store.open();
    expect(before.restoredBlocks).toBe(1);
    await before.close();
    gate.resolve();
    await finishing;
    const c = await store.open();
    expect(c.restoredBlocks).toBe(0);
    expect(c.restoredThrough).toBe(2n);
    await Promise.all([a.close(), b.close(), c.close()]);
  });
  it("applies a replacement only to its own writer and message and rejects an incomplete compacted key set", async () => {
    const store = disk(),
      a = await store.open(),
      other = { ...owner, session: "s2", flow_id: "f2" };
    await a.record(0n, [
      edit("long text", 1),
      edit("other answer", 2, "x"),
      { ...edit("neighbour", 1), owner: other },
    ]);
    await a.flush();
    await a.record(1n, [edit("replacement", 3, "answer", true), edit("", 4, "x", true)]);
    await a.flush();
    const b = await store.open();
    expect(b.seedFor(owner).get("answer").parts.join("")).toBe("replacement");
    expect(b.seedFor(owner).has("x")).toBe(false);
    expect(b.seedFor(other).get("answer").parts.join("")).toBe("neighbour");
    // Drop a surviving chunk but leave the committed marker; a key maximum alone would pass.
    store.records.splice(
      store.records.findIndex(
        ([k, v]) => k !== "coverage" && v && JSON.parse(v).text === "neighbour",
      ),
      1,
    );
    await expect(store.open(1n)).rejects.toThrow("Incomplete draft changelog checkpoint");
    const repaired = await store.open(0n);
    expect(repaired.restoredThrough).toBeNull();
    expect(repaired.repaired).toBe(true);
    await repaired.record(0n, [edit("source reconstruction", 1)]);
    await repaired.flush();
    const c = await store.open();
    expect(c.seedFor(owner).get("answer").parts.join("")).toBe("source reconstruction");
    await Promise.all([a, b, repaired, c].map((j) => j.close()));
  });
  it("uses the accepted source when a recovered body disagrees and does not reuse another Flow", async () => {
    const store = disk(),
      a = await store.open();
    await a.record(0n, [edit("cached", 1)]);
    await a.flush();
    const b = await store.open(),
      text = new WriterText();
    text.blocks.set("answer", {
      first: 0n,
      lastOffset: 0n,
      seq: 1,
      eventId: "e1",
      bytes: 6,
      parts: ["source"],
    });
    text.bytes = 6;
    expect(b.seedFor({ ...owner, flow_id: "fork" })).toBeUndefined();
    await b.reconcile([{ ...owner, text }], fail);
    await b.flush();
    const c = await store.open();
    expect(c.seedFor(owner).get("answer").parts.join("")).toBe("source");
    expect(b.adoptedBlocks).toBe(0);
    await Promise.all([a, b, c].map((j) => j.close()));
  });
});
