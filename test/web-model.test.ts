import { expect, it } from "vitest";
import { draftPlayback, navigators, snapshot, timeline, update, type Entry, type Snapshot } from "../web/model.ts";

const input = (position: number): Entry => ({
    position,
    type: "input",
    source: "user",
    messageId: String(position),
    text: "message " + position,
});
const call = (position: number): Entry => ({
    position,
    type: "assistant",
    outcome: "tools",
    parts: [{ type: "toolCall", callId: "same", name: "read", arguments: {} }],
});
const reply = (position: number): Entry => ({
    position,
    type: "toolResult",
    callId: "same",
    name: "read",
    text: "result " + position,
    failed: false,
});
const initial: Snapshot = {
    sessionId: "a",
    revision: "1/1",
    entries: [],
    before: null,
    preview: [],
    draft: null,
    gap: false,
    pending: [{ messageId: "1", text: "message 1", mode: "steer", editable: true }],
};

it("paces only the latest live batch and immediately reconciles snapshots, corrections and Stop", () => {
    const page = snapshot(null, initial, new Set());
    const first = update(page, { entries: [], draft: { op: "replace", text: "今天下雨了" } }, 100);
    const frame = draftPlayback(first.draft!, first.draftBatch!);
    expect([100, 150, 200, 250, 300, 350].map(frame)).toEqual(["今", "今天", "今天下", "今天下雨", "今天下雨了", "今天下雨了"]);
    const next = update(first, { entries: [], draft: { op: "append", text: "👩‍💻e\u0301。" } }, 180);
    const more = draftPlayback(next.draft!, next.draftBatch!);
    expect(more(180)).toBe("今天下雨了👩‍💻");
    expect(more(340)).toBe("今天下雨了👩‍💻e\u0301");
    expect(more(430)).toBe(next.draft);
    expect(update(next, { entries: [] }, 190).draftBatch).toBe(next.draftBatch);
    expect(snapshot(next, { ...initial, draft: next.draft }, new Set()).draftBatch).toBeUndefined();
    const fixed = update(next, { entries: [], draft: { op: "replace", text: "重新回答" } }, 210);
    expect(fixed).toMatchObject({ draft: "重新回答", draftBatch: undefined });
    const stopped = update(next, { entries: [], draft: { op: "clear" } }, 220);
    expect(stopped).toMatchObject({ draft: null, draftBatch: undefined });
});

it("reconciles the pending input, preview, draft and confirmed Entries by their own identities", () => {
    const question = input(1);
    const opening = snapshot(null, initial, new Set());
    const start = update(opening, { entries: [question], draft: { op: "append", text: "hel" } }, 0);
    const more = update(start, { entries: [question], draft: { op: "append", text: "lo" } }, 0);
    expect(more.draft).toBe("hello");
    expect(more.preview).toEqual([question]);
    expect(more.pending).toEqual([]);
    expect(more.read.has("1")).toBe(false);
    const retried = update(more, { entries: [], draft: { op: "replace", text: "new" } }, 0);
    const interruption: Entry = {
        position: 2,
        type: "assistant",
        outcome: "interrupted",
        parts: [{ type: "text", text: "new" }],
    };
    const done = update(retried, { entries: [interruption], draft: { op: "clear" } }, 0);
    expect(done.draft).toBeNull();
    const confirmed = snapshot(
        done,
        { ...initial, pending: [], entries: [question, interruption] },
        new Set(["1"]),
    );
    expect(timeline(confirmed).rows).toEqual([question, interruption]);
    expect(confirmed.preview).toEqual([]);
    expect(snapshot(confirmed, { ...initial, pending: [], entries: [question] }, new Set()).entries).toEqual([
        question,
    ]);
});

it("keeps loaded older pages when a snapshot overlaps, never resurrects a trimmed suffix", () => {
    const before = snapshot(null, { ...initial, entries: [input(1), input(2), input(4)] }, new Set());
    const next = snapshot(before, { ...initial, before: 4, entries: [input(4), input(6)] }, new Set());
    expect(next.entries.map((e) => e.position)).toEqual([1, 2, 4, 6]);
    expect(next.before).toBeNull();
    expect(snapshot(next, { ...initial, entries: [input(1)] }, new Set()).entries).toEqual([input(1)]);
});

it("keeps the earliest raw cursor when pruning moves an overlapping page backwards", () => {
    const old = snapshot(null, { ...initial, before: 951, entries: [input(952), input(999)] }, new Set());
    const trimmed = snapshot(old, { ...initial, before: 921, entries: [reply(921), input(952)] }, new Set());
    expect(trimmed.before).toBe(921);
    expect(trimmed.entries).toEqual([reply(921), input(952)]);
    expect(timeline(trimmed).missingCall).toBe(true);
    expect(timeline({ ...trimmed, entries: [call(920), ...trimmed.entries] }).missingCall).toBe(false);
    const advanced = snapshot(trimmed, { ...initial, before: 950, entries: [input(952), input(1001)] }, new Set());
    expect(advanced.before).toBe(921);
    expect(advanced.entries).toEqual([reply(921), input(952), input(1001)]);
});

it("pairs tool replies with the nearest open call, without pairing across a gap", () => {
    const separate = timeline({ entries: [call(1)], preview: [reply(2)], gap: true });
    expect(separate.rows).toEqual([call(1), { type: "gap", position: -1 }]);
    expect(timeline({ entries: [reply(2)], preview: [], gap: false }).missingCall).toBe(true);
    const cards = timeline({ entries: [call(1), reply(2), call(3)], preview: [reply(4)], gap: false });
    expect(cards.rows).toMatchObject([
        { parts: [{ result: { position: 2 } }] },
        { parts: [{ result: { position: 4 } }] },
    ]);
});

it("moves a twenty-button window over human messages only", () => {
    const entries: Entry[] = Array.from({ length: 58 }, (_, i) => input(i + 1));
    entries.splice(1, 0, { type: "input", position: 60, source: "agent", text: "internal" });
    const { rows } = timeline({ entries, preview: [], gap: false });
    const first = navigators(rows, 0);
    expect(first.items).toHaveLength(20);
    expect(first.items[1].caption).toBe("message 2");
    const end = navigators(rows, rows.length);
    expect(end.current).toBe(58);
    expect(end.items[0].caption).toBe("message 39");
});

it("appends ordered entries, replaces overlaps and ignores late previews of confirmed rows", () => {
    let feed = snapshot(null, { ...initial, entries: [input(1)] }, new Set());
    feed = update(feed, { entries: [input(2), call(4)] }, 0);
    const replacement: Entry = { ...input(2), type: "input", source: "agent", text: "corrected" };
    feed = update(feed, { entries: [reply(5), input(3), replacement, input(1)] }, 1);
    expect(feed.preview).toEqual([replacement, input(3), call(4), reply(5)]);
    expect(timeline(feed).rows.at(-1)).toMatchObject({ parts: [{ result: reply(5) }] });
    const confirmed = snapshot(feed, { ...initial, entries: [call(4)], preview: [reply(5)] }, new Set());
    expect(timeline(confirmed).rows).toMatchObject([{ parts: [{ result: reply(5) }] }]);
    expect(update(confirmed, { entries: [call(4)] }, 2).preview).toBe(confirmed.preview);
});

it("bounds a stalled preview, keeps recent pairs and clears the gap only on a new snapshot", () => {
    let feed = snapshot(null, { ...initial, entries: [call(1)] }, new Set());
    for (let i = 2; i <= 257; ++i) feed = update(feed, { entries: [i % 2 ? call(i) : reply(i)] }, i);
    expect(feed.preview).toHaveLength(128);
    expect(feed.gap).toBe(true);
    const { rows, missingCall } = timeline(feed);
    expect(rows.slice(0, 2)).toEqual([call(1), { type: "gap", position: -1 }]);
    expect(missingCall).toBe(false);
    expect(rows.at(-2)).toMatchObject({ parts: [{ result: reply(256) }] });
    const next = snapshot(feed, { ...initial, entries: [call(257)], preview: [reply(258)] }, new Set());
    expect(next.gap).toBe(false);
    expect(timeline(next).rows).toMatchObject([{ parts: [{ result: reply(258) }] }]);
});

it("counts only new payloads on ordered updates and bounds multi-byte previews", () => {
    let reads = 0;
    const large = (position: number): Entry => ({
        position, type: "input", source: "agent", get text() { reads++; return "界".repeat(700_000); },
    });
    let feed = snapshot(null, { ...initial, preview: [large(1)] }, new Set());
    for (let i = 2; i < 25; ++i) feed = update(feed, { entries: [input(i)] }, i);
    feed = update(feed, { entries: [large(25)] }, 25);
    expect(reads).toBe(2);
    expect(feed.gap).toBe(true);
    expect(feed.preview[0].position).toBe(2);
    expect(feed.previewBytes).toBeLessThanOrEqual(4 * 1024 * 1024);
});
