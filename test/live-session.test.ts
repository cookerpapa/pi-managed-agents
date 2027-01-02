import { randomUUID as uuid } from "node:crypto";
import { once } from "node:events";
import type { AddressInfo } from "node:net";
import { setTimeout as delay } from "node:timers/promises";
import { Pool } from "pg";
import { WebSocket } from "ws";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { createModels } from "@earendil-works/pi-ai/models";
import { fauxProvider, fauxAssistantMessage as answer } from "@earendil-works/pi-ai/providers/faux";
import { type EntryId, type EntryRecord, type Seq, ROOT_CONVERSATION_ID } from "@earendil-works/pi-durable";
import { createAccountServer } from "../src/account-api.ts";
import { provisionUser } from "../src/authentication.ts";
import {
    migratePostgres,
    startSessionWorker,
    startWakeScheduler,
    SessionLeases,
    forkSession,
    changeHistory,
    historyVersion,
} from "../src/index.ts";
import { PartitionProjection, type ProjectionRecord } from "../src/postgres-projector.ts";
import { displayEntry, type TranscriptEntry } from "../src/transcript.ts";
import * as transcript from "../src/transcript.ts";
import { LiveSessions } from "../src/live-session.ts";
import { LiveConnections } from "../src/live-transport.ts";
import { WorkerPreviews, type Preview } from "../src/worker-preview.ts";
import type { KafkaWriter } from "../src/kafka-writer.ts";
import { isDraftOp } from "../src/kafka-drafts.ts";

const origin = "https://chat.example",
    base = process.env.PMA_TEST_DATABASE_URL;
const model = { provider: "live-test", modelId: "faux-1" };
const post = (text: string) => ({ sessionId: uuid(), requestKey: uuid(), content: text, mode: "followUp" });

function capture(response: Response) {
    expect(response.status).toBe(200);
    const reader = response.body!.pipeThrough(new TextDecoderStream()).getReader();
    const events: { event: string; data: any }[] = [];
    const closed = (async () => {
        let buffer = "";
        for (;;) {
            const next = await reader.read();
            if (next.done) return;
            buffer += next.value;
            let i;
            while ((i = buffer.indexOf("\n\n")) >= 0) {
                const frame = buffer.slice(0, i);
                buffer = buffer.slice(i + 2);
                if (frame.startsWith(":")) continue;
                const [event, data] = frame.split("\n");
                events.push({ event: event.slice(7), data: JSON.parse(data.slice(6)) });
            }
        }
    })();
    return {
        events,
        closed,
        close: () => reader.cancel(),
        snapshots: () => events.filter((e) => e.event === "session.snapshot").map((e) => e.data),
    };
}

it("keeps private model and tool metadata out of both views", () => {
    const item = (kind: string, message: unknown) =>
        displayEntry({ id: 1 as EntryId, conversationId: ROOT_CONVERSATION_ID, kind, model: [message] } as EntryRecord);
    expect(item("pi.system", { role: "system", content: "SECRET" })).toBeUndefined();
    expect(
        item("pi.assistant", {
            role: "assistant",
            stopReason: "toolUse",
            apiKey: "SECRET",
            content: [
                { type: "thinking", thinking: "SECRET" },
                { type: "text", text: "plan", textSignature: "SECRET" },
                { type: "toolCall", name: "echo", id: "c", arguments: { text: "ok" }, thoughtSignature: "SECRET" },
            ],
        }),
    ).toEqual({
        position: 1,
        type: "assistant",
        outcome: "tools",
        parts: [
            { type: "text", text: "plan" },
            { type: "toolCall", callId: "c", name: "echo", arguments: { text: "ok" } },
        ],
    });
    expect(
        item("pi.tool-result", {
            role: "toolResult",
            toolName: "echo",
            toolCallId: "c",
            details: { secret: "SECRET" },
            content: [{ type: "text", text: "ok" }],
            isError: false,
        }),
    ).toEqual({ position: 1, type: "toolResult", name: "echo", callId: "c", text: "ok", failed: false });
    expect(item("pi.compaction", { role: "user", content: "SECRET" })).toEqual({ position: 1, type: "compaction" });
});

it("shares threshold reads, folds concurrent frames into a bounded snapshot and recovers the gap", async () => {
    const actor = { userId: uuid(), tenantId: uuid() }, sessionId = uuid(), leaseId = uuid();
    const sinks: ((frame: unknown) => void)[] = [];
    vi.spyOn(LiveConnections.prototype, "subscribe").mockImplementation((_url, _lease, receive) => {
        sinks.push(receive);
        return () => {};
    });
    const snapshot = { leaseId, nextSeq: 1, lastAnswer: 0,
        page: { sessionId, revision: "1/1", pending: [], before: null, entries: [] } };
    const read = vi.spyOn(transcript, "transcriptPage").mockResolvedValue(snapshot);
    const db = new Pool();
    const live = new LiveSessions(db, { schedulerUrl: "ws://scheduler", secret: uuid() });
    const subscribe = () => {
        const frames: { gap: boolean; preview: TranscriptEntry[]; draft: string | null }[] = [];
        live.subscribe(actor, sessionId, leaseId, raw => {
            if (raw.startsWith("event: session.snapshot")) frames.push(JSON.parse(raw.split("data: ")[1]));
        }, () => { throw Error("Feed failed"); });
        return frames;
    };
    const send = (seq: number, text = "line") => sinks[1]({
        sessionId, seq, omitted: 0, snapshot: seq === 1,
        entries: [{ seq, item: { position: seq, type: "input", source: "user", text } }],
    } satisfies Preview);
    try {
        const first = subscribe();
        sinks[0]("ws://worker");
        send(1);
        await delay(0);
        for (let i = 2; i <= 127; ++i) send(i);
        expect(read).toHaveBeenCalledOnce();
        let finish!: () => void;
        read.mockImplementationOnce(() => new Promise(resolve => { finish = () => resolve(snapshot); }));
        send(128);
        const second = subscribe();
        for (let i = 129; i <= 260; ++i) send(i);
        send(180, "late");
        finish();
        await delay(0);
        expect(read).toHaveBeenCalledTimes(2);
        expect(first.at(-1)).toEqual(second.at(-1));
        expect(first.at(-1)?.gap).toBe(true);
        expect(first.at(-1)?.preview.map(e => e.position)).toEqual(Array.from({ length: 50 }, (_, i) => 211 + i));
        send(261, "界".repeat(700_000));
        expect(read).toHaveBeenCalledTimes(2);
        send(262, "界".repeat(700_000));
        await delay(0);
        expect(read).toHaveBeenCalledTimes(3);
        expect(second.at(-1)?.preview.map(e => e.position)).toEqual([262]);
        expect(second.at(-1)?.gap).toBe(true);
        let projected = 261;
        const query = vi.spyOn(db, "query").mockImplementation((async (sql: string) => ({
            rows: sql.includes("next_seq") ? [{ session_id: sessionId, next_seq: String(projected) }] : [],
        })) as never);
        const heartbeat = () => live.reconcileMail([[sessionId, actor.userId]]);
        await heartbeat();
        expect(read).toHaveBeenCalledTimes(3);
        projected = 263;
        read.mockResolvedValue({ ...snapshot, nextSeq: projected });
        await heartbeat();
        await delay(0);
        expect(first.at(-1)).toMatchObject({ gap: false, preview: [] });
        expect(read).toHaveBeenCalledTimes(4);
        query.mockClear();
        await heartbeat();
        expect(query).toHaveBeenCalledOnce(); // Only the regular mailbox check.
        const result = { position: 263, type: "toolResult", callId: "c", name: "read", failed: false, text: "" } as const;
        sinks[1]({ sessionId, seq: 263, omitted: 0, snapshot: false,
            entries: [{ seq: 263, item: result, confirm: true }] } satisfies Preview);
        await heartbeat();
        expect(read).toHaveBeenCalledTimes(4);
        projected++;
        read.mockResolvedValue({ ...snapshot, nextSeq: projected,
            page: { ...snapshot.page, entries: [{ ...result, image: true }] } });
        await heartbeat();
        await delay(0);
        expect(read).toHaveBeenCalledTimes(5);
        expect(first.at(-1)).toMatchObject({ entries: [{ image: true }], gap: false, preview: [] });
        expect(second.at(-1)).toEqual(first.at(-1));
        query.mockClear();
        await heartbeat();
        expect(query).toHaveBeenCalledOnce();
    } finally {
        live.close();
        vi.restoreAllMocks();
        await db.end();
    }
});

it("confirms media evicted from the live tail without polling ordinary bursts", async () => {
    const actor = { userId: uuid(), tenantId: uuid() }, sessionId = uuid();
    let leaseId = uuid(), nextSeq = 1;
    const sinks: ((frame: unknown) => void)[] = [];
    vi.spyOn(LiveConnections.prototype, "subscribe").mockImplementation((_url, _lease, receive) => {
        sinks.push(receive);
        return () => {};
    });
    const image = { position: 1, type: "toolResult", callId: "i", name: "read", text: "", failed: false } as const;
    const app = { ...image, position: 51, callId: "a", name: "preview" };
    const read = vi.spyOn(transcript, "transcriptPage").mockImplementation(async () => ({
        leaseId, nextSeq, lastAnswer: 0,
        page: { sessionId, revision: "1/" + nextSeq, pending: [], before: null,
            entries: nextSeq === 2 ? [{ ...image, image: true as const }] :
                nextSeq === 52 ? [{ ...app, application: { title: "App", port: 5173 } }] : [] },
    }));
    const db = new Pool();
    const query = vi.spyOn(db, "query").mockImplementation((async (sql: string) => ({
        rows: sql.includes("next_seq") ? [{ session_id: sessionId, next_seq: String(nextSeq) }] : [],
    })) as never);
    const live = new LiveSessions(db, { schedulerUrl: "ws://scheduler", secret: uuid() });
    const frames: { entries: TranscriptEntry[] }[] = [];
    const leave = live.subscribe(actor, sessionId, leaseId, raw => {
        if (raw.startsWith("event: session.snapshot")) frames.push(JSON.parse(raw.split("data: ")[1]));
    }, () => { throw Error("Feed failed"); });
    const heartbeat = async () => {
        query.mockClear();
        await live.reconcileMail([[sessionId, actor.userId]]);
        await delay(0);
    };
    const send = (seq: number, entries: Preview["entries"], snapshot = false) =>
        sinks[1]({ sessionId, seq, entries, snapshot, omitted: Math.max(0, seq - 50) } satisfies Preview);
    try {
        sinks[0]("ws://worker");
        send(0, [], true);
        await delay(0);
        send(1, [{ seq: 1, item: image, confirm: true }]);
        for (let seq = 2; seq <= 50; seq++)
            send(seq, [{ seq, item: { type: "input", source: "user", text: "ok", position: seq } }]);
        send(51, [{ seq: 51, item: app, confirm: true }]);
        await heartbeat();
        expect(read).toHaveBeenCalledOnce();
        nextSeq = 2;
        await heartbeat();
        expect(frames.at(-1)?.entries[0]).toMatchObject({ image: true });
        nextSeq = 52;
        await heartbeat();
        expect(frames.at(-1)?.entries[0]).toMatchObject({ application: { port: 5173 } });
        send(50, [{ seq: 50, item: image, confirm: true }]);
        for (let seq = 52; seq <= 102; seq++)
            send(seq, [{ seq, item: { type: "input", source: "user", text: "ok", position: seq } }]);
        await heartbeat();
        expect(query).toHaveBeenCalledOnce();
        // An oversized frame triggers a snapshot. Its gap ends later than the evicted image.
        send(103, [{ seq: 103, item: { ...image, position: 103 }, confirm: true }]);
        send(104, [{ seq: 104, item: { type: "input", source: "user", text: "x".repeat(4 * 1024 * 1024), position: 104 } }]);
        await delay(0);
        const snapshots = frames.length;
        nextSeq = 104;
        await heartbeat();
        expect(frames).toHaveLength(snapshots + 1);

        send(105, [{ seq: 105, item: { ...app, position: 105 }, confirm: true }]);
        leaseId = uuid();
        live.changed(sessionId);
        await delay(0);
        await heartbeat();
        expect(query).toHaveBeenCalledOnce();
        leave();
        await heartbeat();
        expect(query).not.toHaveBeenCalled();
    } finally {
        live.close();
        vi.restoreAllMocks();
        await db.end();
    }
});

it("discards an in-flight snapshot when a joining viewer has observed a new lease", async () => {
    const actor = { userId: uuid(), tenantId: uuid() }, sessionId = uuid(), leaseId = uuid();
    const db = new Pool();
    const live = new LiveSessions(db);
    const page = { sessionId, revision: "1/1", pending: [], before: null, entries: [] };
    const current = { page, leaseId, nextSeq: 1, lastAnswer: 0 };
    let finish!: () => void;
    const read = vi.spyOn(transcript, "transcriptPage").mockImplementationOnce(
        () => new Promise(resolve => { finish = () => resolve({ ...current, leaseId: null, page: { ...page, revision: "1/0" } }); }),
    ).mockResolvedValue(current);
    const received = vi.fn();
    const failed = vi.fn();
    try {
        const leave = live.subscribe(actor, sessionId, null, vi.fn(), failed);
        live.subscribe(actor, sessionId, leaseId, received, failed);
        leave();
        finish();
        await delay(0);
        expect(failed).not.toHaveBeenCalled();
        expect(read).toHaveBeenCalledTimes(2);
        expect(received).toHaveBeenCalledExactlyOnceWith(expect.stringContaining('"revision":"1/1"'));
    } finally {
        live.close();
        vi.restoreAllMocks();
        await db.end();
    }
});

describe.skipIf(!base)("live transcript", () => {
    let db: string, admin: Pool, pool: Pool, scheduler: Awaited<ReturnType<typeof startWakeScheduler>>;
    let api: ReturnType<typeof createAccountServer>, cookie: string, url: string, path: string;
    let secret: string, liveSecret: string, schedulerUrl: string, topic: string;
    const call = (route: string, body?: object, auth = cookie) =>
        fetch(url + route, {
            method: body ? "POST" : "GET",
            headers: { origin, cookie: auth, "Content-Type": "application/json" },
            body: body && JSON.stringify(body),
        });
    beforeEach(async () => {
        const location = new URL(base!);
        db = "live_" + uuid().replaceAll("-", "");
        admin = new Pool({ connectionString: base });
        await admin.query("CREATE DATABASE " + db);
        location.pathname = "/" + db;
        const databaseUrl = location.href;
        pool = new Pool({ connectionString: databaseUrl });
        await migratePostgres(pool);
        secret = uuid();
        liveSecret = uuid();
        topic = uuid();
        scheduler = await startWakeScheduler({ databaseUrl, secret, kafkaTopic: topic, liveSecret });
        schedulerUrl = "ws://127.0.0.1:" + scheduler.port + "/worker";
        const settings = { pool, secret: uuid(), origin, defaults: { agent: { model } } };
        const user = { username: "alice", password: uuid() };
        await provisionUser(settings, user);
        api = createAccountServer({ ...settings, live: { schedulerUrl, secret: liveSecret } });
        api.server.listen(0, "127.0.0.1");
        await once(api.server, "listening");
        url = "http://127.0.0.1:" + (api.server.address() as AddressInfo).port + "/v1/";
        cookie = (await call("auth/login", user, "")).headers.get("set-cookie")!.split(";")[0];
        path = "tenants/" + (await (await call("me")).json()).spaces[0].tenantId + "/sessions";
    });
    afterEach(async () => {
        await api.close();
        await scheduler.close();
        await pool.end();
        await admin.query("DROP DATABASE " + db);
        await admin.end();
    });

    it("coalesces family hints, isolates other roots and keeps ordinary state streams unchanged", async () => {
        const a = (await (await call(path, post("one"))).json()).sessionId;
        const b = (await (await call(path, post("two"))).json()).sessionId;
        const first = capture(await call(path + "/" + a + "/events?live=1"));
        const ordinary = capture(await call(path + "/" + a + "/events"));
        const other = capture(await call(path + "/" + b + "/events?live=1"));
        const hints = (viewer: ReturnType<typeof capture>) =>
            viewer.events.filter((e) => e.event === "family.changed");
        try {
            await expect.poll(() => first.snapshots().length).toBeGreaterThan(0);
            await pool.query("SELECT pma_platform.notify_member($1) FROM generate_series(1, 5)", [a]);
            await expect.poll(() => hints(first)).toEqual([{ event: "family.changed", data: {} }]);
            expect(hints(ordinary)).toEqual([]);
            expect(hints(other)).toEqual([]);
        } finally {
            await Promise.all([first.close(), ordinary.close(), other.close()]);
        }
    });

    it("streams only acknowledged drafts, restores a late viewer and replaces the tail after projection", async () => {
        const { sessionId, messageId } = await (await call(path, post("check"))).json();
        const s = path + "/" + sessionId,
            watch = s + "/events?live=1";
        const a = capture(await call(watch));
        await expect.poll(() => a.snapshots().at(-1)?.pending[0]?.messageId).toBe(messageId);
        const log: ProjectionRecord[] = [];
        let release!: () => void,
            held = false;
        const gate = new Promise<void>((r) => {
            release = r;
        });
        const kafka: KafkaWriter = {
            topic,
            async disconnect() {},
            async publish(record) {
                const draft = record.kind === "commit" && record.writes.some(w =>
                    w.type === "document.change" && w.content.kind === "delta" && w.content.ops.some(isDraftOp));
                if (draft && !held) {
                    held = true;
                    await gate;
                }
                const offset = BigInt(log.length);
                log.push({ record, offset });
                return { partition: 0, offset };
            },
        };
        const models = createModels(),
            faux = fauxProvider({
                provider: model.provider,
                api: "live-api",
                tokensPerSecond: 22,
                tokenSize: { min: 3, max: 3 },
            });
        models.setProvider(faux.provider);
        const full = "This is a long enough answer to stream in multiple pieces. The final word is DONE.";
        faux.setResponses([answer(full)]);
        const worker = startSessionWorker({
            pool,
            secret,
            schedulerUrl,
            live: { secret: liveSecret },
            kafka,
            maxSessions: 1,
            leaseMs: 30000,
            models,
            agent: { model },
        });
        try {
            await expect.poll(() => held).toBe(true);
            await delay(80);
            expect(a.events.some((e) => e.data.draft?.text || typeof e.data.draft === "string")).toBe(false);
            release();
            await expect.poll(() => a.events.some((e) => e.data.draft?.text)).toBe(true);
            const b = capture(await call(watch));
            await expect.poll(() => b.snapshots().length).toBeGreaterThan(0);
            expect(b.snapshots()[0].draft).toBeTruthy();
            expect(full.startsWith(b.snapshots()[0].draft)).toBe(true);
            await expect
                .poll(() => a.events.some((e) => e.data.entries?.some((r: TranscriptEntry) => r.type === "assistant")))
                .toBe(true);
            const final = a.events.find(
                (e) =>
                    e.event === "session.update" &&
                    e.data.entries?.some((r: TranscriptEntry) => r.type === "assistant"),
            )!;
            expect(final.data.draft).toEqual({ op: "clear" });
            expect(final.data.entries[0].parts[0].text).toBe(full);
            await b.close();
            const late = capture(await call(watch));
            await expect.poll(() => late.snapshots().length).toBeGreaterThan(0);
            expect(late.snapshots()[0]).toMatchObject({
                entries: [],
                pending: [],
                draft: null,
                preview: [
                    { type: "input", messageId },
                    { type: "assistant", parts: [{ text: full }] },
                ],
            });
            expect(JSON.stringify(a.events)).not.toMatch(/leaseId|turnId|mail.read|pi\.live|pi\.system|live-test/);
            expect((await (await call(s + "/messages")).json()).entries).toEqual([]);
            await new PartitionProjection(pool, topic, 0, 0n).apply(log);
            await expect.poll(() => late.snapshots().at(-1)?.entries.length).toBe(2);
            expect(late.snapshots().at(-1).preview).toEqual([]);
            expect(late.events.filter((e) => e.event === "mail.read")).toMatchObject([{ data: { messageId } }]);
            expect((await (await call(s + "/messages")).json()).entries).toEqual(late.snapshots().at(-1).entries);
            await late.close();
        } finally {
            release();
            await a.close();
            await worker.stop(1000);
        }
    }, 15000);

    it("keeps the aborted answer in the preview until the stop commit is projected", async () => {
        const { sessionId } = await (await call(path, post("slow"))).json();
        const route = path + "/" + sessionId;
        const viewer = capture(await call(route + "/events?live=1"));
        const log: ProjectionRecord[] = [];
        const kafka: KafkaWriter = {
            topic,
            async disconnect() {},
            async publish(record) {
                const offset = BigInt(log.length);
                log.push({ record, offset });
                return { partition: 0, offset };
            },
        };
        const models = createModels(),
            faux = fauxProvider({
                provider: model.provider,
                api: "live-api",
                tokensPerSecond: 20,
                tokenSize: { min: 2, max: 2 },
            });
        models.setProvider(faux.provider);
        const full = "unfinished text ".repeat(80);
        faux.setResponses([answer(full)]);
        const worker = startSessionWorker({
            pool,
            secret,
            schedulerUrl,
            live: { secret: liveSecret },
            kafka,
            maxSessions: 1,
            leaseMs: 30000,
            models,
            agent: { model },
        });
        try {
            await expect.poll(() => viewer.events.some((e) => e.data.draft?.text)).toBe(true);
            const projector = new PartitionProjection(pool, topic, 0, 0n);
            const through = log.length;
            await projector.apply(log.slice(0, through));
            const result = await pool.query("SELECT id FROM pma_platform.turns WHERE session_id=$1", [sessionId]);
            expect((await call(route + "/stop", { turnId: result.rows[0].id })).ok).toBe(true);
            const aborted = () => {
                for (const { event, data } of viewer.events) {
                    if (event !== "session.update" && event !== "session.snapshot") continue;
                    const snapshot = event === "session.snapshot";
                    const row = (snapshot ? data.preview : data.entries).find(
                        (r: TranscriptEntry) => r.type === "assistant" && r.outcome === "interrupted",
                    );
                    if (row) return { row, cleared: snapshot ? data.draft === null : data.draft?.op === "clear" };
                }
            };
            await expect.poll(aborted).toMatchObject({ cleared: true });
            const { row } = aborted()!;
            expect(row.parts[0].text.length).toBeGreaterThan(0);
            expect(row.parts[0].text.length).toBeLessThan(full.length);
            expect(full.startsWith(row.parts[0].text)).toBe(true);
            const late = capture(await call(route + "/events?live=1"));
            await expect.poll(() => late.snapshots().at(-1)?.preview).toEqual([row]);
            await projector.apply(log.slice(through));
            await expect.poll(() => late.snapshots().at(-1)?.entries.at(-1)).toEqual(row);
            expect(late.snapshots().at(-1).preview).toEqual([]);
            await late.close();
        } finally {
            await viewer.close();
            await worker.stop(1200);
        }
    }, 12000);

    it("revokes old streams even on a new lease with the same epoch", async () => {
        const { sessionId } = await (await call(path, post("lease"))).json();
        const leases = new SessionLeases(pool, 30000, undefined, topic);
        const first = (await leases.claimNext())!;
        const socket = new WebSocket(schedulerUrl, { headers: { Authorization: "Bearer " + secret } });
        await once(socket, "open");
        const announced = new Map<string, number>();
        const publisher = new WorkerPreviews({ secret: liveSecret }, (lease, port) => {
            announced.set(lease, port);
            if (socket.readyState === WebSocket.OPEN) socket.send("live:" + lease + ":" + port);
        });
        const abort = new AbortController();
        const start = (leaseId: string, text: string) => {
            const { api, provider, model, usage, timestamp } = answer(text);
            return publisher.attach(sessionId, leaseId, abort.signal, () => true, {
                generation: {
                    attempt: 1,
                    message: {
                        role: "assistant",
                        api,
                        provider,
                        model,
                        usage,
                        timestamp,
                        stopReason: "stop",
                        content: [{ type: "text", text }],
                    },
                },
            });
        };
        const old = start(first.leaseId, "first attempt");
        for (let i = 1; i <= 60; i++)
            old.advance({
                seq: i as Seq,
                changes: [
                    {
                        type: "entry",
                        value: {
                            id: (i + 10) as EntryId,
                            conversationId: ROOT_CONVERSATION_ID,
                            kind: "pi.assistant",
                            model: [answer("line " + i)],
                        },
                    },
                ],
            });
        const viewer = capture(await call(path + "/" + sessionId + "/events?live=1"));
        try {
            await expect.poll(() => viewer.snapshots().at(-1)?.draft).toBe("first attempt");
            const late = viewer.snapshots().at(-1);
            expect(late.gap).toBe(true);
            expect(late.preview).toHaveLength(50);
            expect(late.preview[0].position).toBe(21);
            await pool.query("INSERT INTO pi_durable.entries VALUES($1,71,1,NULL,61,$2)", [
                sessionId,
                JSON.stringify({
                    id: 71,
                    conversationId: 1,
                    kind: "pi.assistant",
                    model: [answer("PG already has the answer")],
                }),
            ]);
            await pool.query("UPDATE pi_durable.sessions SET next_seq=62,next_id=72 WHERE session_id=$1", [sessionId]);
            const joined = capture(await call(path + "/" + sessionId + "/events?live=1"));
            await expect
                .poll(() => joined.snapshots().at(-1))
                .toMatchObject({
                    draft: null,
                    preview: [],
                    gap: false,
                    entries: [{ position: 71, type: "assistant" }],
                });
            await joined.close();
            expect((await fetch("http://127.0.0.1:" + announced.get(first.leaseId) + "/live")).status).toBe(404);
            const forbidden = new WebSocket("ws://127.0.0.1:" + announced.get(first.leaseId) + "/live", {
                headers: { Authorization: "Bearer " + secret },
            });
            const failure = await new Promise<string>((resolve) => forbidden.once("error", (e) => resolve(e.message)));
            expect(failure).toContain("401");
            await pool.query(
                "UPDATE pma_platform.turns SET state='queued',lease_id=NULL,lease_until=NULL WHERE session_id=$1",
                [sessionId],
            );
            const next = (await leases.claimNext())!;
            expect(next.epoch).toBe(first.epoch);
            expect(next.leaseId).not.toBe(first.leaseId);
            const current = start(next.leaseId, "new attempt");
            await expect.poll(() => viewer.snapshots().at(-1)?.draft).toBe("new attempt");
            expect(viewer.snapshots().at(-1)).toMatchObject({ preview: [], gap: false });
            const inject = (source: typeof old, text: string) =>
                source.advance({
                    seq: 62 as Seq,
                    changes: [
                        {
                            type: "entry",
                            value: {
                                id: 72 as EntryId,
                                conversationId: ROOT_CONVERSATION_ID,
                                kind: "pi.assistant",
                                model: [answer(text)],
                            },
                        },
                    ],
                });
            inject(old, "STALE");
            inject(current, "FRESH");
            await expect.poll(() => JSON.stringify(viewer.events)).toContain("FRESH");
            expect(JSON.stringify(viewer.events)).not.toContain("STALE");
        } finally {
            abort.abort();
            publisher.close();
            socket.terminate();
            await viewer.close();
        }
    }, 10000);

    it("pages by raw position within inherited history and refreshes a cleared view", async () => {
        const { sessionId } = await (await call(path, post("question"))).json();
        const sid = path + "/" + sessionId;
        const [turn] = (await pool.query("SELECT id FROM pma_platform.turns WHERE session_id=$1", [sessionId])).rows;
        await call(sid + "/stop", { turnId: turn.id });
        const seed = Array.from({ length: 67 }, (_, i) => {
            const id = i + 5;
            if (id === 67 || id === 70) return {
                id, conversationId: 1, kind: "pi.tool-result",
                model: [{ role: "toolResult", toolName: "read", toolCallId: "img"+id, isError:false,
                    content:[{type:"image",mimeType:"image/gif",data:"R0lGODlhAQABAIAAAAAAAP///ywAAAAAAQABAAACAUwAOw=="}] }],
            };
            return {
                id,
                conversationId: 1,
                kind: id === 65 ? "pi.system" : "pi.assistant",
                model: [answer("visible-" + id)],
            };
        });
        await pool.query("INSERT INTO pi_durable.sessions(session_id,next_id,next_seq) VALUES($1,72,2)", [sessionId]);
        await pool.query(
            `INSERT INTO pi_durable.entries(session_id,id,conversation_id,commit_seq,record)
            SELECT $1,(v->>'id')::bigint,1,1,v::text FROM jsonb_array_elements($2) v`,
            [sessionId, JSON.stringify(seed)],
        );
        const child = uuid();
        await forkSession(pool, sessionId, 68 as EntryId, child, { model });
        const childPath = path + "/" + child;
        expect((await call(childPath + "/messages?before=-1")).status).toBe(400);
        expect((await call(childPath + "/messages", undefined, "")).status).toBe(401);
        const page = await (await call(childPath + "/messages")).json();
        expect(page.entries).toHaveLength(49);
        expect(page.before).toBe(19);
        expect(page.entries.at(-1).position).toBe(68);
        expect(page.entries.at(-2)).toMatchObject({position:67,image:true});
        expect(JSON.stringify(page)).not.toContain("R0lGODlh");
        expect((await call(sid+"/images/70")).status).toBe(200);
        expect((await call(childPath+"/images/70")).status).toBe(404);
        expect((await call(childPath+"/images/67")).status).toBe(200);
        const earlier = await (await call(childPath + "/messages?before=" + page.before)).json();
        expect(earlier.before).toBeNull();
        expect(earlier.entries.at(-1).position).toBe(18);
        const viewer = capture(await call(childPath + "/events?live=1"));
        await expect.poll(() => viewer.snapshots()[0]?.entries).toEqual(page.entries);
        await changeHistory(pool, child, {
            kind: "clear",
            version: (await historyVersion(pool, child))!,
            requestId: uuid(),
        });
        await expect.poll(() => viewer.snapshots().at(-1)?.entries).toEqual([]);
        expect((await call(childPath+"/images/67")).status).toBe(404);
        expect((await (await call(sid + "/messages")).json()).entries.at(-1).position).toBe(71);
        await viewer.close();
    }, 10000);
});
