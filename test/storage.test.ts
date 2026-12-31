import { randomUUID } from "node:crypto";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import { Pool } from "pg";
import type { Message } from "@confluentinc/kafka-javascript";
import { BACKGROUND_CONTEXT as context } from "@earendil-works/chord/context";
import {
    ROOT_CONVERSATION_ID, UserEntry, type ConversationId, type Cursor, type DocumentId, type EntryId,
    type Seq, type StorageWrite, type SubmissionId, type TaskId,
} from "@earendil-works/pi-durable";
import { openNodeSqliteStorage } from "@earendil-works/pi-durable/storage/sqlite/node";
import { commitWrites, registerStorageConformance } from "@earendil-works/pi-durable/testing";
import { KafkaSessionStorage } from "../src/kafka-storage.ts";
import { takeProjectionBatch } from "../src/kafka-projector.ts";
import { SessionRecordTooLarge, type KafkaWriter } from "../src/kafka-writer.ts";
import { decodeSessionRecord, encodeSessionRecord, maxSessionRecordBytes, type SessionRecord } from "../src/session-log.ts";
import { commandHash } from "../src/tool-executor.ts";
import { migratePostgres, PostgresStorage, SessionLeaseLost, type SessionLease } from "../src/index.ts";
import { SessionQueries } from "../src/postgres.ts";
import { PartitionProjection, type ProjectionRecord } from "../src/postgres-projector.ts";
import { EntryHistoryCache } from "../src/entry-history-cache.ts";
import { openHarness } from "./fixtures/harness.ts";

registerStorageConformance({ describe, it, expect }, "native SQLite", async (use) => {
    const storage = await openNodeSqliteStorage(":memory:");
    try {
        await use(storage);
    } finally {
        await storage.close(context);
    }
});

function tool(id: number, marker: string, phase = "execute") {
    return { type: "task", value: {
        id: id as TaskId<null>, conversationId: ROOT_CONVERSATION_ID, kind: "pi.tool", version: 5,
        input: { kind: "model", callId: String(id) }, background: false, abortRequested: false,
        state: { status: "running", checkpoint: { phase, arguments: { marker }, replay: "safe" } },
    } } as const satisfies StorageWrite;
}

function toolGroup(sessionId: string, count: number) {
    const parts = Array.from({ length: count }, (_, i) => ({
        seq: (2 + i) as Seq, nextId: count + 2, writes: [tool(i + 2, "updated")],
    }));
    return { kind: "tool_group", sessionId, epoch: "1", parts } as const satisfies SessionRecord;
}

it("accepts tool groups of two to eight independent execute updates and rejects malformed parts", () => {
    const sessionId = randomUUID();
    const decode = (parts: unknown) => decodeSessionRecord(sessionId,
        Buffer.from(JSON.stringify({ version: 1, kind: "tool_group", sessionId, epoch: "1", parts })));
    for (const n of [2, 8]) {
        const group = toolGroup(sessionId, n);
        expect(decode(group.parts)).toEqual({ version: 1, ...group });
    }
    const [a, b] = toolGroup(sessionId, 2).parts;
    for (const parts of [
        [], [a], toolGroup(sessionId, 9).parts, [b, a], [a, { ...b, seq: b.seq + 1 }],
        [a, { ...b, nextId: 3 }], [{ ...a, nextId: 5 }, b], [a, { ...b, writes: a.writes }],
        [a, { ...b, writes: [] }], [a, { ...b, writes: [...a.writes, ...b.writes] }],
        [a, { ...b, sessionId: randomUUID() }], [a, { ...b, epoch: "2" }], [a, { ...b, kind: "fence" }],
        [a, { ...b, writes: [tool(3, "early", "call")] }],
        [a, { ...b, writes: [{ type: "task", value: { ...b.writes[0].value, kind: "pi.generation" } }] }],
    ]) expect(() => decode(parts)).toThrow();
});

it.each([126, 127])("keeps a tool group whole after %i logical records in a projection batch", count => {
    const sessionId = randomUUID();
    const records: SessionRecord[] = Array.from({ length: count }, () => ({ kind: "fence", sessionId, epoch: "1" }));
    records.push(toolGroup(sessionId, 2));
    const queue = records.map((record, offset) => ({
        key: Buffer.from(sessionId), value: encodeSessionRecord(record), offset,
    }) as Message);
    const total = queue.reduce((bytes, message) => bytes + message.value!.length, 0);
    const first = takeProjectionBatch(queue);
    expect(first.batch).toHaveLength(127);
    const second = takeProjectionBatch(queue);
    expect(second.batch).toHaveLength(count - 126);
    expect(first.bytes + second.bytes).toBe(total);
    expect([...first.batch, ...second.batch].at(-1)).toMatchObject({ offset: BigInt(count), record: records[count] });
    expect(queue).toHaveLength(0);
});

const connectionString = process.env.PMA_TEST_DATABASE_URL;
describe.skipIf(!connectionString)("PostgreSQL", () => {
    let pool: Pool;

    beforeAll(async () => {
        pool = new Pool({ connectionString });
        await migratePostgres(pool);
    });
    afterAll(() => pool?.end());

    async function withKafkaStorage(
        use: (storage: KafkaSessionStorage, lease: SessionLease, writer: KafkaWriter) => Promise<void>,
        publish: KafkaWriter["publish"] = async () => ({ offset: 0n, partition: 0 }),
        expectedFailure?: Error,
    ) {
        const sessionId = randomUUID(), leaseId = randomUUID(), topic = randomUUID();
        await pool.query(`
            WITH f AS (INSERT INTO pma_platform.session_fencing (session_id,storage_binding) VALUES ($1,$3)),
                 s AS (INSERT INTO pi_durable.sessions (session_id) VALUES ($1))
            INSERT INTO pma_platform.turns (id,session_id,state,lease_id,lease_until)
            VALUES (gen_random_uuid(),$1,'running',$2,clock_timestamp()+interval '5 minutes')
        `, [sessionId, leaseId,"kafka:"+topic]);
        const lease = { sessionId, leaseId, epoch: "1" };
        const writer = { topic, publish, async disconnect() {} };
        const storage = await KafkaSessionStorage.open(pool, writer, lease, new AbortController().signal);
        try {
            await use(storage, lease, writer);
        } finally {
            await pool.query("DELETE FROM pma_platform.turns WHERE session_id=$1", [sessionId]);
            if (expectedFailure) await expect(storage.close(context)).rejects.toBe(expectedFailure);
            else await storage.close(context);
        }
    }

    registerStorageConformance({ describe, it, expect }, "Kafka storage contract", withKafkaStorage);

    const seedTools = (storage: KafkaSessionStorage) => commitWrites(storage, [
        { type: "conversation", value: { id: ROOT_CONVERSATION_ID } }, tool(2, "prior"), tool(3, "prior"),
    ], context);
    const updates = [[tool(2, "left")], [tool(3, "right")]];
    const readTools = (storage: KafkaSessionStorage) =>
        Promise.all([2, 3].map(id => storage.task(id as TaskId, context)));

    function capture(records: ProjectionRecord[], onSend?: (record: SessionRecord) => Promise<void>): KafkaWriter["publish"] {
        return async record => {
            const offset = BigInt(records.length);
            records.push({ offset, record: decodeSessionRecord(record.sessionId, encodeSessionRecord(record)) });
            await onSend?.(record);
            return { offset, partition: 0 };
        };
    }

    it("applies every tool group member after one ACK and before the first Pi receipt", async () => {
        const records: ProjectionRecord[] = [];
        let confirm!: () => void;
        const ack = new Promise<void>(resolve => { confirm = resolve; });
        await withKafkaStorage(async (storage, lease, writer) => {
            await seedTools(storage);
            const receipts: number[][] = [];
            const allocated = await storage.mintId<EntryId>();
            let firstRead: ReturnType<typeof readTools> | undefined;
            const pending = storage.commit(updates, (index, seq) => {
                receipts.push([index, seq]);
                firstRead ??= readTools(storage);
            }, context);
            try {
                await expect.poll(() => records.length).toBe(2);
                expect(records[1].record.kind).toBe("tool_group");
                expect(await readTools(storage)).toEqual([tool(2, "prior").value, tool(3, "prior").value]);
                expect(receipts).toEqual([]);
            } finally { confirm(); }
            expect(await pending).toEqual({ kind: "stored", stored: 2 });
            expect(receipts).toEqual([[0, 2], [1, 3]]);
            expect(storage.pendingAllocation).toBe(true);
            expect(storage.laggingPosition({ lease, nextSeq: "2", deadline: Infinity })).toMatchObject({ partition: 0, offset: 1n });
            const expected = updates.map(([write]) => write.value);
            expect(await firstRead).toEqual(expected);

            const projection = new PartitionProjection(pool, writer.topic, 0, 0n);
            await projection.apply(records);
            expect(projection.nextOffset).toBe(2n);
            await expect(new PartitionProjection(pool, writer.topic, 0, 0n).apply(records)).rejects.toThrow("position changed");
            const reopened = await KafkaSessionStorage.open(pool, writer, lease, new AbortController().signal);
            try {
                expect(await readTools(reopened)).toEqual(expected);
                expect(await reopened.mintId()).toBe(allocated + 1);
                expect(await commitWrites(reopened, [tool(2, "next")], context)).toBe(4);
            } finally { await reopened.close(context); }
        }, capture(records, async record => { if (record.kind === "tool_group") await ack; }));
    });

    it("never retries a tool group after an uncertain ACK or exposes it through the old writer", async () => {
        const records: ProjectionRecord[] = [];
        const lost = new Error("lost ACK");
        await withKafkaStorage(async (storage, lease, writer) => {
            await seedTools(storage);
            const receipt = vi.fn();
            await expect(storage.commit(updates, receipt, context)).rejects.toBe(lost);
            await expect(storage.commit(updates, receipt, context)).rejects.toBe(lost);
            expect(receipt).not.toHaveBeenCalled();
            expect(await readTools(storage)).toEqual([tool(2, "prior").value, tool(3, "prior").value]);
            expect(records.map(row => row.record.kind)).toEqual(["commit", "tool_group"]);
            await new PartitionProjection(pool, writer.topic, 0, 0n).apply(records);
            const recovered = await KafkaSessionStorage.open(pool, writer, lease, new AbortController().signal);
            try { expect(await readTools(recovered)).toEqual(updates.map(([write]) => write.value)); }
            finally { await recovered.close(context); }
        }, capture(records, async record => { if (record.kind === "tool_group") throw lost; }), lost);
    });

    it("uses single commits for repeated IDs, other phases and Tasks missing from the tool group view", async () => {
        const records: ProjectionRecord[] = [];
        await withKafkaStorage(async storage => {
            await seedTools(storage);
            await storage.commit([[tool(2, "a")], [tool(2, "b")]], vi.fn(), context);
            expect(await storage.task(2 as TaskId, context)).toEqual(tool(2, "b").value);
            await storage.commit([[tool(2, "c")], [tool(3, "d", "call")]], vi.fn(), context);
            await storage.commit([[tool(2, "e")], [tool(4, "f")]], vi.fn(), context);
            expect(records.map(row => row.record.kind)).toEqual(Array(7).fill("commit"));
        }, capture(records));
    });

    it("splits an oversized tool group only before sending and receipts the prefix before a single oversize refusal", async () => {
        const sent: string[] = [];
        await withKafkaStorage(async storage => {
            await seedTools(storage);
            const receipt = vi.fn();
            const large = "x".repeat(maxSessionRecordBytes / 2);
            expect(await storage.commit([[tool(2, large)], [tool(3, large)]], receipt, context))
                .toEqual({ kind: "stored", stored: 2 });
            const result = await storage.commit([[tool(2, "next")], [tool(3, large + large)]], receipt, context);
            expect(result).toMatchObject({ kind: "refused", stored: 1, refused: expect.any(SessionRecordTooLarge) });
            expect(sent).toEqual(["commit", "commit", "commit", "commit"]);
            expect(receipt.mock.calls).toEqual([[0, 2], [1, 3], [0, 4]]);
            expect(await storage.task(2 as TaskId, context)).toEqual(tool(2, "next").value);
            expect(await commitWrites(storage, [tool(3, "after")], context)).toBe(5);
        }, async record => {
            if (encodeSessionRecord(record).byteLength > maxSessionRecordBytes - 1024) throw new SessionRecordTooLarge();
            const offset = BigInt(sent.length);
            sent.push(record.kind);
            return { offset, partition: 0 };
        });
    });

    it("rolls back a tool group on a bad sequence or second command before accepting both commands together", async () => {
        const records: ProjectionRecord[] = [];
        await withKafkaStorage(async (storage, lease, writer) => {
            await seedTools(storage);
            const pg = new PartitionProjection(pool, writer.topic, 0, 0n);
            await pg.apply(records);
            const command = { name: "schedule", arguments: { action: "list" } };
            const operation = (id: number, digest: string): StorageWrite => ({
                type: "task", value: { ...tool(id, "command").value, memos: { "pma.operation": {
                    id: randomUUID(), kind: "platform", tool: command.name, arguments: command.arguments, commandHash: digest,
                } } },
            });
            const group = toolGroup(lease.sessionId, 2);
            const [first, second] = group.parts;
            const pending = async () => (await pool.query(
                "SELECT task_id FROM pma_platform.tool_operations WHERE session_id=$1 AND state='pending' ORDER BY task_id",
                [lease.sessionId])).rows;
            const bad = { ...group, parts: [first, { ...second, seq: 4 as Seq }] };
            await expect(pg.apply([{ offset: 1n, record: bad }])).rejects.toThrow(/out of order/);
            const valid = [2, 3].map(id => [operation(id, commandHash(command))]);
            await storage.commit(valid, vi.fn(), context);
            const corrupt = { ...group, parts: [{ ...first, writes: valid[0] }, { ...second, writes: [operation(3, "bad")] }] };
            await expect(pg.apply([{ offset: 1n, record: corrupt }])).rejects.toThrow("identity mismatch");
            expect(pg.nextOffset).toBe(1n);
            expect(await pending()).toEqual([]);
            expect(records[1].record.kind).toBe("tool_group");
            try {
                await pg.apply([records[1]]);
                expect(pg.nextOffset).toBe(2n);
                expect(await pending()).toEqual([{ task_id: "2" }, { task_id: "3" }]);
            } finally {
                await pool.query("DELETE FROM pma_platform.tool_operations WHERE session_id=$1", [lease.sessionId]);
            }
        }, capture(records));
    });

    const note = (id: number): StorageWrite[] => [{
        type: "entry", value: { id: id as EntryId, conversationId: ROOT_CONVERSATION_ID, kind: "test.note", data: id },
    }];

    const root = ROOT_CONVERSATION_ID;
    const marker = (id: number, head: number): StorageWrite => ({
        type: "entry", value: { id: id as EntryId, conversationId: root, kind: "test.marker", head: head as EntryId },
    });

    async function withHistory(
        run: (store: KafkaSessionStorage, flush: () => Promise<void>, lease: SessionLease) => Promise<void>,
        work: StorageWrite[] = [],
    ) {
        const pending: ProjectionRecord[] = [];
        let offset = 0n;
        await withKafkaStorage(async (first, lease, writer) => {
            const projection = new PartitionProjection(pool, writer.topic, 0, 0n);
            const flush = () => projection.apply(pending.splice(0));
            await commitWrites(first, [
                { type: "conversation", value: { id: root } },
                { type: "entry", value: { id: 2 as EntryId, conversationId: root, kind: "test.old", data: "x".repeat(200_000) } },
                ...note(4), marker(5, 4), ...note(7), ...work,
            ], context);
            await first.close(context);
            await flush();
            const query = vi.spyOn(SessionQueries.prototype, "all");
            let store: KafkaSessionStorage | undefined;
            try {
                store = await KafkaSessionStorage.open(pool, writer, lease, new AbortController().signal);
                expect(query.mock.calls.some(([sql]) => sql.includes("pi_durable.entries"))).toBe(false);
                await run(store, flush, lease);
            } finally {
                query.mockRestore();
                await store?.close(context);
            }
        }, async (record) => {
            pending.push({ record, offset });
            return { partition: 0, offset: offset++ };
        });
    }

    it("loads only requested history and charges each fetched Entry once to the idle budget", () =>
        withHistory(async (store) => {
            const marker = await store.findLatestHeadMarker(root, undefined, context);
            expect(marker).toMatchObject({ id: 5, head: 4 });
            const range = await store.scanEntries({ conversationId: root, minEntryId: marker!.head }, 256, undefined, context);
            expect(range.items.map(e => e.id)).toEqual([7, 5, 4]);
            expect(store.estimatedBytes).toBeLessThan(100_000);
            expect((await store.entry(2 as EntryId, context))?.commitSeq).toBe(1);
            const charged = store.estimatedBytes;
            expect(charged).toBeGreaterThan(600_000);
            await store.scanEntries({ conversationId: root }, 10, undefined, context);
            expect(store.estimatedBytes).toBe(charged);
        }));

    it("keeps branch cutoffs and page cursors stable as the Projector catches up", () =>
        withHistory(async (store, flush) => {
            const child = 9 as ConversationId, grandchild = 12 as ConversationId, earlier = 14 as ConversationId;
            await commitWrites(store, [
                ...note(8),
                { type: "conversation", value: { id: child, parent: { conversationId: root, at: 8 as EntryId } } },
                marker(10, 8),
                { type: "entry", value: { id: 11 as EntryId, conversationId: child, kind: "test.child" } },
                { type: "conversation", value: { id: grandchild, parent: { conversationId: child, at: 11 as EntryId } } },
                { type: "entry", value: { id: 13 as EntryId, conversationId: grandchild, kind: "test.leaf" } },
                { type: "conversation", value: { id: earlier, parent: { conversationId: root, at: 4 as EntryId } } },
            ], context);
            const check = async () => {
                expect((await store.findLatestHeadMarker(root, undefined, context))?.id).toBe(10);
                expect((await store.findLatestHeadMarker(root, 9 as EntryId, context))?.id).toBe(5);
                expect((await store.findLatestHeadMarker(grandchild, undefined, context))?.id).toBe(5);
                expect(await store.findLatestHeadMarker(earlier, undefined, context)).toBeUndefined();
                expect(await store.entry(earlier, 7 as EntryId, context)).toBeUndefined();
                expect((await store.scanEntries({ conversationId: earlier }, 4, undefined, context)).items.map(e => e.id))
                    .toEqual([4, 2]);
                expect(await store.entry(grandchild, 10 as EntryId, context)).toBeUndefined();
                expect((await store.entry(grandchild, 4 as EntryId, context))?.commitSeq).toBe(1);
                expect((await store.entry(grandchild, 8 as EntryId, context))?.commitSeq).toBe(2);
                for (const order of ["ascending", "descending"] as const) {
                    let cursor: Cursor | undefined;
                    const ids = [];
                    do {
                        const page = await store.scanEntries({ conversationId: grandchild, minEntryId: 4 as EntryId,
                            order: cursor ? undefined : order }, 2, cursor, context);
                        ids.push(...page.items.map(e => e.id));
                        cursor = page.next;
                    } while (cursor);
                    expect(ids).toEqual(order === "ascending" ? [4, 5, 7, 8, 11, 13] : [13, 11, 8, 7, 5, 4]);
                }
            };
            await check();
            await flush();
            await check();
        }));

    it("merges historical settlements and live IDs in either order, including across projection", async () => {
        const child = 8 as ConversationId;
        const task = (id: number, live = false): StorageWrite => ({ type: "task", value: {
            id: id as TaskId<null>, conversationId: root, kind: "test.job", version: 1,
            input: id === 9 ? "x".repeat(100_000) : {}, background: id === 10, abortRequested: false,
            ...(live ? { state: { status: "pending", checkpoint: {} } } as const
                : { state: { status: "terminal", outcome: { status: "completed", result: null } } } as const),
        } });
        const receipt = (id: number, live = false): StorageWrite => ({ type: "submission", value: {
            id: id as SubmissionId, type: "input", conversationId: id === 16 ? child : root,
            requestId: id === 16 ? "m13" : "m" + id,
            ...(live ? { status: "placed" as const, entry: 4 as EntryId }
                : { status: "unanswered" as const, reason: "stopped", detail: id === 13 ? "y".repeat(100_000) : null }),
        } });
        await withHistory(async (store, flush) => {
            const before = store.estimatedBytes;
            expect(before).toBeLessThan(100_000);
            expect((await store.task(9 as TaskId, context))?.state.status).toBe("terminal");
            const old = await store.submissionByRequest(root, "m13", context);
            expect(old?.id).toBe(13);
            expect(await store.submission(13 as SubmissionId, context)).toEqual(old);
            expect((await store.submissionByRequest(child, "m13", context))?.id).toBe(16);
            const loaded = store.estimatedBytes;
            expect(loaded - before).toBeGreaterThan(600_000);
            await store.task(9 as TaskId, context);
            await store.submission(13 as SubmissionId, context);
            expect(store.estimatedBytes).toBe(loaded);
            await commitWrites(store, [task(10), receipt(14), task(17), receipt(18)], context);
            const check = async () => {
                expect((await store.submissionByRequest(root, "m14", context))?.status).toBe("unanswered");
                expect((await store.task(10 as TaskId, context))?.state.status).toBe("terminal");
                expect((await store.scanTasks({ status: "pending" }, 5, undefined, context)).items.map(t => t.id)).toEqual([12]);
                expect((await store.scanTasks({ background: true }, 5, undefined, context)).items.map(t => t.id)).toEqual([10]);
                for (const order of ["ascending", "descending"] as const) {
                    let cursor: Cursor | undefined;
                    const jobs = [], inputs = [];
                    do {
                        const result = await store.scanTasks({ kind: "test.job", status: "terminal", abortRequested: false,
                            order: cursor ? undefined : order }, 2, cursor, context);
                        jobs.push(...result.items.map(t => t.id));
                        cursor = result.next;
                    } while (cursor);
                    do {
                        const result = await store.scanSubmissions({ conversationId: root, status: "unanswered",
                            order: cursor ? undefined : order }, 2, cursor, context);
                        inputs.push(...result.items.map(t => t.id));
                        cursor = result.next;
                    } while (cursor);
                    expect(jobs).toEqual(order === "ascending" ? [9, 10, 11, 17] : [17, 11, 10, 9]);
                    expect(inputs).toEqual(order === "ascending" ? [13, 14, 15, 18] : [18, 15, 14, 13]);
                }
            };
            await check();
            await flush();
            await check();
        }, [{ type: "conversation", value: { id: child } }, task(9), task(10, true), task(11), task(12, true),
            receipt(13), receipt(14, true), receipt(15), receipt(16)]);
    });

    it("keeps the original history split when the same storage takes another Turn", () =>
        withHistory(async (store, flush, lease) => {
            const lookup = () => store.submissionByRequest(root, "platform-mail:test", context);
            const query = vi.mocked(SessionQueries.prototype.all);
            const lookups = () => query.mock.calls.filter(([sql]) => sql.includes("request_id")).length;
            const end = store.beginReservedDelivery(lease, root, "platform-mail:test");
            expect(await lookup()).toBeUndefined();
            expect(lookups()).toBe(0);
            end();
            expect(await lookup()).toBeUndefined();
            expect(lookups()).toBe(1);
            store.beginReservedDelivery(lease, root, "platform-mail:test");
            await commitWrites(store, note(8), context);
            await flush();
            expect(await store.park(lease)).toBe(true);
            const { rows: [metadata] } = await pool.query(
                "SELECT next_seq FROM pi_durable.sessions WHERE session_id=$1", [lease.sessionId],
            );
            const next = {
                ...lease, leaseId: randomUUID(), agentPath: "main", projectedNextSeq: metadata.next_seq,
                turn: { id: randomUUID(), sessionId: lease.sessionId, state: "running" as const,
                    model: { provider: "pma-test", modelId: "faux-1" }, workspace: null },
            };
            expect(store.rebind(next, new AbortController().signal)).toBe(true);
            expect(await lookup()).toBeUndefined();
            expect(lookups()).toBe(2);
            expect(() => store.beginReservedDelivery(lease, root, "platform-mail:test")).toThrow();
            const id = await store.mintId<EntryId>();
            expect(id).toBe(9);
            await commitWrites(store, note(id), context);
            const scan = () => store.scanEntries({ conversationId: root, minEntryId: 7 as EntryId }, 5, undefined, context);
            expect((await scan()).items.map(e => e.id)).toEqual([9, 8, 7]);
            await flush();
            expect((await scan()).items.map(e => e.id)).toEqual([9, 8, 7]);
        }));

    it("rejects allocations in the old ID range before sending, including gaps and cross-type reuse", () =>
        withHistory(async (store, flush) => {
            const receipts: number[] = [];
            const outcome = await store.commit([note(8), note(2), note(9)], (_, seq) => receipts.push(seq), context);
            expect(outcome).toMatchObject({ kind: "refused", stored: 1 });
            expect(receipts).toEqual([2]);
            await expect(commitWrites(store, note(3), context)).rejects.toThrow();
            await expect(commitWrites(store, [{ type: "task", value: {
                id: 4 as TaskId<null>, conversationId: root, kind: "test.task", version: 1, input: {},
                background: false, abortRequested: false, state: { status: "pending", checkpoint: {} },
            } }], context)).rejects.toThrow();
            expect(await commitWrites(store, note(9), context)).toBe(3);
            await flush();
        }));

    it("receipts only acknowledged Kafka batches and retires the writer after an uncertain send", async () => {
        const receipts: number[][] = [];
        const failure = new Error("ACK lost");
        let sent = 0;
        await withKafkaStorage(async (storage) => {
            const receive = (index: number, seq: number) => receipts.push([index, seq]);
            await expect(storage.commit([note(2), note(3), note(4)], receive, context)).rejects.toBe(failure);
            await expect(storage.commit([note(5)], receive, context)).rejects.toBe(failure);
            expect(await storage.entry(2 as EntryId, context)).toBeDefined();
            expect(await storage.entry(3 as EntryId, context)).toBeUndefined();
        }, async () => {
            if (++sent === 2) throw failure;
            return { offset: 0n, partition: 0 };
        }, failure);
        expect(sent).toBe(2);
        expect(receipts).toEqual([[0, 1]]);
    });

    it("does not receipt a PG prefix on an unexpected statement failure", async () => {
        const sessionId = randomUUID();
        const storage = await PostgresStorage.open(pool, sessionId);
        try {
            // A physical conflict outside Durable's record ID checks forces an SQL error in batch two.
            await pool.query("INSERT INTO pi_durable.entries VALUES ($1,3,1,NULL,1,'{}')", [sessionId]);
            const receipts: number[] = [];
            await expect(storage.commit([note(2), note(3)], (_, seq) => receipts.push(seq), context))
                .rejects.toMatchObject({ code: "23505" });
            expect(receipts).toEqual([]);
            expect(await storage.entry(2 as EntryId, context)).toBeUndefined();
        } finally {
            await storage.close(context);
        }
    });

    registerStorageConformance({ describe, it, expect }, "native storage contract", async (use) => {
        const storage = await PostgresStorage.open(pool, randomUUID());
        try {
            await use(storage);
        } finally {
            await storage.close(context);
        }
    });

    it("assigns independent IDs and commit sequences to two Sessions", async () => {
        const left = await PostgresStorage.open(pool, randomUUID());
        const right = await PostgresStorage.open(pool, randomUUID());
        try {
            const results = await Promise.all([left, right].map(async (store, index) => {
                const id = await store.mintId<EntryId>();
                const seq = await commitWrites(store, [
                    { type: "conversation", value: { id: ROOT_CONVERSATION_ID } },
                    { type: "entry", value: { id, conversationId: ROOT_CONVERSATION_ID, kind: "test.note", data: index } },
                ], context);
                return { id, seq };
            }));
            expect(results[0]).toEqual(results[1]);
            expect((await left.entry(results[0].id, context))?.entry.data).toBe(0);
            expect((await right.entry(results[1].id, context))?.entry.data).toBe(1);
        } finally {
            await Promise.all([left.close(context), right.close(context)]);
        }
    });

    it("reuses committed bodies on reopen while preserving reset and Fork visibility", async () => {
        const sessionId = randomUUID();
        const cache = new EntryHistoryCache(512 * 1024);
        const first = await openHarness(await PostgresStorage.open(pool, sessionId, undefined, cache));
        const a = "Inherited " + "a".repeat(20_000);
        let childId: Parameters<typeof first.harness.conversation>[0];
        try {
            const entries = await first.root.commit(async (tx) => {
                const written = [];
                for (const content of [a, "Before branch", "Beyond branch"]) {
                    written.push(await tx.appendEntry(UserEntry, first.root.id, {
                        model: [{ role: "user", content, timestamp: 1 }],
                    }));
                }
                return written;
            }, context);
            const child = await first.root.fork(entries[1].id, { ownership: { kind: "ownerless" } }, context);
            childId = child.id;
            await child.commit((tx) => tx.appendEntry(UserEntry, child.id, {
                model: [{ role: "user", content: "Child only", timestamp: 2 }],
            }), context);
            await first.root.reset("New root", context);
        } finally {
            await first.harness.close(context);
        }
        cache.keep(sessionId);

        async function read(reuse?: EntryHistoryCache) {
            const { harness, root } = await openHarness(await PostgresStorage.open(pool, sessionId, undefined, reuse));
            try {
                const child = (await harness.conversation(childId, context))!;
                return [(await root.context(context)).messages, (await child.context(context)).messages];
            } finally {
                await harness.close(context);
            }
        }

        const cold = await read();
        cache.begin(sessionId);
        expect(await read(cache)).toEqual(cold);
        expect(cold.map((messages) => messages.map((message) => message.content))).toEqual([
            ["New root"], [a, "Before branch", "Child only"],
        ]);
        expect(cache.stats.savedBytes).toBeGreaterThan(Buffer.byteLength(a));
    });

    it("rejects a stale writer and rolls back a failed batch without consuming a sequence", async () => {
        const sessionId = randomUUID();
        const first = await PostgresStorage.open(pool, sessionId);
        const stale = await PostgresStorage.open(pool, sessionId);
        try {
            await commitWrites(first, [{ type: "conversation", value: { id: ROOT_CONVERSATION_ID } }], context);
            await expect(commitWrites(stale, [], context)).rejects.toThrow("advanced this Session");
            const id = await first.mintId<EntryId>();
            const entry = { type: "entry" as const, value: {
                id, conversationId: ROOT_CONVERSATION_ID, kind: "test.note",
            } };
            // A fork-copy failure is discovered after entry writes inside the transaction.
            const invalid = { type: "document.copy" as const, record: {
                id: await first.mintId<import("@earendil-works/pi-durable").DocumentId>(),
                scope: { kind: "conversation" as const, conversationId: ROOT_CONVERSATION_ID },
                kind: "test.doc", history: "rewindable" as const, fork: "asOf" as const,
            } };
            await expect(commitWrites(first, [entry, {
                ...invalid,
                source: {
                    id: await first.mintId<import("@earendil-works/pi-durable").DocumentId>(),
                    at: "current",
                },
            }], context)).rejects.toThrow("Document copy");
            expect(await first.entry(id, context)).toBeUndefined();
            expect(await commitWrites(first, [entry], context)).toBe(2);
        } finally {
            await Promise.all([first.close(context), stale.close(context)]);
        }
    });

    it("commits a single document delta with the same sequence and lease checks as a mixed batch", async () => {
        const sessionId = randomUUID();
        const first = await PostgresStorage.open(pool, sessionId);
        try {
            const id = await first.mintId<DocumentId>();
            await commitWrites(first, [{
                type: "document.create",
                record: { id, scope: { kind: "session" }, kind: "test.live" },
                content: { kind: "base", version: 1, value: { text: "" } },
            }], context);

            const stale = await PostgresStorage.open(pool, sessionId);
            const delta: StorageWrite = {
                type: "document.change", id,
                content: { kind: "delta", version: 1, ops: [["s", ["text"], "draft"]] },
            };
            try {
                await expect(commitWrites(first, [{
                    ...delta, content: { ...delta.content, version: 2 },
                }], context)).rejects.toThrow("version transition requires a base");
                expect(await commitWrites(first, [delta], context)).toBe(2);
                await expect(commitWrites(stale, [delta], context)).rejects.toThrow("advanced this Session");
            } finally {
                await stale.close(context);
            }

            const leaseId = randomUUID();
            await pool.query("UPDATE pma_platform.session_fencing SET epoch=1 WHERE session_id=$1", [sessionId]);
            await pool.query(`
                INSERT INTO pma_platform.turns (id,session_id,state,lease_id,lease_until)
                VALUES (gen_random_uuid(),$1,'running',$2,clock_timestamp()+interval '30 seconds')
            `, [sessionId, leaseId]);
            await expect(commitWrites(first, [delta], context)).rejects.toBeInstanceOf(SessionLeaseLost);

            const successor = await PostgresStorage.open(pool, sessionId, { sessionId, epoch: "1", leaseId });
            try {
                expect(await successor.document(id, "current", context)).toMatchObject({
                    value: { text: "draft" }, deltasSinceBase: 1,
                });
                expect(await commitWrites(successor, [delta], context)).toBe(3);
            } finally {
                await successor.close(context);
            }
        } finally {
            await first.close(context);
        }
    });
});
