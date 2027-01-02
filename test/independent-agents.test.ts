import { transcriptRecord } from "../src/transcript.ts";
import { historyBacklog, sweepHistory } from "../src/history-gc.ts";
import { forkInTransaction } from "../src/branch-history.ts";
import { editInTransaction } from "../src/history-edits.ts";
import { deliverReplies } from "../src/tool-replies.ts";
import { drivePlatform } from "./fixtures/platform.ts";
import { KafkaJS } from "@confluentinc/kafka-javascript";
import { startFencePublisher } from "../src/fence-publisher.ts";
import { runKafkaProjector } from "../src/kafka-projector.ts";
import { connectKafkaWriter, waitForProjection } from "../src/kafka-writer.ts";
import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { fauxAssistantMessage as msg, fauxToolCall as call } from "@earendil-works/pi-ai/providers/faux";
import {
    AgentDoc,
    hook,
    InboxDoc,
    ProviderDoc,
    ROOT_CONVERSATION_ID,
    ToolTask,
    type EntryId,
    type Harness,
    type HookRegistration,
    type Seq,
} from "@earendil-works/pi-durable";
import { Pool, type PoolClient } from "pg";
import { afterEach, beforeEach, describe, expect, it } from "vitest";
import {
    agentControl, executeNextCommand,
    createPlatformMailDelivery,
    forkSession,
    changeHistory,
    historyChangeStatus,
    historyVersion,
    collectHistory,
    historyGcPlan,
    listAgents,
    migratePostgres,
    PlatformMailbox,
    PlatformMailEntry,
    PlatformTurns,
    PostgresStorage,
    SessionLeases,
    type TurnClaim,
} from "../src/index.ts";
import { pendingKafkaFences } from "../src/session-leases.ts";
import { KafkaSessionStorage } from "../src/kafka-storage.ts";
import type { KafkaWriter } from "../src/kafka-writer.ts";
import { PartitionProjection, type ProjectionRecord } from "../src/postgres-projector.ts";
import { context as ctx, openHarness } from "./fixtures/harness.ts";

const sqlErrors=async(pool:Pool,id:string)=>(await pool.query<{error:string}>(`
    SELECT record::json#>>'{model,0,content,0,text}' AS error FROM pi_durable.entries WHERE session_id=$1
    AND record::json#>>'{model,0,isError}'='true'`,[id])).rows.map(r=>r.error);
const address = (sessionId: string) => ({ sessionId, conversationId: ROOT_CONVERSATION_ID });
const config = { model: { provider: "pma-test", modelId: "faux-1" }, instructions: "original instructions" };
const delegate = (name: string, mode = "branch") =>
    msg(
        call("subagent", {
            name,
            task: "assignment " + name,
            context: mode,
        }),
        { stopReason: "toolUse" },
    );
const send = (target: string, message: string, mode = "steer") => call("send_message", { target, message, mode });
const user = (content: string) => ({
    source: "user" as const,
    senderId: "u",
    requestKey: randomUUID(),
    content,
    mode: "followUp" as const,
});

describe.skipIf(!process.env.PMA_TEST_DATABASE_URL)("independently scheduled agents", () => {
    let admin: Pool, pool: Pool, db: string, mail: PlatformMailbox, turns: PlatformTurns;
    beforeEach(async () => {
        const url = new URL(process.env.PMA_TEST_DATABASE_URL!);
        admin = new Pool({ connectionString: url.href });
        db = "children_" + randomUUID().replaceAll("-", "");
        await admin.query("CREATE DATABASE " + db);
        url.pathname = "/" + db;
        pool = new Pool({ connectionString: url.href });
        await migratePostgres(pool);
        mail = new PlatformMailbox(pool);
        turns = new PlatformTurns(pool);
    });
    afterEach(async () => {
        await pool.end();
        await admin.query("DROP DATABASE " + db);
        await admin.end();
    });

    const letters = async (id: string) =>
        (
            await pool.query(
                `
        SELECT id,source,sender_id,request_key,mode,state,content::json AS body
        FROM pma_platform.user_or_agent_messages WHERE session_id=$1 ORDER BY position
    `,
                [id],
            )
        ).rows;

    function setup(kafka: boolean) {
        const topic = randomUUID();
        const log: ProjectionRecord[] = [];
        const writer: KafkaWriter = {
            topic,
            async disconnect() {},
            async publish(record) {
                const offset = BigInt(log.length);
                log.push({ record, offset });
                return { partition: 0, offset };
            },
        };
        const leases = new SessionLeases(pool, 30_000, undefined, kafka ? topic : undefined);
        const projector = new PartitionProjection(pool, topic, 0, 0n);
        let projected = 0;
        const flush = async () => {
            const end = log.length;
            await projector.apply(log.slice(projected,end));
            projected = end;
        };
        const create = async (id: string, input: string) => {
            await turns.configure(address(id), config);
            await mail.accept(address(id), user(input));
        };
        const open = async (id: string, hooks?: readonly HookRegistration[], previous?: TurnClaim, automatic = true) => {
            const lease = previous ?? (await leases.claimBatch(1, [], id))[0];
            assert.equal(lease.sessionId, id);
            const store = kafka
                ? await KafkaSessionStorage.open(pool, writer, lease, new AbortController().signal)
                : await PostgresStorage.open(pool, id, lease);
            let harness: Harness;
            const delivery = createPlatformMailDelivery(mail, id, () => harness, lease);
            const direct = agentControl(pool,lease);
            const opened = await openHarness(store, {
                hooks,
                subagents: direct,
                extensions: [delivery.extension],
            });
            harness = opened.harness;
            if (automatic) await drivePlatform(harness, ctx, { pool, sessionId: id, flush: kafka ? flush : undefined });
            harness.observeCommits({ advance: delivery.observe, end() {} });
            const start = async () => {
                await delivery.start(ctx, (await harness.inspect(ctx)).tasks.length > 0);
                harness.resume();
                await harness.waitForIdle(ctx);
            };
            return { ...opened, lease, store, start, delivery };
        };
        return { create, open, flush, log, leases, writer };
    }

    it.each([false, true])("retains a compacted fork and sibling isolation across cold starts (Kafka %s)", async (kafka) => {
        const { create, open, flush } = setup(kafka);
        const id = randomUUID();
        const seed = await openHarness(await PostgresStorage.open(pool, id));
        seed.faux.setResponses([msg("OUTDATED"), msg("retain this"), msg("SUMMARY")]);
        for (const content of ["very old ".repeat(100), "new facts".repeat(100)]) {
            await seed.root.submit({ type: "input", content }, ctx);
            await seed.root.waitForIdle(ctx);
        }
        await seed.harness.waitForTask(await seed.root.compact("summarize", ctx), ctx);
        await seed.harness.close(ctx);
        await create(id, "root request");
        const a = await open(id);
        await a.root.configure(config, ctx);
        let original: unknown;
        a.faux.setResponses([
            msg(call("echo", { text: "tool text" }), { stopReason: "toolUse" }),
            async ({ messages }) => {
                original = messages;
                await a.root.configure({ instructions: "LATE_CONFIGURATION" }, ctx);
                await a.root.commit(
                    (tx) =>
                        tx.appendEntry(a.root.id, {
                            kind: "late",
                            model: [{ role: "user", content: "LATE_PARENT", timestamp: 1 }],
                        }),
                    ctx,
                );
                return delegate("review");
            },
            msg("PARENT_DONE"),
        ]);
        await a.start();
        const provider = await a.harness.snapshot(ProviderDoc, a.root.id, ctx);
        await a.harness.close(ctx);
        if (kafka) expect(await listAgents(pool, id)).toHaveLength(1);
        await flush();
        const [b] = await listAgents(pool, id);
        const child = await open(b.sessionId);
        const first = await child.root.context(ctx);
        expect(first.messages).toEqual(original);
        expect(first.head?.kind).toBe("pi.compaction");
        expect(JSON.stringify(first.messages)).toContain("tool text");
        expect(JSON.stringify(first.messages)).not.toContain("OUTDATED");
        expect((await child.harness.snapshot(AgentDoc, child.root.id, ctx))?.instructions).toContain("original instructions");
        const inherited = (await child.root.entries({}, 100, undefined, ctx)).items;
        expect(inherited[0].id).toBe(b.forkEntryId);
        expect(JSON.stringify(inherited)).toContain("OUTDATED");
        expect(JSON.stringify(inherited)).not.toContain("LATE_PARENT");
        expect(await child.store.entry(child.root.id, inherited[0].id, ctx)).toBeDefined();
        expect((await child.store.scanTasks({}, 10, undefined, ctx)).items).toHaveLength(0);
        child.faux.setResponses([delegate("nested"), msg("B_DONE")]);
        await child.start();
        expect(await child.harness.snapshot(ProviderDoc, child.root.id, ctx)).not.toEqual(provider);
        const own = await child.root.context(ctx);
        await child.harness.close(ctx);
        await flush();
        const nested = (await listAgents(pool, id)).find((agent) => agent.name === "nested")!;
        expect(nested.parentSessionId).toBe(b.sessionId);
        expect(nested.forkEntryId!).toBeGreaterThan(b.forkEntryId!);
        const third = await open(nested.sessionId);
        const history = await third.root.context(ctx);
        expect(JSON.stringify(history.messages)).toContain("SUMMARY");
        expect(JSON.stringify(history.messages)).toContain("assignment review");
        expect(JSON.stringify(history.messages)).not.toContain("B_DONE");
        expect(history.head?.id).toBe(first.head?.id);
        const ascending: number[] = [];
        for (let cursor; ; ) {
            const page = await third.root.entries({ order: "ascending" }, 2, cursor, ctx);
            ascending.push(...page.items.map((e) => Number(e.id)));
            if (!page.next) break;
            cursor = page.next;
        }
        expect(ascending).toEqual((await third.root.entries({}, 100, undefined, ctx)).items.map((e) => e.id).reverse());
        expect(ascending.at(-1)).toBe(nested.forkEntryId);
        third.faux.setResponses([msg("done")]);
        await third.start();
        await third.harness.close(ctx);
        await flush();
        await mail.accept(address(b.sessionId), user("resume"));
        const resumed = await open(b.sessionId);
        expect((await resumed.root.context(ctx)).messages).toEqual(own.messages);
        expect(
            (await pool.query("SELECT min(id) AS first FROM pi_durable.entries WHERE session_id=$1", [b.sessionId])).rows[0]
                .first,
        ).toSatisfy((v: string) => Number(v) > b.forkEntryId!);
        await resumed.harness.close(ctx);
    });

    it.each([false, true])("checks settlement once across four tool rounds (Kafka %s)", async kafka => {
        const { create, open, flush } = setup(kafka);
        const id = randomUUID();
        await create(id, "multiple rounds");
        await pool.query(`
            CREATE SEQUENCE checks;
            ALTER FUNCTION pma_platform.settle_session_turn(uuid,boolean) RENAME TO actual_check;
            CREATE FUNCTION pma_platform.settle_session_turn(uuid,boolean) RETURNS boolean LANGUAGE plpgsql AS $$
                BEGIN PERFORM nextval('checks'); RETURN pma_platform.actual_check($1,$2); END $$;
        `);
        const a = await open(id);
        const counts: boolean[] = [];
        a.faux.setResponses([
            ...Array.from({ length: 4 }, () => msg(call("echo", { text: "test" }), { stopReason: "toolUse" })),
            async () => {
                counts.push((await pool.query("SELECT is_called FROM checks")).rows[0].is_called);
                return msg("end");
            },
        ]);
        await a.start();
        await a.harness.close(ctx);
        await flush();
        expect(counts).toEqual([false]);
        expect((await pool.query("SELECT last_value FROM checks")).rows[0].last_value).toBe("1");
        expect(await turns.active(id)).toBeUndefined();
    });

    it.each([true, false])("forks a visible ancestor answer into an independent family (Kafka %s)", async kafka => {
        const { create, open, flush } = setup(kafka);
        const id = randomUUID();
        await create(id, "input");
        const a = await open(id);
        a.faux.setResponses([msg("visible answer")]);
        await a.start();
        await a.harness.close(ctx);
        await flush();
        const answer = Number((await pool.query("SELECT max(id) id FROM pi_durable.entries WHERE session_id=$1", [id])).rows[0].id);
        await mail.accept(address(id), user("later"));
        const parent = await open(id);
        parent.faux.setResponses([delegate("reader"), msg("hidden answer")]);
        await parent.start();
        await parent.harness.close(ctx);
        await flush();
        const [b] = await listAgents(pool, id);
        const child = await open(b.sessionId);
        const through = (await child.root.entries({}, 50, undefined, ctx)).items.find(e => e.id === answer)!.id;
        const target = randomUUID();
        await expect(forkSession(pool, b.sessionId, through, target, config)).rejects.toThrow("idle");
        child.faux.setResponses([msg("second answer")]);
        await child.start();
        await child.harness.close(ctx);
        await flush();
        for (let i = 0; i < 2; ++i) expect(await forkSession(pool, b.sessionId, through, target, config)).toBe(target);
        expect(await listAgents(pool, target)).toEqual([]);
        expect(await turns.active(target)).toBeUndefined();
        expect((await pool.query("SELECT source_session_id FROM pma_platform.history_links WHERE session_id=$1 AND source_session_id<>session_id", [target])).rows)
            .toEqual([{ source_session_id: id }]);
        await expect(pool.query("DELETE FROM pi_durable.entries WHERE session_id=$1 AND id<$2", [id, through]))
            .rejects.toMatchObject({ code: "23503" });
        await expect(pool.query("DELETE FROM pma_platform.history_links WHERE session_id=$1", [target]))
            .rejects.toMatchObject({ code: "23503" });
        await expect(forkSession(pool, id, through, b.sessionId, config)).rejects.toThrow("already exists");
        await mail.accept(address(target), user("resume"));
        const fork = await open(target);
        const visible = JSON.stringify((await fork.root.context(ctx)).messages.filter(m=>m.role!=="system"));
        expect(visible).toContain("visible answer");
        expect(visible).not.toMatch(/hidden answer|later|second answer/);
        expect((await fork.harness.snapshot(AgentDoc, fork.root.id, ctx))?.instructions)
            .toBe(config.instructions);
        expect((await fork.store.scanTasks({}, 10, undefined, ctx)).items).toHaveLength(0);
        fork.faux.setResponses([msg("done")]);
        await fork.start();
        await fork.harness.close(ctx);
        await flush();
        expect(await turns.active(target)).toBeUndefined();
    });

    it("delivers in both directions under concurrent claims and reports a retired address", async () => {
        const { create, open } = setup(false);
        const id = randomUUID();
        await create(id, "start");
        const first = await open(id);
        first.faux.setResponses([delegate("helper"), msg("ok")]);
        await first.start();
        await first.harness.close(ctx);
        const [child] = await listAgents(pool, id);
        await mail.accept(address(id), user("write to helper"));
        const a = await open(id),
            b = await open(child.sessionId);
        let entered = 0;
        let release!: () => void;
        const gate = new Promise<void>((done) => {
            release = done;
        });
        const rendezvous = async (recipient: string, text: string) => {
            if (++entered === 2) release();
            await gate;
            return msg(send(recipient, text), { stopReason: "toolUse" });
        };
        a.faux.setResponses([() => rendezvous(child.sessionId, "outbound"), msg("A done")]);
        b.faux.setResponses([() => rendezvous("main", "return"), msg("B done")]);
        try {
            await Promise.all([a.start(), b.start()]);
        } finally {
            release();
            await Promise.all([a.harness.close(ctx), b.harness.close(ctx)]);
        }
        expect((await letters(id)).filter((m) => m.source === "agent").map((m) => m.body[1].text)).toEqual(["return"]);
        expect((await letters(child.sessionId)).map((m) => (typeof m.body === "string" ? m.body : m.body[1].text))).toEqual([
            "assignment helper",
            "outbound",
        ]);

        await pool.query("DELETE FROM pma_platform.sessions WHERE session_id=$1", [child.sessionId]);
        expect(await listAgents(pool, id)).toEqual([]);
        await mail.accept(address(id), user("write again"));
        const again = await open(id);
        again.faux.setResponses([msg(send(child.sessionId, "undeliverable"), { stopReason: "toolUse" }), msg("ok")]);
        await again.start();
        expect((await again.root.entries({},30,undefined,ctx)).items.some(e=>e.model?.some(m=>m.role==="toolResult"&&m.isError))).toBe(true);
        await again.harness.close(ctx);
        expect((await letters(id)).filter((m) => m.source === "system")).toHaveLength(0);
        expect(await letters(child.sessionId)).toHaveLength(2);
    });

    it("keeps a queued agent steer through writer handoff without adding a second header", async () => {
        const { create, open, flush, log, leases, writer } = setup(true);
        const id = randomUUID();
        await create(id, "delegate");
        const parent = await open(id);
        parent.faux.setResponses([
            delegate("helper"), msg(send("helper", "amendment"), { stopReason: "toolUse" }), msg("ok"),
        ]);
        await parent.start();
        await parent.harness.close(ctx);
        await flush();
        const [child] = await listAgents(pool, id);
        const first = await open(child.sessionId);
        first.faux.setResponses([msg(call("echo", { text: "tool" }), { stopReason: "toolUse" }), msg("lost")]);
        await first.start();
        await first.harness.close(ctx);
        const queued = log.findIndex(({ record }) => record.kind === "commit" && record.sessionId === child.sessionId
            && record.writes.some(w => w.type === "submission" && w.value.status === "queued"));
        expect(queued).toBeGreaterThan(0);
        log.length = queued + 1;
        await flush();
        await leases.expire(first.lease);
        await pool.query("SELECT pma_platform.expire_turn_leases(128)");
        await writer.publish({ kind: "fence", sessionId: child.sessionId, epoch: "2" });
        await flush();
        const next = await open(child.sessionId);
        try {
            const inbox = await next.harness.snapshot(InboxDoc, next.root.id, ctx);
            const [inherited] = await letters(id);
            const [assignment, amendment] = await letters(child.sessionId);
            const data = { source: "agent", senderId: id, senderName: "main", messageId: amendment.id };
            const content = [{ type: "text", text: `Message from agent ${id} ("main")\n` }, { type: "text", text: "amendment" }];
            expect(inbox?.items).toMatchObject([{ entry: { kind: "pma.mail", data }, content, mode: "steer" }]);
            next.faux.setResponses([msg("continued")]);
            await next.start();
            await flush();
            const entries = (await next.root.entries({}, 50, undefined, ctx)).items.filter(PlatformMailEntry.is);
            expect(entries).toMatchObject([
                { data, model: [{ content }] },
                { data: { ...data, messageId: assignment.id } },
                { data: { source: "user", senderId: "u", messageId: inherited.id } },
            ]);
        } finally {
            await next.harness.close(ctx);
        }
    });

    it("recovers a branch on a new generation without fencing its parent", async () => {
        const { create, open, flush, leases, writer } = setup(true);
        const id = randomUUID();
        await create(id, "delegate");
        const parent = await open(id);
        parent.faux.setResponses([delegate("branch"), msg("done")]);
        await parent.start();
        await parent.harness.close(ctx);
        await flush();
        const [child] = await listAgents(pool, id);
        const b = await open(child.sessionId);
        b.faux.setResponses([msg("first child answer")]);
        await b.start();
        await b.harness.close(ctx);
        await flush();
        await mail.accept(address(child.sessionId), user("again"));
        const next = await open(child.sessionId);
        expect(JSON.stringify((await next.root.context(ctx)).messages)).toContain("first child answer");
        await next.harness.close(ctx);
        expect(await leases.expire(next.lease)).toBe(true);
        await pool.query("SELECT pma_platform.expire_turn_leases(128)");
        await writer.publish({ kind: "fence", sessionId: child.sessionId, epoch: "2" });
        await flush();
        const replacement = await open(child.sessionId);
        expect(replacement.lease.turn.id).toBe(next.lease.turn.id);
        expect(replacement.lease.epoch).toBe("2");
        expect(JSON.stringify((await replacement.root.context(ctx)).messages)).toContain("delegate");
        replacement.faux.setResponses([msg("resumed")]);
        await replacement.start();
        await replacement.harness.close(ctx);
        await flush();
        expect((await pool.query("SELECT epoch FROM pma_platform.session_fencing WHERE session_id=$1", [id])).rows).toEqual([
            { epoch: "1" },
        ]);
    });

    it.each([false, true])("routes only effective tool arguments (Kafka %s)", async kafka => {
        const { create, open, flush } = setup(kafka);
        const id = randomUUID();
        await create(id, "test");
        const a = await open(id, [hook(ToolTask, {
            async beforeTool(c) {
                if (c.name === "send_message") return { arguments: { ...c.arguments, message: "updated" } };
                if (c.name === "subagent") return { arguments: { ...c.arguments, task: "new task" } };
            },
        })]);
        a.faux.setResponses([delegate("child"), msg(send("child", "old"), { stopReason: "toolUse" }), msg("done")]);
        await a.start();
        await a.harness.close(ctx);
        await flush();
        const [child] = await listAgents(pool, id);
        const rows = await letters(child.sessionId);
        expect(rows.map(m => typeof m.body === "string" ? m.body : m.body[1].text)).toEqual(["new task", "updated"]);
    });

    it.each([false, true])(
        "orders sends across aliases without blocking plan changes or ordinary tools (Kafka %s)",
        async (kafka) => {
            const { create, open, flush } = setup(kafka);
            const id = randomUUID();
            await create(id, "start");
            let release!: () => void;
            const hold = new Promise<void>((resolve) => {
                release = resolve;
            });
            const completed = new Set<string>();
            const a = await open(id, [
                hook(ToolTask, {
                    async beforeTool(c) {
                        if (c.id === "slow") await hold;
                        if (c.id === "blocked") return { block: "reject the middle call" };
                    },
                    async afterTool(c) {
                        completed.add(c.id);
                        return undefined;
                    },
                }),
            ]);
            a.faux.setResponses([
                delegate("helper", "fresh"),
                msg(
                    [
                        { ...send("helper", "slow", "followUp"), id: "slow" },
                        { ...send("helper", "never"), id: "blocked" },
                        { ...send("/helper", "fast"), id: "fast" },
                        {
                            ...call("schedule", {
                                action: "create",
                                name: "check",
                                after: "30m",
                                message: "verify",
                            }),
                            id: "plan",
                        },
                        { ...call("echo", { text: "independent" }), id: "echo" },
                    ],
                    { stopReason: "toolUse" },
                ),
                msg("done"),
            ]);
            const running = a.start();
            try {
                await expect
                    .poll(() => ["plan", "echo", "blocked"].every((key) => completed.has(key)))
                    .toBe(true);
                const [child] = await listAgents(pool, id);
                expect(await letters(child.sessionId)).toHaveLength(1);
                expect(completed.has("fast")).toBe(false);
            } finally {
                release();
                await running;
                await a.harness.close(ctx);
            }
            await flush();
            const [child] = await listAgents(pool, id);
            const rows = await letters(child.sessionId);
            expect(rows.map((m) => (typeof m.body === "string" ? m.body : m.body.at(-1).text))).toEqual([
                "assignment helper",
                "slow",
                "fast",
            ]);
            expect(rows.map((m) => m.mode)).toEqual(["followUp", "followUp", "steer"]);
            expect(rows.every((m) => m.sender_id === id)).toBe(true);
            expect(
                (await pool.query("SELECT FROM pma_platform.turns WHERE session_id=$1", [child.sessionId]))
                    .rowCount,
            ).toBe(1);
        },
    );

    it("waits through a delayed mail result before the next delivery", async () => {
        const { create, open, flush } = setup(true);
        const id = randomUUID();
        await create(id, "start");
        let release!: () => void;
        const hold = new Promise<void>((resolve) => {
            release = resolve;
        });
        const events: string[] = [];
        const a = await open(id, [
            hook(ToolTask, {
                async afterTool(c) {
                    if (c.id === "first") {
                        events.push("admitted");
                        await hold;
                        events.push("released");
                    }
                    if (c.id === "second") events.push("second");
                    return undefined;
                },
            }),
        ]);
        a.faux.setResponses([
            delegate("helper", "fresh"),
            msg(
                [
                    { ...send("helper", "first"), id: "first" },
                    { ...send("helper", "second"), id: "second" },
                ],
                { stopReason: "toolUse" },
            ),
            msg("done"),
        ]);
        const running = a.start();
        try {
            await expect.poll(() => events.includes("admitted")).toBe(true);
            const [child] = await listAgents(pool, id);
            expect(await letters(child.sessionId)).toHaveLength(2);
        } finally {
            release();
            await running;
            await a.harness.close(ctx);
        }
        await flush();
        expect(events).toEqual(["admitted", "released", "second"]);
    });

    it.each([false, true])(
        "orders schedule reads and writes even if the first call is slow (Kafka %s)",
        async (kafka) => {
            const { create, open, flush } = setup(kafka);
            const id = randomUUID();
            await create(id, "start");
            let release!: () => void;
            const hold = new Promise<void>((resolve) => {
                release = resolve;
            });
            const done: string[] = [];
            const a = await open(id, [
                hook(ToolTask, {
                    async beforeTool(c) {
                        if (c.id === "pause") await hold;
                        return undefined;
                    },
                    async afterTool(c) {
                        done.push(c.id);
                        return undefined;
                    },
                }),
            ]);
            a.faux.setResponses([
                msg(call("schedule", { action: "create", name: "daily", message: "check", after: "30m" }), {
                    stopReason: "toolUse",
                }),
                msg(
                    [
                        { ...call("schedule", { action: "pause", name: "daily" }), id: "pause" },
                        { ...call("schedule", { action: "list" }), id: "paused" },
                        { ...call("schedule", { action: "resume", name: "daily" }), id: "resume" },
                        { ...call("schedule", { action: "list" }), id: "enabled" },
                        { ...call("list_agents", {}), id: "directory" },
                    ],
                    { stopReason: "toolUse" },
                ),
                msg("done"),
            ]);
            const running = a.start();
            try {
                await expect.poll(() => done.includes("directory")).toBe(true);
                expect(done).not.toContain("paused");
            } finally {
                release();
                await running;
            }
            try {
                const history = (await a.root.entries({ order: "ascending" }, 50, undefined, ctx)).items;
                const results = history
                    .flatMap((e) => e.model ?? [])
                    .filter((m) => m.role === "toolResult")
                    .filter((m) => m.toolName === "schedule");
                expect(results.slice(1).map((m) => m.toolCallId)).toEqual([
                    "pause",
                    "paused",
                    "resume",
                    "enabled",
                ]);
                for (const [index, paused] of [
                    [2, true],
                    [4, false],
                ] as const) {
                    const text = results[index].content[0];
                    assert(text.type === "text");
                    expect(JSON.parse(text.text)).toMatchObject([{ name: "daily", paused }]);
                }
            } finally {
                await a.harness.close(ctx);
            }
            await flush();
        },
    );

    it.each(["pause", "resume", "delete", "update"])(
        "rejects a same-response %s by name after attempted creation",
        async (action) => {
            const { create, open, flush } = setup(true);
            const id = randomUUID();
            await create(id, "start");
            const a = await open(id);
            const make = (name: string) =>
                call("schedule", { action: "create", name, after: "30m", message: "original" });
            const change = (name: string) =>
                call("schedule", { action, name, ...(action === "update" && { message: "wrong target" }) });
            a.faux.setResponses([
                msg(make("old"), { stopReason: "toolUse" }),
                msg(
                    [
                        make(" old "),
                        make("new"),
                        change("old"),
                        change(" new "),
                        call("schedule", { action: "list" }),
                    ],
                    { stopReason: "toolUse" },
                ),
                msg("done"),
            ]);
            await a.start();
            await a.harness.close(ctx);
            await flush();
            const errors = await sqlErrors(pool, id);
            expect(errors.filter((e) => e.includes("already in use"))).toHaveLength(1);
            expect(errors.filter((e) => e.includes("intended schedule ID"))).toHaveLength(2);
            expect(
                (
                    await pool.query(
                        "SELECT name,message,paused FROM pma_platform.schedules WHERE session_id=$1 ORDER BY name",
                        [id],
                    )
                ).rows,
            ).toEqual(["new", "old"].map((name) => ({ name, message: "original", paused: false })));
        },
    );

    it.each(["missing", "outside", "conflict"])(
        "returns a direct tool error without bouncing or waking the sender on %s",
        async (mode) => {
            const { create, open, flush } = setup(true);
            const id = randomUUID(),
                other = randomUUID();
            await create(id, "start");
            if (mode === "outside") await create(other, "private");
            const a = await open(id);
            const action =
                mode === "conflict"
                    ? delegate("helper", "fresh")
                    : msg(send(other, "failed request", "followUp"), { stopReason: "toolUse" });
            let last;
            a.faux.setResponses([
                ...(mode === "conflict" ? [delegate("helper", "fresh")] : []),
                action,
                ({ messages }) => {
                    last = messages.at(-1);
                    return msg("handled");
                },
            ]);
            await a.start();
            await a.harness.close(ctx);
            expect(last).toMatchObject({ role: "toolResult", isError: true });
            expect(JSON.stringify(last)).toContain(
                mode === "conflict" ? "already in use" : "recipient is unavailable",
            );
            expect((await letters(other)).filter((m) => m.source !== "user")).toEqual([]);
            expect(await letters(id)).toHaveLength(1);
            expect(await listAgents(pool, id)).toHaveLength(mode === "conflict" ? 1 : 0);
            await flush();
            expect(await letters(id)).toHaveLength(1);
            expect(await turns.active(id)).toBeUndefined();
            expect((await pool.query("SELECT FROM pma_platform.tool_operations")).rowCount).toBe(0);
            await expect(
                mail.accept(address(id), { ...user("spoof"), source: "system" as "user" }),
            ).rejects.toThrow("source");
        },
    );

    it("upgrades the family-wide key in place and preserves every prior identity", async () => {
        await pool.query(`
            DROP FUNCTION pma_platform.agent_path(uuid), pma_platform.notify_member(uuid);
            DROP INDEX pma_platform.agent_family;
            ALTER TABLE pma_platform.agent_links DROP CONSTRAINT agent_segment,
                DROP CONSTRAINT agent_siblings, ADD UNIQUE (root_session_id,name);
            CREATE INDEX agent_children ON pma_platform.agent_links(parent_session_id);
        `);
        const root = randomUUID(),
            left = randomUUID(),
            right = randomUUID(),
            reviewer = randomUUID();
        const attach = (child: string, parent: string, task: number, name: string) =>
            pool.query("INSERT INTO pma_platform.agent_links VALUES ($1,$2,$3,$4,$5)", [
                child,
                root,
                parent,
                task,
                name,
            ]);
        await attach(left, root, 1, "front");
        await attach(right, root, 2, "back");
        await attach(reviewer, left, 3, "reviewer");
        await migratePostgres(pool);
        await migratePostgres(pool);
        await attach(randomUUID(), right, 4, "reviewer");
        await expect(attach(randomUUID(), left, 5, "reviewer")).rejects.toMatchObject({ code: "23505" });
        for (const name of ["bad/path", ".", "..", "main", "parent", "two\nlines"])
            await expect(attach(randomUUID(), left, 6, name)).rejects.toMatchObject({ code: "23514" });
        const resolved = await pool.query(
            `
            SELECT pma_platform.agent_path($1) AS address,
              pma_platform.agent_target($2, '/front/reviewer') AS id,
              pma_platform.agent_target($2, 'reviewer') AS local`,
            [reviewer, right],
        );
        expect(resolved.rows[0]).toMatchObject({ address: "/front/reviewer", id: reviewer });
        expect(resolved.rows[0].local).not.toBe(reviewer);
    });

    it.each([false, true])(
        "scopes names, discovery and replies to the sender's tree (Kafka %s)",
        async (kafka) => {
            const { create, open, flush } = setup(kafka);
            const root = randomUUID(),
                unrelated = randomUUID();
            const work = async (id: string, items: ReturnType<typeof msg>[]) => {
                const h = await open(id);
                try {
                    h.faux.setResponses([...items, msg("done")]);
                    await h.start();
                    return (await h.root.entries({}, 100, undefined, ctx)).items;
                } finally {
                    await h.harness.close(ctx);
                    await flush();
                }
            };
            const tools = (...calls: ReturnType<typeof send>[]) => msg(calls, { stopReason: "toolUse" });
            await create(root, "start");
            await create(unrelated, "outside");
            await work(root, [delegate("frontend", "fresh"), delegate("backend", "fresh")]);
            const [backend, frontend] = await listAgents(pool, root);
            await work(backend.sessionId, [delegate("reviewer", "fresh")]);
            const entries = await work(frontend.sessionId, [
                tools(
                    call("subagent", { context: "fresh", name: "reviewer", task: "check" }),
                    send("/frontend/reviewer", "ambiguous"),
                    send("/backend/reviewer", "cross"),
                ),
                tools(call("list_agents", {})),
                tools(call("list_agents", { parent: "main", limit: 1 })),
                tools(call("list_agents", { parent: "main", after: "backend", limit: 1 })),
                tools(call("list_agents", { parent: "/backend" })),
                tools(call("list_agents", { parent: unrelated })),
                tools(
                    send("reviewer", "local"),
                    send("../backend/reviewer", "relative"),
                    send(unrelated, "outside"),
                    send("/backend//reviewer", "invalid"),
                    send("backend", "not a direct child"),
                ),
            ]);
            const family = await listAgents(pool, root);
            const childOf = (parent: string) => family.find((m) => m.parentSessionId === parent)!;
            const left = childOf(frontend.sessionId),
                right = childOf(backend.sessionId);
            expect(left.name).toBe("reviewer");
            expect(right.name).toBe("reviewer");
            expect(left.sessionId).not.toBe(right.sessionId);
            expect(await letters(unrelated)).toHaveLength(1);
            expect(await letters(backend.sessionId)).toHaveLength(1);
            expect((await letters(left.sessionId)).map((m) => m.body.at(-1).text ?? m.body)).toEqual([
                "check",
                "local",
            ]);
            expect((await letters(right.sessionId)).map((m) => m.body.at(-1).text ?? m.body)).toEqual([
                "assignment reviewer",
                "cross",
            ]);
            const results = entries.flatMap((e) => e.model ?? []).filter((m) => m.role === "toolResult");
            const directory = [...results].reverse().filter(m => m.toolName === "list_agents")
                .map(m => m.content.map(b => b.type === "text" ? b.text : "").join(""));
            expect(directory[0]).toBe('"/frontend/reviewer"  queued');
            expect(directory[1]).toBe('"/backend"  idle\nnext "backend" (pass as after)');
            expect(directory[2]).toBe('"/frontend"  running (you)');
            expect(directory[3]).toBe('"/backend/reviewer"  queued');
            expect(directory[4]).toContain("unavailable");
            expect(results.filter((r) => r.isError)).toHaveLength(6);
            expect(JSON.stringify(entries.filter((e) => e.kind === "pi.system"))).toContain("/frontend");
            await work(right.sessionId, [
                tools(send("main", "reply"), send("parent", "local reply"), send(left.sessionId, "exact")),
            ]);
            expect((await letters(left.sessionId)).at(-1).body[1].text).toBe("exact");
            expect((await letters(backend.sessionId)).at(-1).body[1].text).toBe("local reply");
            const replied = await work(root, []);
            const input = replied.find(PlatformMailEntry.is);
            expect(input?.data).toMatchObject({ senderId: right.sessionId, senderName: "/backend/reviewer" });
            expect(JSON.stringify(input?.model)).toContain("/backend/reviewer");
        },
    );

    it("never sends to a namesake created in the same response, even on a name conflict", async () => {
        const { create, open, flush } = setup(true);
        const id = randomUUID();
        await create(id, "start");
        const a = await open(id);
        const pair = () =>
            msg(
                [
                    call("subagent", { name: "review", context: "fresh", task: "original" }),
                    send("review", "ambiguous"),
                    send("other", "allowed"),
                ],
                { stopReason: "toolUse" },
            );
        a.faux.setResponses([delegate("other", "fresh"), pair(), pair(), msg("end")]);
        await a.start();
        await a.harness.close(ctx);
        const [other, review] = await listAgents(pool, id);
        expect(await letters(review.sessionId)).toHaveLength(1);
        expect(await letters(other.sessionId)).toHaveLength(3);
        await flush();
        const errors = await sqlErrors(pool, id);
        expect(errors.filter((s) => s.includes("same-name"))).toHaveLength(2);
        expect(errors.filter((s) => s.includes("already in use"))).toHaveLength(1);
    });

    it("delivers only after command projection and never re-executes a replayed result", async () => {
        const { create, open, flush, log, leases, writer } = setup(true);
        const id = randomUUID();
        await create(id, "start");
        const a = await open(id);
        a.faux.setResponses([
            delegate("helper", "fresh"),
            msg(send("helper", "second"), { stopReason: "toolUse" }),
            msg("done"),
        ]);
        await a.start();
        await a.harness.close(ctx);
        const [child] = await listAgents(pool, id);
        const saved = await letters(child.sessionId);
        expect(saved).toHaveLength(2);
        expect((await pool.query("SELECT FROM pi_durable.entries WHERE session_id=$1", [id])).rowCount).toBeGreaterThan(0);
        expect(
            (await pool.query("SELECT FROM pma_platform.tool_operations WHERE state='completed'")).rowCount,
        ).toBe(2);
        const cut = log.findIndex(
            ({ record }) =>
                record.kind === "commit" &&
                record.writes.some(
                    (w) =>
                        w.type === "entry" &&
                        w.value.kind === "pi.tool-result" &&
                        w.value.model?.[0]?.role === "toolResult" &&
                        w.value.model[0].toolName === "send_message",
                ),
        );
        expect(cut).toBeGreaterThan(0);
        await leases.expire(a.lease);
        await pool.query("SELECT pma_platform.expire_turn_leases(128)");
        log.splice(cut, 0, { offset: 0n, record: { kind: "fence", sessionId: id, epoch: "2" } });
        log.forEach((row, i) => {
            log[i] = { ...row, offset: BigInt(i) };
        });
        await flush();
        expect(await letters(child.sessionId)).toEqual(saved);
        const [b] = await leases.claimBatch(1, [], id);
        const next = await open(id, undefined, b);
        next.faux.setResponses([msg("continued")]);
        await next.start();
        await next.harness.close(ctx);
        await flush();
        expect(await letters(child.sessionId)).toEqual(saved);
        expect((await pool.query("SELECT FROM pma_platform.tool_operations")).rowCount).toBe(0);
        expect(
            (
                await pool.query("SELECT next_offset FROM pi_durable.projection_offsets WHERE topic=$1", [
                    writer.topic,
                ])
            ).rows[0].next_offset,
        ).toBe(String(log.length));
        expect(await sqlErrors(pool, id)).toEqual([]);
    });

    it("rolls back membership and retries the pending command after an initial mailbox failure", async () => {
        const { create, open, flush } = setup(true);
        const id = randomUUID();
        await create(id, "start");
        await pool.query(`CREATE FUNCTION fail_assignment() RETURNS trigger LANGUAGE plpgsql AS $$
            BEGIN RAISE EXCEPTION 'injected write failure'; END $$;
            CREATE TRIGGER fail_assignment BEFORE INSERT ON pma_platform.user_or_agent_messages
            FOR EACH ROW WHEN (NEW.source='agent') EXECUTE FUNCTION fail_assignment()`);
        const a = await open(id, undefined, undefined, false);
        a.faux.setResponses([delegate("helper", "fresh"), msg("end")]);
        const running = a.start();
        await expect.poll(async () => (await a.harness.inspect(ctx)).tasks.some(t =>
            t.record.kind === "pi.tool" && t.record.state.status === "sleeping")).toBe(true);
        expect(await executeNextCommand(pool)).toBe(false);
        await flush();
        await expect(executeNextCommand(pool)).rejects.toThrow("injected write failure");
        expect(await listAgents(pool, id)).toHaveLength(0);
        expect((await pool.query("SELECT state FROM pma_platform.tool_operations")).rows).toEqual([{ state: "pending" }]);
        expect((await pool.query("SELECT FROM pma_platform.sessions")).rowCount).toBe(1);
        await pool.query("DROP TRIGGER fail_assignment ON pma_platform.user_or_agent_messages");
        expect(await executeNextCommand(pool)).toBe(true);
        expect(await executeNextCommand(pool)).toBe(false);
        await deliverReplies(pool, id, a.harness, ctx, () => false);
        await running;
        await a.harness.close(ctx);
        await flush();
        expect(await listAgents(pool, id)).toHaveLength(1);
        expect((await pool.query("SELECT FROM pma_platform.tool_operations")).rowCount).toBe(0);
        expect(await sqlErrors(pool, id)).toHaveLength(0);
    });

    const version = async (id: string) => (await historyVersion(pool, id))!;
    const change = async (id: string, kind: "delete" | "clear") =>
        changeHistory(pool, id, { kind, version: await version(id), requestId: randomUUID() });

    async function mailTree() {
        const ids = Array.from({ length: 5 }, () => randomUUID());
        const [root, a, b, child, added] = ids;
        await pool.query(`INSERT INTO pma_auth."user"(name,email,"emailVerified") VALUES('test','test@example.invalid',true)`);
        await pool.query("INSERT INTO pma_platform.session_fencing SELECT unnest($1::uuid[])", [ids]);
        await pool.query(`
            INSERT INTO pma_platform.sessions(session_id,desired_agent,tenant_id,assigned_user_id,workspace_id,cwd)
            SELECT unnest($1::uuid[]),$2,tenant_id,assigned_user_id,workspace_id,'/workspace'
            FROM pma_platform.workspaces`, [ids, config]);
        await pool.query(`INSERT INTO pma_platform.agent_links VALUES
            ($2,$1,$1,2,'a'), ($3,$1,$1,3,'b'), ($4,$1,$3,4,'child')`, [root, a, b, child]);
        const { rows: [{ workspace }] } = await pool.query(
            "SELECT pma_platform.workspace_choice(s) AS workspace FROM pma_platform.sessions s WHERE session_id=$1", [a]);
        let task = 10;
        const stage = async (target: string, tool = "send_message") => {
            const messageId = randomUUID();
            const content = {
                tool, messageId, commandHash: "a".repeat(64), childId: randomUUID(), agent: config,
                workspace,
                arguments: tool === "send_message" ? { target, mode: "steer", message: "hello" }
                    : { name: target, context: "fresh", task: "new child" },
            };
            await pool.query(`INSERT INTO pma_platform.tool_operations VALUES
                ($1,$2,gen_random_uuid(),'pending',$3)`, [a, task++, content]);
            return messageId;
        };
        return { root, a, b, child, added, stage };
    }

    async function whileBlocked(hold: (db: PoolClient) => Promise<void>) {
        const db = await pool.connect();
        let pending: Promise<boolean> | undefined;
        try {
            await db.query("BEGIN");
            await hold(db);
            const { rows: [{ pid }] } = await db.query("SELECT pg_backend_pid() AS pid");
            pending = executeNextCommand(pool);
            await expect.poll(async () => (await pool.query(
                "SELECT FROM pg_stat_activity WHERE $1=ANY(pg_blocking_pids(pid))", [pid],
            )).rowCount).toBe(1);
            await db.query("COMMIT");
        } finally {
            await db.query("ROLLBACK");
            db.release();
            if (pending) expect(await pending).toBe(true);
        }
    }

    const fenceLock = "SELECT FROM pma_platform.session_fencing WHERE session_id=$1 FOR UPDATE";

    it("delivers by path past an unrelated family root lock, but still waits for both endpoints", async () => {
        const { root, a, child, stage } = await mailTree();
        const lock = await pool.connect();
        try {
            await lock.query("BEGIN");
            await lock.query(fenceLock, [root]);
            const message = await stage("/b/child");
            await executeNextCommand(pool);
            expect(await letters(child)).toMatchObject([{ id: message }]);
        } finally {
            await lock.query("ROLLBACK");
            lock.release();
        }
        for (const endpoint of [a, child]) {
            await stage(child);
            await whileBlocked(async db => { await db.query(fenceLock, [endpoint]); });
        }
        expect(await letters(child)).toHaveLength(3);
        await stage("main");
        await whileBlocked(async db => { await db.query(fenceLock, [root]); });
        expect(await letters(root)).toHaveLength(1);
        await stage("helper", "subagent");
        await whileBlocked(async db => { await db.query(fenceLock, [root]); });
        expect((await listAgents(pool, root)).some(member => member.name === "helper")).toBe(true);
    });

    it("rejects a named delivery when the recipient's ancestor is cleared first", async () => {
        const { b, child, stage } = await mailTree();
        await stage("/b/child");
        await whileBlocked(async db => {
            await editInTransaction(db, b, { kind: "clear", requestId: randomUUID(), version: await version(b) });
        });
        expect(await letters(child)).toEqual([]);
        expect((await pool.query("SELECT content->>'result' AS reply FROM pma_platform.tool_operations"))
            .rows[0].reply).toContain("recipient is unavailable");
    });

    it.each(["membership", "workspace"])("rechecks a concurrent revocation of %s before delivering", async kind => {
        const { child, stage } = await mailTree();
        await stage("/b/child");
        await whileBlocked(async db => {
            await db.query(kind === "membership" ? "UPDATE pma_platform.tenant_members SET disabled_at=now()"
                : "UPDATE pma_platform.workspaces SET deleted_at=now()");
        });
        expect(await letters(child)).toEqual([]);
        expect(await turns.active(child)).toBeUndefined();
    });

    it("never redirects an earlier failed delivery to a newly created child", async () => {
        const { root, b, added, stage } = await mailTree();
        const creator = await pool.connect();
        try {
            await creator.query("BEGIN");
            await creator.query(fenceLock, [root]);
            await creator.query("INSERT INTO pma_platform.agent_links VALUES ($1,$2,$3,5,'new')", [added, root, b]);
            await stage("/b/new");
            expect(await executeNextCommand(pool)).toBe(true);
            await creator.query("COMMIT");
        } finally {
            await creator.query("ROLLBACK");
            creator.release();
        }
        expect(await executeNextCommand(pool)).toBe(false);
        expect(await letters(added)).toEqual([]);
        const fresh = await stage("/b/new");
        await executeNextCommand(pool);
        expect(await letters(added)).toMatchObject([{ id: fresh }]);
    });

    it("clears all interrupted receipts on edit without losing Stop retries or touching another Session", async () => {
        const s = randomUUID(), other = randomUUID();
        await turns.configure(address(s), config);
        await turns.configure(address(other), config);
        const { rows } = await pool.query(`
            INSERT INTO pma_platform.turns(id,session_id,state,finished_at,stop_requested,interrupted_submission_id)
            SELECT gen_random_uuid(),session,'completed',now(),true,n
            FROM unnest($1::uuid[]) WITH ORDINALITY x(session,n) RETURNING id,session_id`, [[s, s, other]]);
        expect(await change(s, "clear")).toMatchObject({ state: "completed" });
        const remaining = await pool.query("SELECT session_id FROM pma_platform.turns WHERE interrupted_submission_id IS NOT NULL");
        expect(remaining.rows).toEqual([{ session_id: other }]);
        for (const row of rows) expect(await turns.requestStop(row.session_id, row.id)).toBe("already_requested");
    });

    it("drains a shared source immediately and expires each edit receipt on its own clock", async () => {
        const id = randomUUID();
        await pool.query("INSERT INTO pma_platform.session_fencing(session_id,retired_at) VALUES($1,now())", [id]);
        await pool.query(`
            INSERT INTO pma_platform.history_edits(request_id,root_session_id,session_id,epoch,next_seq,finished_at,gc_sources)
            SELECT gen_random_uuid(), $1, $1, 1, 1, now() - age, ARRAY[$1]::uuid[]
            FROM unnest(ARRAY[interval '8 days', interval '1 day']) age`, [id]);
        await pool.query(`
            INSERT INTO pi_durable.entries(session_id,id,conversation_id,commit_seq,record)
            SELECT $1,i,1,i,'{}' FROM generate_series(2,4) i`, [id]);
        expect(await historyGcPlan(pool)).toEqual({ sources: 1, requests: 1 });
        expect(await collectHistory(pool, 2)).toEqual({ processed: true, removed: 2, cleared: 0, receipts: 0 });
        expect(await collectHistory(pool, 2)).toEqual({ processed: true, removed: 1, cleared: 1, receipts: 0 });
        expect(await collectHistory(pool, 2)).toEqual({ processed: true, removed: 0, cleared: 1, receipts: 0 });
        expect(await collectHistory(pool, 2)).toEqual({ processed: false, removed: 0, cleared: 0, receipts: 1 });
        expect(await historyGcPlan(pool)).toEqual({ sources: 0, requests: 0 });
        expect(await collectHistory(pool, 2)).toEqual({ processed: false, removed: 0, cleared: 0, receipts: 0 });
        expect((await pool.query("UPDATE pma_platform.history_edits SET finished_at=now()-interval '7 days'")).rowCount).toBe(1);
        expect(await historyGcPlan(pool)).toEqual({ sources: 0, requests: 1 });
        expect(await collectHistory(pool, 2)).toEqual({ processed: false, removed: 0, cleared: 0, receipts: 1 });
        expect(await collectHistory(pool, 2)).toEqual({ processed: false, removed: 0, cleared: 0, receipts: 0 });
    });

    it("protects active history and refuses leases on completed Turns during edits and GC", async () => {
        const { create, open } = setup(false);
        const id = randomUUID();
        await create(id, "input");
        const a = await open(id);
        a.faux.setResponses([msg("answer")]);
        await a.start();
        const answer = (await a.root.entries({}, 1, undefined, ctx)).items[0].id;
        await a.harness.close(ctx);
        await pool.query(`
            INSERT INTO pma_platform.history_edits(request_id,root_session_id,session_id,epoch,next_seq,finished_at,gc_sources)
            VALUES(gen_random_uuid(),$1,$1,1,1,now()-interval '8 days',ARRAY[$1]::uuid[])
        `, [id]);
        const protectedHistory = async () => {
            await expect(change(id, "clear")).rejects.toThrow("idle");
            expect((await collectHistory(pool)).processed).toBe(false);
        };
        for (const state of ["queued", "running", "sleeping"]) {
            const turn = randomUUID();
            await pool.query("INSERT INTO pma_platform.turns(id,session_id,state) VALUES($1,$2,$3)", [turn,id,state]);
            await expect(forkSession(pool, id, answer, randomUUID(), config)).rejects.toThrow("idle");
            await protectedHistory();
            await pool.query("DELETE FROM pma_platform.turns WHERE id=$1", [turn]);
        }
        await expect(pool.query(
            "UPDATE pma_platform.turns SET lease_id=gen_random_uuid(),lease_until=now() WHERE session_id=$1", [id],
        )).rejects.toMatchObject({ code: "23514", constraint: "turns_lease_requires_running" });
        expect((await collectHistory(pool)).processed).toBe(true);
        expect((await change(id, "clear")).state).toBe("completed");
    });

    it("skips a locked source and keeps its release for the next pass", async () => {
        const [busy, free] = [randomUUID(), randomUUID()].sort();
        for (const id of [busy, free]) {
            await turns.configure(address(id), config);
            await change(id, "delete");
        }
        const lock = await pool.connect();
        try {
            await lock.query("BEGIN");
            await lock.query("SELECT FROM pma_platform.session_fencing WHERE session_id=$1 FOR UPDATE", [busy]);
            expect((await collectHistory(pool)).processed).toBe(true);
            expect((await pool.query("SELECT unnest(gc_sources) AS source FROM pma_platform.history_edits")).rows)
                .toEqual([{ source: busy }]);
            expect((await collectHistory(pool)).processed).toBe(false);
        } finally {
            await lock.query("ROLLBACK");
            lock.release();
        }
        expect((await collectHistory(pool)).processed).toBe(true);
        expect(await historyGcPlan(pool)).toEqual({ sources: 0, requests: 0 });
    });

    it.each([false, true])("prunes, clears and retires an independent history (Kafka %s)", async (kafka) => {
        const { create, open, writer, flush } = setup(kafka);
        const id = randomUUID(),
            old = randomUUID(),
            after = randomUUID();
        const fences = async () => {
            for (const fence of await pendingKafkaFences(pool, 20, writer.topic)) {
                await writer.publish(fence);
                await writer.publish(fence);
            }
            await flush();
        };
        async function answer(session: string, output: string, expected: string[]) {
            const h = await open(session);
            try {
                const before = await h.root.entries({ order: "ascending" }, 100, undefined, ctx);
                const answers = before.items.flatMap(
                    (e) =>
                        e.model
                            ?.filter((m) => m.role === "assistant")
                            .map((m) => (m.content[0].type === "text" ? m.content[0].text : "")) ?? [],
                );
                expect(answers).toEqual(expected);
                if (session === id && output === "G") {
                    expect(await h.store.entry(h.root.id, removed, ctx)).toBeUndefined();
                    expect(JSON.stringify((await h.root.context(ctx)).messages)).not.toContain("discard");
                }
                h.faux.setResponses([msg(output)]);
                await h.start();
                return (await h.root.entries({}, 1, undefined, ctx)).items[0].id;
            } finally {
                await h.harness.close(ctx);
                await flush();
            }
        }
        await create(id, "start");
        const first = await answer(id, "A", []);
        const obsolete = await version(id);
        const payload = user("discard");
        const letter = await mail.accept(address(id), payload);
        const removed = await answer(id, "B", ["A"]);
        await forkSession(pool, id, removed, old, config);
        const request = { kind: "prune" as const, through: first, requestId: randomUUID(), version: await version(id) };
        await expect(changeHistory(pool, id, { ...request, version: obsolete })).rejects.toThrow("version");
        const submitted = await changeHistory(pool, id, request);
        expect(submitted.state).toBe(kafka ? "pending" : "completed");
        if (kafka) await expect(mail.accept(address(id), user("late"))).rejects.toThrow("changing");
        await fences();
        expect(await changeHistory(pool, id, request)).toMatchObject({ state: "completed", sessions: 1 });
        await expect(changeHistory(pool, id, { ...request, through: removed })).rejects.toThrow("already used");
        await expect(forkSession(pool, id, removed, randomUUID(), config)).rejects.toThrow("visible");
        expect(await mail.status(address(id), letter.id)).toBeUndefined();
        expect(await mail.pendingUser(address(id), "u")).toEqual([]);
        await expect(mail.accept(address(id), payload)).rejects.toThrow("removed");
        await mail.accept(address(id), user("continue"));
        const next = await answer(id, "G", ["A"]);
        expect(next).toBeGreaterThan(removed);
        await forkSession(pool, id, next, after, config);
        await change(id, "clear");
        await fences();
        await mail.accept(address(id), user("reset"));
        await answer(id, "H", []);
        await change(id, "delete");
        await fences();
        await expect(mail.accept(address(id), user("late"))).rejects.toThrow("retired");
        await expect(turns.configure(address(id), config)).rejects.toThrow("retired");
        await mail.accept(address(old), user("start old"));
        await answer(old, "old fork", ["A", "B"]);
        await mail.accept(address(after), user("start new"));
        await answer(after, "new fork", ["A", "G"]);
    });

    it("locks history requests in the same order across opposite partition batches", async () => {
        const topic = randomUUID();
        const [a, b, childA, childB] = Array.from({ length: 4 }, () => randomUUID());
        for (const id of [a, b, childA, childB]) await turns.configure(address(id), config);
        await pool.query("UPDATE pma_platform.session_fencing SET storage_binding=$1", ["kafka:" + topic]);
        await pool.query(`
            INSERT INTO pma_platform.agent_links(child_session_id,root_session_id,parent_session_id,creation_task_id,name)
            VALUES ($1,$2,$2,7,'child'), ($3,$4,$4,7,'child')`, [childA, a, childB, b]);
        const edits = [await change(a, "delete"), await change(b, "delete")];
        const [first, second] = edits.map(e => e.requestId).sort();
        const fences = await pendingKafkaFences(pool, 4, topic);
        const project = (partition: number, ids: string[]) =>
            new PartitionProjection(pool, topic, partition, 0n).apply(ids.map((id, i) => ({
                offset: BigInt(i), record: fences.find(f => f.sessionId === id)!,
            })));

        // Hold the lower UUID. Both commits must wait here without locking the other request.
        const gate = await pool.connect();
        const root = "SELECT FROM pma_platform.history_edits WHERE request_id=$1 AND session_id=root_session_id";
        const commits: Promise<void>[] = [];
        try {
            await gate.query("BEGIN");
            await gate.query(root + " FOR UPDATE", [first]);
            commits.push(project(0, [a, b]), project(1, [childB, childA]));
            await expect.poll(async () => (await pool.query(`
                SELECT FROM pg_stat_activity WHERE datname=current_database()
                AND query='COMMIT' AND wait_event_type='Lock'`)).rowCount).toBe(2);
            expect((await gate.query(root + " FOR UPDATE SKIP LOCKED", [second])).rowCount).toBe(1);
        } finally {
            await gate.query("ROLLBACK");
            gate.release();
            await Promise.all(commits);
        }
        for (const [i, id] of [a, b].entries()) {
            expect(await historyChangeStatus(pool, id, edits[i].requestId)).toMatchObject({ state: "completed", sessions: 2 });
        }
        expect((await pool.query("SELECT FROM pma_platform.session_fencing WHERE retired_at IS NOT NULL AND epoch=2")).rowCount).toBe(4);
    });

    it("keeps an edit pending until both partitions fence and admits mail only on the surviving Session", async () => {
        const { create, open, writer, flush, log, leases } = setup(true);
        const id = randomUUID();
        await create(id, "one");
        const parent = await open(id);
        parent.faux.setResponses([delegate("reader", "fresh"), msg("done")]);
        await parent.start();
        await parent.harness.close(ctx);
        await flush();
        const [child] = await listAgents(pool, id);
        await expect(change(id, "clear")).rejects.toThrow("idle");
        const start = log.length;
        const b = await open(child.sessionId);
        b.faux.setResponses([msg("read")]);
        await b.start();
        await b.harness.close(ctx);
        const p = new PartitionProjection(pool, writer.topic, 1, 0n);
        const other = log.splice(start).map(({ record }, i) => ({ record, offset: BigInt(i) }));
        await p.apply(other);
        const edit = await change(id, "clear");
        const records = await pendingKafkaFences(pool, 10, writer.topic);
        const childFence = records.find((r) => r.sessionId === child.sessionId)!;
        await writer.publish(records.find((r) => r.sessionId === id)!);
        await flush();
        expect(await historyChangeStatus(pool, id, edit.requestId)).toMatchObject({ state: "pending", sessions: 2 });
        expect(await collectHistory(pool)).toEqual({ processed: false, removed: 0, cleared: 0, receipts: 0 });
        await expect(mail.accept(address(id), user("wait"))).rejects.toThrow("changing");
        const sender = await pool.connect();
        try {
            await sender.query("BEGIN");
            const {
                rows: [{ pid }],
            } = await sender.query("SELECT pg_backend_pid() AS pid");
            await sender.query(
                `SELECT FROM pma_platform.accept_mail($1,'schedule','plan','occurrence','followUp','"later"',gen_random_uuid())`,
                [id],
            );
            expect(await leases.claimNext()).toBeUndefined();
            expect(await listAgents(pool, id)).toHaveLength(1);
            const settlement = p.apply([{ offset: BigInt(other.length), record: childFence }]);
            await expect
                .poll(
                    async () =>
                        (await pool.query("SELECT FROM pg_stat_activity WHERE $1=ANY(pg_blocking_pids(pid))", [pid]))
                            .rowCount,
                )
                .toBe(1);
            await sender.query("COMMIT");
            await settlement;
        } finally {
            await sender.query("ROLLBACK");
            sender.release();
        }
        expect(await historyChangeStatus(pool, id, edit.requestId)).toMatchObject({ state: "completed" });
        expect(await listAgents(pool, id)).toHaveLength(0);
        expect((await leases.claimNext())?.sessionId).toBe(id);
    });

    const collect = async () => {
        for (let i = 0; i < 100; ++i) {
            const gc = await collectHistory(pool, 3);
            if (!gc.processed && !gc.receipts) return;
        }
        throw new Error("History GC did not converge");
    };

    async function seedSummary(session: string, task: number, reason = "threshold") {
        const requestId = "compaction:" + task;
        const result = { submissionId: task + 1 };
        await pool.query(`INSERT INTO pi_durable.tasks(session_id,id,conversation_id,kind,status,abort_requested,background,record)
            VALUES ($1,$2,1,'"pi.compaction"','terminal',false,$3,$4)`,
            [session, task, reason !== "manual", JSON.stringify({
                input: { reason }, state: { status: "terminal", outcome: { status: "completed", result } },
            })]);
        await pool.query(`INSERT INTO pi_durable.submissions(session_id,id,conversation_id,status,request_id,record)
            VALUES ($1,$2,1,'done',$3,$4)`, [session, task + 1, JSON.stringify(requestId),
            JSON.stringify({ requestId, type: "write", entry: task + 2 })]);
        await pool.query(`INSERT INTO pi_durable.entries(session_id,id,conversation_id,commit_seq,record)
            VALUES ($1,$2,1,1,'{"kind":"pi.compaction"}')`, [session, task + 2]);
    }

    const compactions = async (s: string) => (await pool.query(`
        SELECT ARRAY(SELECT id::int FROM pi_durable.tasks WHERE session_id=$1 ORDER BY id) AS tasks,
               ARRAY(SELECT id::int FROM pi_durable.submissions WHERE session_id=$1 ORDER BY id) AS receipts
    `, [s])).rows[0];

    it("trims a failed input and collects its receipt without decoding opaque native text", async () => {
        const { create, open, writer, flush, log } = setup(true);
        const s = randomUUID(), fork = randomUUID();
        await create(s, "keep");
        const first = await open(s);
        const opaque = "control\0character\ud800";
        first.faux.setResponses([msg(call("echo", { text: opaque }), { stopReason: "toolUse" }), msg("kept")]);
        await first.start();
        const answer = (await first.root.entries({}, 1, undefined, ctx)).items[0].id;
        await first.harness.close(ctx);
        await flush();
        await forkSession(pool, s, answer, fork, config);
        const input = await mail.accept(address(s), user("discard"));
        const second = await open(s);
        second.faux.setResponses([msg("failure", { stopReason: "error", errorMessage: "bad\0data" })]);
        await second.start();
        await second.harness.close(ctx);
        await flush();
        expect(await mail.status(address(s), input.id)).toMatchObject({ submissionStatus: "unanswered" });
        const edit = await changeHistory(pool, s, {
            kind: "prune", through: answer, version: await version(s), requestId: randomUUID(),
        });
        const before = BigInt(log.length);
        await writer.publish({ kind: "fence", sessionId: s, epoch: "2" });
        const replacement = new PartitionProjection(pool, writer.topic, 0, before);
        await replacement.apply(log.slice(Number(before)));
        expect(replacement.nextOffset).toBe(before + 1n);
        expect(await historyChangeStatus(pool, s, edit.requestId)).toMatchObject({ state: "completed" });
        await collect();
        expect(await mail.status(address(s), input.id)).toBeUndefined();
        const { rows } = await pool.query(`SELECT ${transcriptRecord} AS record FROM pi_durable.entries e
            WHERE e.session_id=$1`, [s]);
        expect(rows.some(r => r.record.includes(JSON.stringify(opaque)))).toBe(true);
        const large = JSON.stringify({ content: opaque.repeat(6000) });
        const page = await pool.query(`SELECT ${transcriptRecord} AS body FROM (VALUES ($1::text)) e(record)`, [large]);
        expect(page.rows[0].body).toBe(large);
        expect((await historyGcPlan(pool)).sources).toBe(0);
    });

    it("collects automatic summary pairs only after their last Fork releases them", async () => {
        const source = randomUUID(), fork = randomUUID();
        await turns.configure(address(source), config);
        await pool.query("INSERT INTO pi_durable.sessions(session_id,next_id) VALUES($1,12)", [source]);
        await seedSummary(source, 2);
        await pool.query(`INSERT INTO pi_durable.entries(session_id,id,conversation_id,commit_seq,record)
            VALUES ($1,5,1,1,'{"model":[{"role":"assistant","content":[],"stopReason":"stop"}]}')`, [source]);
        await seedSummary(source, 6, "manual");
        await seedSummary(source, 9);
        await forkSession(pool, source, 5 as EntryId, fork, config);
        await change(source, "clear");
        expect(await collectHistory(pool, 3)).toMatchObject({ removed: 2 });
        expect((await historyGcPlan(pool)).sources).toBe(1);
        expect(await compactions(source)).toEqual({ tasks: [2, 6, 9], receipts: [3, 7, 10] });
        await collect();
        expect(await compactions(source)).toEqual({ tasks: [2, 6], receipts: [3, 7] });
        await change(fork, "delete");
        await collect();
        expect(await compactions(source)).toEqual({ tasks: [6], receipts: [7] });
        expect((await historyGcPlan(pool)).sources).toBe(0);
    });

    it("rolls back both halves on error and keeps allocated IDs and unrelated receipts", async () => {
        const s = randomUUID();
        await turns.configure(address(s), config);
        await pool.query("INSERT INTO pi_durable.sessions(session_id,next_id) VALUES($1,11)", [s]);
        await seedSummary(s, 2);
        await seedSummary(s, 5);
        await seedSummary(s, 8);
        await pool.query(`UPDATE pi_durable.submissions SET request_id='"other"' WHERE session_id=$1 AND id=9`, [s]);
        await pool.query(`INSERT INTO pi_durable.record_ids(session_id,id,record_type)
            VALUES ($1,2,'task'),($1,3,'submission'),($1,4,'entry')`, [s]);
        await change(s, "clear");
        await pool.query(`CREATE FUNCTION fail_collection() RETURNS trigger LANGUAGE plpgsql AS $$
            BEGIN RAISE EXCEPTION 'simulated failure'; END $$;
            CREATE TRIGGER fail_collection AFTER DELETE ON pi_durable.submissions
            FOR EACH ROW EXECUTE FUNCTION fail_collection()`);
        await expect(collectHistory(pool)).rejects.toThrow("simulated failure");
        expect(await compactions(s)).toEqual({ tasks: [2, 5, 8], receipts: [3, 6, 9] });
        expect((await pool.query("SELECT FROM pi_durable.entries WHERE session_id=$1", [s])).rowCount).toBe(3);
        await pool.query("DROP TRIGGER fail_collection ON pi_durable.submissions");
        expect(await collectHistory(pool, 6)).toMatchObject({ removed: 5 });
        expect((await historyGcPlan(pool)).sources).toBe(1);
        expect(await collectHistory(pool, 1)).toMatchObject({ removed: 0 });
        expect(await collectHistory(pool, 2)).toMatchObject({ removed: 2 });
        expect(await compactions(s)).toEqual({ tasks: [8], receipts: [9] });
        expect((await pool.query("SELECT FROM pi_durable.record_ids WHERE session_id=$1", [s])).rowCount).toBe(3);
        expect(await collectHistory(pool)).toMatchObject({ removed: 0, cleared: 1 });
        expect((await collectHistory(pool)).processed).toBe(false);
    });

    it("keeps the source pending while a receipt is live and protects surviving references", async () => {
        const s = randomUUID();
        await turns.configure(address(s), config);
        await pool.query("INSERT INTO pi_durable.sessions(session_id,next_id) VALUES($1,11)", [s]);
        await seedSummary(s, 2);
        await seedSummary(s, 5);
        await seedSummary(s, 8);
        await change(s, "clear");
        await pool.query(`INSERT INTO pi_durable.entries(session_id,id,conversation_id,commit_seq,record)
            VALUES ($1,11,1,2,'{"byTaskId":2}')`, [s]);
        await pool.query(`INSERT INTO pma_platform.turns(id,session_id,state,stop_requested,interrupted_submission_id)
            VALUES (gen_random_uuid(),$1,'completed',true,6)`, [s]);
        await pool.query(`INSERT INTO pi_durable.submissions(session_id,id,conversation_id,status,record)
            VALUES ($1,12,1,'placed','{}')`, [s]);
        expect((await collectHistory(pool)).processed).toBe(false);
        expect((await historyGcPlan(pool)).sources).toBe(1);
        await pool.query("DELETE FROM pi_durable.submissions WHERE session_id=$1 AND id=12", [s]);
        await collect();
        expect(await compactions(s)).toEqual({ tasks: [2, 5], receipts: [3, 6] });
    });

    it("uses spare capacity for small releases and reports the oldest pending release", async () => {
        const ids = Array.from({ length: 102 }, () => randomUUID());
        const released = new Date(Date.now() - 60_000);
        await pool.query(`INSERT INTO pma_platform.session_fencing(session_id,retired_at)
            SELECT unnest($1::uuid[]),now()`, [ids]);
        await pool.query(`INSERT INTO pma_platform.history_edits
            (request_id,root_session_id,session_id,epoch,next_seq,finished_at,gc_sources)
            SELECT gen_random_uuid(),s,s,1,1,$2,ARRAY[s] FROM unnest($1::uuid[]) s`, [ids, released]);
        await pool.query(`INSERT INTO pi_durable.entries(session_id,id,conversation_id,commit_seq,record)
            SELECT unnest($1::uuid[]),2,1,1,'{}'`, [ids]);
        expect(await sweepHistory(pool, undefined, 0)).toMatchObject({ batches: 0, budgetUsed: true });
        expect(await historyBacklog(pool)).toEqual({ sources: 102, requests: 0, oldestReleaseAt: released });
        expect(await sweepHistory(pool, 1)).toMatchObject({ removed: 1, budgetUsed: true });
        expect(await sweepHistory(pool)).toEqual({ batches: 101, removed: 101, cleared: 101, receipts: 0, budgetUsed: false });
        expect(await historyBacklog(pool)).toEqual({ sources: 0, requests: 0, oldestReleaseAt: null });
    }, 15_000);

    it("expires an old complete receipt group even if the next source consumes the sweep", async () => {
        const s = randomUUID();
        await pool.query("INSERT INTO pma_platform.session_fencing(session_id,retired_at) VALUES ($1,now())", [s]);
        await pool.query(`
            INSERT INTO pma_platform.history_edits(request_id,root_session_id,session_id,epoch,next_seq,finished_at,gc_sources)
            VALUES (gen_random_uuid(),$1,$1,1,1,now(),ARRAY[$1]::uuid[]),
                   (gen_random_uuid(),$1,$1,1,1,now()-interval '8 days','{}')`, [s]);
        await pool.query(`INSERT INTO pi_durable.entries(session_id,id,conversation_id,commit_seq,record)
            SELECT $1,i,1,i,'{}' FROM generate_series(2,2000) i`, [s]);
        expect(await sweepHistory(pool, 2)).toEqual({
            removed: 512, receipts: 1, cleared: 0, batches: 2, budgetUsed: true,
        });
        expect(await historyGcPlan(pool)).toEqual({ sources: 1, requests: 0 });
    });

    it("pages a shared source, skips a busy page and charges each cleared marker", async () => {
        const [a,b] = [randomUUID(),randomUUID()];
        await pool.query("INSERT INTO pma_platform.session_fencing(session_id,retired_at) VALUES ($1,now()),($2,now())", [a,b]);
        await pool.query(`
            INSERT INTO pma_platform.history_edits(request_id,root_session_id,session_id,epoch,next_seq,finished_at,gc_sources)
            SELECT gen_random_uuid(),s,s,1,1,now(),ARRAY[s] FROM (
              SELECT $1::uuid s FROM generate_series(1,1025)
            ) releases`, [a]);
        await pool.query(`
            INSERT INTO pma_platform.history_edits(request_id,root_session_id,session_id,epoch,next_seq,finished_at,gc_sources)
            VALUES(gen_random_uuid(),$1,$1,1,1,now()+interval '1s',ARRAY[$1]::uuid[])`, [b]);
        const lock = await pool.connect();
        try {
            await lock.query("BEGIN");
            await lock.query(fenceLock, [a]);
            expect(await sweepHistory(pool)).toMatchObject({ batches: 1, removed: 0, cleared: 1 });
        } finally {
            await lock.query("ROLLBACK");
            lock.release();
        }
        expect(await sweepHistory(pool, 1)).toMatchObject({ batches: 1, cleared: 512, budgetUsed: true });
        const rest = await pool.query("SELECT FROM pma_platform.history_edits WHERE cardinality(gc_sources)>0");
        expect(rest.rowCount).toBe(513);
        expect(await sweepHistory(pool)).toMatchObject({ batches: 2, cleared: 513, budgetUsed: false });
        expect((await historyBacklog(pool)).sources).toBe(0);
    });

    it("rotates history batches across large and small sources, skipping busy rows and wrapping", async () => {
        const ids = [randomUUID(), randomUUID(), randomUUID()].sort();
        const [large, locked, small] = ids;
        await pool.query(`INSERT INTO pma_platform.session_fencing(session_id, retired_at)
            SELECT unnest($1::uuid[]), now()`, [ids]);
        await pool.query(`INSERT INTO pma_platform.history_edits
            (request_id, root_session_id, session_id, epoch, next_seq, finished_at, gc_sources)
            SELECT gen_random_uuid(), s, s, 1, 1, now(), ARRAY[s] FROM unnest($1::uuid[]) s`, [ids]);
        await pool.query(`INSERT INTO pi_durable.entries(session_id,id,conversation_id,commit_seq,record)
            SELECT s,i,1,i,'{}' FROM unnest($1::uuid[]) s,
                generate_series(1,CASE WHEN s=$2 THEN 2000 ELSE 1 END) i`, [ids, large]);
        const cursor = { after: small };
        const step = () => collectHistory(pool, 512, cursor);
        const blocker = await pool.connect();
        try {
            await blocker.query("BEGIN");
            await blocker.query(fenceLock, [locked]);
            expect((await step()).removed).toBe(512);
            expect(cursor.after).toBe(large);
            expect((await step()).removed).toBe(1);
            expect(cursor.after).toBe(small);
            expect((await step()).removed).toBe(512);
            expect(cursor.after).toBe(large);
        } finally {
            await blocker.query("ROLLBACK");
            blocker.release();
        }
        expect((await step()).removed).toBe(1);
        expect(cursor.after).toBe(locked);
        expect(await historyGcPlan(pool)).toEqual({ sources: 1, requests: 0 });
        // Restarting the job discards the cursor, not the remaining work.
        expect(await sweepHistory(pool, 0)).toEqual({ removed: 0, cleared: 0, receipts: 0, batches: 0, budgetUsed: false });
        expect(await sweepHistory(pool, 1)).toEqual({ removed: 512, cleared: 0, receipts: 0, batches: 1, budgetUsed: true });
        expect(await sweepHistory(pool, 3)).toEqual({ removed: 464, cleared: 1, receipts: 0, batches: 1, budgetUsed: false });
        expect(await historyGcPlan(pool)).toEqual({ sources: 0, requests: 0 });
    });

    it("protects both ends of fragmented gaps during concurrent forks and only merges after final release", async () => {
        const source = randomUUID(), first = randomUUID(), second = randomUUID();
        await turns.configure(address(source), config);
        const append = async (lo: number, hi: number) => {
            await pool.query(`INSERT INTO pi_durable.sessions(session_id,next_id) VALUES($1,$2)
                ON CONFLICT(session_id) DO UPDATE SET next_id=excluded.next_id`, [source, hi + 1]);
            await pool.query(`INSERT INTO pi_durable.entries(session_id,id,conversation_id,commit_seq,record)
                SELECT $1,i,1,i,'{"model":[{"role":"assistant","content":[],"stopReason":"stop"}]}'
                FROM generate_series($2::int,$3::int) i`, [source, lo, hi]);
        };
        const cut = async (through: EntryId) => changeHistory(pool, source, {
            kind: "prune", through, requestId: randomUUID(), version: await version(source),
        });
        const ranges = async () => (await pool.query(`SELECT spans::text FROM pma_platform.history_links
            WHERE session_id=$1 AND source_session_id=$1`, [source])).rows[0].spans;
        const merge = () => pool.query(`UPDATE pma_platform.history_links SET spans=int8multirange(range_merge(spans))
            WHERE session_id=$1 AND source_session_id=$1`, [source]);
        await append(2, 16);
        await forkSession(pool, source, 8 as EntryId, first, config);
        await cut(4 as EntryId);
        await append(17, 24);
        const db = await pool.connect();
        try {
            await db.query("BEGIN");
            await forkInTransaction(db, source, 24 as EntryId, second, config);
            expect((await collectHistory(pool)).processed).toBe(false);
            await db.query("COMMIT");
        } catch (error) {
            await db.query("ROLLBACK");
            throw error;
        } finally {
            db.release();
        }
        await cut(19 as EntryId);
        await append(25, 26);
        await collect();
        const partial = "{[1,5),[17,20),[25,)}";
        expect(await ranges()).toBe(partial);
        await expect(merge()).rejects.toMatchObject({ code: "23503" });
        await change(first, "delete");
        await collect();
        expect(await ranges()).toBe(partial);
        await expect(merge()).rejects.toMatchObject({ code: "23503" });
        expect((await pool.query("SELECT FROM pi_durable.entries WHERE session_id=$1 AND id IN (20,24)", [source])).rowCount).toBe(2);
        await change(second, "delete");
        await collect();
        expect(await ranges()).toBe("{[1,)}");
        expect((await pool.query("SELECT id::int FROM pi_durable.entries WHERE session_id=$1 ORDER BY id", [source]))
            .rows.map(r => r.id)).toEqual([2,3,4,17,18,19,25,26]);
    });

    it("collects each new suffix without expiring prior prune retries", async () => {
        const { create, open } = setup(false);
        const id = randomUUID();
        const answer = async (text: string) => {
            const h = await open(id);
            try {
                h.faux.setResponses([msg(text)]);
                await h.start();
                return (await h.root.entries({}, 1, undefined, ctx)).items[0].id;
            } finally {
                await h.harness.close(ctx);
            }
        };
        await create(id, "start");
        const through = await answer("keep");
        const retained = () => pool.query("SELECT id FROM pi_durable.entries WHERE session_id=$1 ORDER BY id", [id]);
        const prefix = (await retained()).rows;
        const edits = [];
        for (const text of ["first", "second", "third"]) {
            await mail.accept(address(id), user(text));
            expect(await answer(text)).toBeGreaterThan(through);
            const edit = { kind: "prune" as const, through, requestId: randomUUID(), version: await version(id) };
            edits.push(edit);
            await changeHistory(pool, id, edit);
            await collect();
            expect((await retained()).rows).toEqual(prefix);
            expect(await historyGcPlan(pool)).toEqual({ sources: 0, requests: 0 });
        }
        const current = await version(id);
        for (const edit of edits) expect((await changeHistory(pool, id, edit)).state).toBe("completed");
        expect(await version(id)).toBe(current);
    });

    it.each(["steer", "followUp"])("retains the actual sender of %s mail through a fork and GC", async (mode) => {
        const { create, open, flush, writer } = setup(true);
        const id = randomUUID(), forkId = randomUUID();
        const name = "审查员";
        await create(id, "delegate");
        const parent = await open(id);
        parent.faux.setResponses([delegate(name, "fresh"), msg("ok")]);
        await parent.start();
        await parent.harness.close(ctx);
        await flush();
        const [child] = await listAgents(pool, id);
        const header = `Message from agent ${child.sessionId} ("/${name}")\n`;
        const spoof = await mail.accept(address(id), user(header + "copied by a user"));
        const helper = await open(child.sessionId);
        helper.faux.setResponses([
            msg(send("parent", "review done", mode), { stopReason: "toolUse" }),
            msg("private answer"),
        ]);
        await helper.start();
        const assignment = (await helper.root.entries({}, 30, undefined, ctx)).items.find(PlatformMailEntry.is);
        await helper.harness.close(ctx);
        await flush();
        expect(assignment).toMatchObject({
            data: { source: "agent", senderId: id, senderName: "main" },
            model: [{ role: "user", content: [
                { type: "text", text: expect.stringContaining('"main"') },
                { type: "text", text: "assignment " + name },
            ] }],
        });
        await mail.accept(address(id), { ...user("human steer"), mode: "steer" });
        const receiver = await open(id);
        let request;
        receiver.faux.setResponses([
            mode === "steer" ? msg(call("echo", { text: "tool" }), { stopReason: "toolUse" }) : msg("first answer"),
            ({ messages }) => {
                request = messages.filter(m => m.role === "user").slice(-2);
                return msg("final answer");
            },
        ]);
        await receiver.start();
        await receiver.delivery.deliverReserved(ctx);
        await receiver.harness.waitForIdle(ctx);
        const entries = (await receiver.root.entries({}, 50, undefined, ctx)).items;
        await receiver.harness.close(ctx);
        await flush();
        const expected = [{ type: "text", text: header }, { type: "text", text: "review done" }];
        expect(request).toMatchObject([{ content: expected }, { content: "human steer" }]);
        const original = entries.filter(PlatformMailEntry.is);
        const delivered = await letters(id);
        expect(original.map(e => e.data.messageId)).toEqual(delivered.map(m => m.id).reverse());
        expect(original.filter(e => e.data.source === "agent")).toMatchObject([{
            data: { source: "agent", senderId: child.sessionId, senderName: "/" + name },
            model: [{ role: "user", content: expected }],
        }]);
        const spoofId = (await mail.status(address(id), spoof.id))!.entryId;
        expect(entries.find(e => e.id === spoofId)).toMatchObject({
            kind: "pma.mail", data: { source: "user", senderId: "u", messageId: spoof.id },
        });
        await forkSession(pool, id, entries[0].id, forkId, config);
        await change(id, "delete");
        for (const fence of await pendingKafkaFences(pool, 20, writer.topic)) await writer.publish(fence);
        await flush();
        await collect();
        expect(await letters(id)).toEqual([]);
        expect((await pool.query("SELECT FROM pma_platform.agent_links WHERE root_session_id=$1", [id])).rowCount).toBe(0);
        await mail.accept(address(forkId), user("continue"));
        const fork = await open(forkId);
        try {
            const inherited = (await fork.root.entries({}, 50, undefined, ctx)).items;
            const shared = original.map(({ byTaskId: _task, ...entry }) => entry);
            expect(inherited.filter(PlatformMailEntry.is)).toEqual(shared);
        } finally {
            await fork.harness.close(ctx);
        }
    });

    it("keeps only referenced original Entries across a cut, two deleted ancestors and bounded GC", async () => {
        const { create, open } = setup(false);
        const source = randomUUID(),
            old = randomUUID(),
            mid = randomUUID(),
            end = randomUUID();
        async function respond(id: string, answer: string, prior?: string[]) {
            const a = await open(id);
            try {
                if (prior) {
                    const view = await a.root.context(ctx);
                    const answers = view.messages.flatMap((m) =>
                        m.role === "assistant" && m.content[0].type === "text" ? [m.content[0].text] : [],
                    );
                    expect(answers).toEqual(prior);
                    const forward: number[] = [];
                    for (let cursor; ; ) {
                        const page = await a.root.entries({ order: "ascending" }, 2, cursor, ctx);
                        forward.push(...page.items.map((e) => e.id));
                        if (!page.next) break;
                        cursor = page.next;
                    }
                    expect(forward).toEqual(
                        (await a.root.entries({}, 100, undefined, ctx)).items.map((e) => e.id).reverse(),
                    );
                }
                a.faux.setResponses([msg(answer)]);
                await a.start();
                return (await a.root.entries({}, 1, undefined, ctx)).items[0].id;
            } finally {
                await a.harness.close(ctx);
            }
        }
        await create(source, "Q1");
        const first = await respond(source, "A");
        const removedMail = user("Q2");
        await mail.accept(address(source), removedMail);
        const second = await respond(source, "B");
        await forkSession(pool, source, second, old, config);
        await changeHistory(pool, source, {
            kind: "prune",
            through: first,
            version: await version(source),
            requestId: randomUUID(),
        });
        expect(await historyGcPlan(pool)).toEqual({ sources: 1, requests: 0 });
        await collect();
        expect(await historyGcPlan(pool)).toEqual({ sources: 0, requests: 0 });
        const has = async (entry: number) =>
            (await pool.query("SELECT FROM pi_durable.entries WHERE session_id=$1 AND id=$2", [source, entry]))
                .rowCount;
        expect(await has(second)).toBe(1);
        await mail.accept(address(source), user("Q3"));
        const third = await respond(source, "C", ["A"]);
        await forkSession(pool, source, third, mid, config);
        await mail.accept(address(mid), user("Q4"));
        const fourth = await respond(mid, "D", ["A", "C"]);
        await forkSession(pool, mid, fourth, end, config);
        await change(source, "delete");
        await change(mid, "delete");
        await collect();
        expect(
            (await pool.query("SELECT FROM pi_durable.sessions WHERE session_id IN ($1,$2)", [source, mid])).rowCount,
        ).toBe(0);
        await mail.accept(address(old), user("old"));
        await respond(old, "X", ["A", "B"]);
        await change(old, "delete");
        await collect();
        expect(await has(second)).toBe(0);
        expect(await has(first)).toBe(1);
        await mail.accept(address(end), user("continue"));
        await respond(end, "E", ["A", "C", "D"]);
        await changeHistory(pool, end, {
            kind: "prune",
            through: first,
            version: await version(end),
            requestId: randomUUID(),
        });
        await collect();
        expect(await has(third)).toBe(0);
        await mail.accept(address(end), user("after"));
        await respond(end, "F", ["A"]);
        await change(end, "delete");
        await collect();
        expect((await pool.query("SELECT FROM pi_durable.entries")).rowCount).toBe(0);
        expect(await historyGcPlan(pool)).toEqual({ sources: 0, requests: 0 });
        await expect(mail.accept(address(source), removedMail)).rejects.toThrow("retired");
    });

    it("never resurrects cleared mail and shrinks empty gaps without recycling Pi IDs", async () => {
        const { create, open } = setup(false);
        const s = randomUUID();
        await create(s, "Q");
        const first = await open(s);
        first.faux.setResponses([msg("A")]);
        await first.start();
        const through = (await first.root.entries({}, 1, undefined, ctx)).items[0].id;
        await first.harness.close(ctx);
        const previous = user("remove");
        const accepted = await mail.accept(address(s), previous);
        const second = await open(s);
        second.faux.setResponses([msg("B")]);
        await second.start();
        const removed = (await second.root.entries({}, 1, undefined, ctx)).items[0].id;
        await second.harness.close(ctx);
        await changeHistory(pool, s, { kind: "prune", through, requestId: randomUUID(), version: await version(s) });
        await collect();
        expect(
            (await pool.query("SELECT spans::text FROM pma_platform.history_links WHERE session_id=$1", [s])).rows,
        ).toEqual([{ spans: "{[1,)}" }]);
        expect(await mail.status(address(s), accepted.id)).toBeUndefined();
        expect(await mail.pendingUser(address(s), "u")).toEqual([]);
        await expect(mail.accept(address(s), previous)).rejects.toThrow("removed");
        expect(await turns.active(s)).toBeUndefined();
        await mail.accept(address(s), user("another request"));
        const last = await open(s);
        last.faux.setResponses([msg("new")]);
        await last.start();
        expect((await last.root.entries({}, 1, undefined, ctx)).items[0].id).toBeGreaterThan(removed);
        await last.harness.close(ctx);
    });

    it("cuts a cold fork across a compaction before its first Turn without touching the source", async () => {
        const { create, open } = setup(false);
        const id = randomUUID(),
            fork = randomUUID();
        const seed = await openHarness(await PostgresStorage.open(pool, id));
        seed.faux.setResponses([msg("early answer"), msg("remove this answer"), msg("old summary")]);
        for (const content of ["early ".repeat(120), "remove this ".repeat(120)]) {
            await seed.root.submit({ type: "input", content }, ctx);
            await seed.root.waitForIdle(ctx);
        }
        const through = (await seed.root.entries({ order: "ascending" }, 100, undefined, ctx)).items.find(
            (e) => e.kind === "pi.assistant",
        )!.id;
        await seed.harness.waitForTask(await seed.root.compact("compress", ctx), ctx);
        await seed.harness.close(ctx);
        await create(id, "after compact");
        const parent = await open(id);
        parent.faux.setResponses([msg("after answer")]);
        await parent.start();
        const tail = (await parent.root.entries({}, 1, undefined, ctx)).items[0];
        expect((await parent.root.context(ctx)).head?.kind).toBe("pi.compaction");
        await parent.harness.close(ctx);
        await forkSession(pool, id, tail.id, fork, config);
        await changeHistory(pool, fork, {
            kind: "prune",
            through,
            requestId: randomUUID(),
            version: await version(fork),
        });
        expect((await pool.query("SELECT FROM pma_platform.turns WHERE session_id=$1", [fork])).rowCount).toBe(0);
        await collect();
        await mail.accept(address(fork), user("start"));
        const child = await open(fork);
        const history = await child.root.context(ctx);
        expect(history.head).toBeUndefined();
        expect(JSON.stringify(history.messages)).toContain("early answer");
        expect(JSON.stringify(history.messages)).not.toMatch(/remove this|old summary|after compact/);
        child.faux.setResponses([msg("ok")]);
        await child.start();
        await child.harness.close(ctx);
        await mail.accept(address(id), user("source"));
        const again = await open(id);
        expect(JSON.stringify((await again.root.context(ctx)).messages)).toContain("old summary");
        await again.harness.close(ctx);
    });

    it("aborts an edit if the prefix advances before its reserved fence", async () => {
        const { create, open, writer, flush } = setup(true);
        const id = randomUUID();
        await create(id, "input");
        const first = await open(id);
        first.faux.setResponses([msg("A")]);
        await first.start();
        await first.harness.close(ctx);
        await flush();
        const request = await change(id, "delete");
        const state = (await pool.query("SELECT next_seq,next_id FROM pi_durable.sessions WHERE session_id=$1", [id]))
            .rows[0];
        await writer.publish({
            kind: "commit",
            sessionId: id,
            epoch: "1",
            seq: Number(state.next_seq) as Seq,
            nextId: Number(state.next_id),
            writes: [],
        });
        await writer.publish((await pendingKafkaFences(pool, 1, writer.topic))[0]);
        await flush();
        expect((await historyChangeStatus(pool, id, request.requestId))?.state).toBe("stale");
        expect(await collectHistory(pool)).toEqual({ processed: false, removed: 0, cleared: 0, receipts: 0 });
        expect(await historyVersion(pool, id)).toBeDefined();
        await mail.accept(address(id), user("still here"));
        expect((await turns.active(id))?.state).toBe("queued");
    });

    it("retires the exact creation subtree, reserves the removed name and leaves manual forks alone", async () => {
        const { create, open } = setup(false);
        const root = randomUUID(),
            manual = randomUUID();
        async function answer(id: string, responses: ReturnType<typeof msg>[]) {
            const a = await open(id);
            a.faux.setResponses(responses);
            await a.start();
            const end = (await a.root.entries({}, 1, undefined, ctx)).items[0].id;
            await a.harness.close(ctx);
            return end;
        }
        const named = async (name: string) => (await listAgents(pool, root)).find((a) => a.name === name)!.sessionId;
        await create(root, "one");
        const cut = await answer(root, [delegate("early"), msg("A")]);
        await answer(await named("early"), [msg("early report")]);
        await mail.accept(address(root), user("two"));
        await answer(root, [delegate("later", "fresh"), msg("B")]);
        const later = await named("later");
        const point = await answer(later, [delegate("young"), msg("report")]);
        const young = await named("young");
        await forkSession(pool, later, point, manual, config);
        const request = { kind: "prune" as const, through: cut, version: await version(root), requestId: randomUUID() };
        await expect(changeHistory(pool, root, request)).rejects.toThrow("idle");
        await answer(young, [msg("C")]);
        expect(await changeHistory(pool, root, request)).toMatchObject({ sessions: 3, state: "completed" });
        await collect();
        expect(await changeHistory(pool, root, request)).toMatchObject({ sessions: 3, state: "completed" });
        await pool.query("UPDATE pma_platform.history_edits SET finished_at=now()-interval '8 days'");
        expect(await collectHistory(pool)).toEqual({ processed: false, removed: 0, cleared: 0, receipts: 3 });
        expect(await historyChangeStatus(pool, root, request.requestId)).toBeUndefined();
        expect((await listAgents(pool, root)).map((a) => a.name)).toEqual(["early"]);
        expect(await listAgents(pool, later)).toEqual([]);
        await expect(mail.accept(address(young), user("late"))).rejects.toThrow("retired");
        await mail.accept(address(root), user("new request"));
        await answer(root, [delegate("later", "fresh"),
            msg(send("/later/young", "late"), { stopReason: "toolUse" }), msg("done")]);
        expect((await sqlErrors(pool, root)).some(t => t.includes("recipient is unavailable"))).toBe(true);
        expect((await sqlErrors(pool,root)).some(t=>t.includes("already in use"))).toBe(true);
        expect((await letters(root)).some(m=>m.source==="system")).toBe(false);
        if (await turns.active(root)) await answer(root, [msg("settled")]);
        await change(root, "delete");
        await collect();
        await mail.accept(address(manual), user("read old fork"));
        const h = await open(manual);
        expect(JSON.stringify((await h.root.context(ctx)).messages)).toContain("report");
        await h.harness.close(ctx);
    });

    it.skipIf(!process.env.PMA_TEST_KAFKA_BROKERS)(
        "replays the history fence after a failed settlement against Kafka",
        async () => {
            const brokers = process.env.PMA_TEST_KAFKA_BROKERS!;
            const topic = "pma-history-" + randomUUID();
            const admin = new KafkaJS.Kafka({ kafkaJS: { brokers: brokers.split(",") } }).admin();
            const abort = new AbortController();
            const deadline = AbortSignal.timeout(35000);
            await admin.connect();
            await admin.createTopics({
                topics: [
                    {
                        topic,
                        numPartitions: 3,
                        replicationFactor: 3,
                        configEntries: [
                            { name: "min.insync.replicas", value: "2" },
                            { name: "retention.ms", value: "-1" },
                            { name: "retention.bytes", value: "-1" },
                        ],
                    },
                ],
            });
            const writer = await connectKafkaWriter(brokers, topic);
            const errors: unknown[] = [];
            const running = runKafkaProjector({
                pool,
                topic,
                brokers,
                signal: abort.signal,
                onError: (e) => errors.push(e),
            });
            const publisher = startFencePublisher({ pool, kafka: writer, refreshMs: 150 });
            const id = randomUUID();
            const leases = new SessionLeases(pool, 60000, undefined, topic);
            async function step(input: string, output: string) {
                await mail.accept(address(id), user(input));
                const [lease] = await leases.claimBatch(1, [], id);
                const storage = await KafkaSessionStorage.open(pool, writer, lease, deadline);
                let harness: Harness;
                const delivery = createPlatformMailDelivery(mail, id, () => harness, lease);
                const opened = await openHarness(storage, { extensions: [delivery.extension] });
                harness = opened.harness;
                harness.observeCommits({ advance: delivery.observe, end() {} });
                try {
                    opened.faux.setResponses([msg(output)]);
                    await delivery.start(ctx, false);
                    harness.resume();
                    await harness.waitForIdle(ctx);
                    await storage.waitUntilProjected(deadline);
                    return (await opened.root.entries({}, 100, undefined, ctx)).items;
                } finally {
                    await harness.close(ctx);
                }
            }
            try {
                await turns.configure(address(id), config);
                const first = (await step("first", "A"))[0];
                const discarded = (await step("discarded", "B"))[0];
                await pool.query(`
                CREATE SEQUENCE reject_once;
                CREATE FUNCTION reject_once() RETURNS trigger LANGUAGE plpgsql AS $$
                BEGIN
                    IF nextval('reject_once')=1 THEN RAISE EXCEPTION 'test interrupt settlement'; END IF;
                    RETURN NEW;
                END $$;
                CREATE TRIGGER reject_once BEFORE UPDATE OF finished_at ON pma_platform.history_edits
                    FOR EACH ROW EXECUTE FUNCTION reject_once();
            `);
                const cut = {
                    version: await version(id),
                    requestId: randomUUID(),
                    kind: "prune" as const,
                    through: first.id,
                };
                expect((await changeHistory(pool, id, cut)).state).toBe("pending");
                await expect
                    .poll(() => historyChangeStatus(pool, id, cut.requestId), { timeout: 20000 })
                    .toMatchObject({ state: "completed" });
                expect(errors).toContainEqual(expect.objectContaining({
                    message: expect.stringMatching(/partition \d+, offsets \d+\.\.\d+, SQLSTATE P0001/),
                }));
                await collect();
                const discardedRow = () =>
                    pool.query("SELECT FROM pi_durable.entries WHERE session_id=$1 AND id=$2", [id, discarded.id]);
                expect((await discardedRow()).rowCount).toBe(0);
                expect((await changeHistory(pool, id, cut)).state).toBe("completed");
                const late = await writer.publish({
                    kind: "commit",
                    sessionId: id,
                    epoch: "1",
                    seq: 1 as Seq,
                    nextId: 2,
                    writes: [{ type: "entry", value: discarded }],
                });
                await waitForProjection(pool, topic, late, deadline);
                expect((await discardedRow()).rowCount).toBe(0);
                const visible = JSON.stringify(await step("again", "C"));
                expect(visible).not.toContain("discarded");
                expect(visible).toContain('"text":"A"');
                expect(visible).toContain('"text":"C"');
            } finally {
                await publisher.close();
                abort.abort();
                await running;
                await writer.disconnect();
                await admin.deleteTopics({ topics: [topic] });
                await admin.disconnect();
            }
        },
        50000,
    );
});
