import { randomUUID } from "node:crypto";
import { once } from "node:events";
import { createModels } from "@earendil-works/pi-ai/models";
import { fauxAssistantMessage, fauxProvider, fauxToolCall } from "@earendil-works/pi-ai/providers/faux";
import { Pool } from "pg";
import { afterEach, beforeEach, describe, expect, it } from "vitest";
import { WebSocketServer, type WebSocket } from "ws";
import { startFencePublisher } from "../src/fence-publisher.ts";
import { executeNextCommand, migratePostgres, PlatformMailbox, PlatformTurns, SessionLeases, startSessionWorker } from "../src/index.ts";
import { inTransaction } from "../src/postgres.ts";

const connectionString = process.env.PMA_TEST_DATABASE_URL;
const agent = { model: { provider: "faux", modelId: "faux-1" } };

describe.skipIf(!connectionString)("Turn progress", () => {
    let admin: Pool, pool: Pool, database: string;
    beforeEach(async () => {
        admin = new Pool({ connectionString });
        database = "turn_" + randomUUID().replaceAll("-", "");
        await admin.query("CREATE DATABASE " + database);
        const url = new URL(connectionString!);
        url.pathname = "/" + database;
        pool = new Pool({ connectionString: url.href });
        await migratePostgres(pool);
    });
    afterEach(async () => {
        await pool.end();
        await admin.query("DROP DATABASE " + database);
        await admin.end();
    });

    it.each([
        ["subagent", { context: "fresh", name: "kid", task: "test" }, true],
        ["send_message", { target: "absent", mode: "steer", message: "test" }, true],
        ["schedule", { action: "create", after: "2h", name: "check", message: "test" }, true],
        ["schedule", { action: "create", after: "2h", name: "check", message: "test" }, false],
    ] as const)("settles Stop while waiting for %s %#", async (name, args, saved) => {
        const sessionId = randomUUID();
        const turns = new PlatformTurns(pool);
        await turns.configure({ sessionId }, agent);
        await new PlatformMailbox(pool).accept({ sessionId }, {
            source: "user", senderId: "user", requestKey: "first", mode: "followUp", content: "go",
        });
        const turn = (await turns.active(sessionId))!;
        const models = createModels(), faux = fauxProvider({ tokensPerSecond: 100000 });
        models.setProvider(faux.provider);
        faux.setResponses([fauxAssistantMessage(fauxToolCall(name, args), { stopReason: "toolUse" })]);
        // Hold the reply hint to make Stop win after the command transaction.
        const server = new WebSocketServer({ host: "127.0.0.1", port: 0 });
        await once(server, "listening");
        const address = server.address();
        if (!address || typeof address === "string") throw Error("Missing scheduler port");
        const joined = once(server, "connection");
        const errors: unknown[] = [];
        const worker = startSessionWorker({
            pool, models, agent, secret: "test", maxSessions: 1, leaseMs: 30000,
            schedulerUrl: "ws://127.0.0.1:" + address.port + "/worker", onError: e => errors.push(e),
        });
        try {
            const [peer] = await joined as [WebSocket];
            await once(peer, "message");
            peer.send("wake");
            expect(String((await once(peer, "message"))[0])).toBe("claimed:1:" + sessionId + "@1");
            peer.send("registered:1");
            await expect.poll(async () => (await pool.query(`
                SELECT FROM pma_platform.tool_operations o JOIN pi_durable.tasks t
                ON (t.session_id,t.id)=(o.session_id,o.task_id)
                WHERE o.session_id=$1 AND o.state='pending' AND t.status='sleeping'
            `, [sessionId])).rowCount, { timeout: 5000 }).toBe(1);
            let expected = "Stopped waiting. Outcome unknown.";
            if (saved) {
                expect(await executeNextCommand(pool)).toBe(true);
                expected = (await pool.query(
                    "SELECT (content->>'result')::json->>'text' AS text FROM pma_platform.tool_operations"
                )).rows[0].text;
            }
            expect(await turns.requestStop(sessionId, turn.id)).toBe("requested");
            peer.send("stop:" + sessionId + ":" + turn.id);
            await expect.poll(() => worker.activeSessions, { timeout: 5000 }).toBe(0);
            expect(await turns.active(sessionId)).toBeUndefined();
            const results = await pool.query(`
                SELECT record::json#>>'{model,0,content,0,text}' AS text FROM pi_durable.entries
                WHERE session_id=$1 AND record::json->>'kind'='pi.tool-result'
            `, [sessionId]);
            expect(results.rows).toEqual([{ text: expected }]);
            if (!saved) expect(await executeNextCommand(pool)).toBe(true);
            if (name === "schedule") expect((await pool.query("SELECT FROM pma_platform.schedules")).rowCount).toBe(1);
            expect((await pool.query("SELECT FROM pma_platform.tool_operations")).rowCount).toBe(0);
            expect(errors).toEqual([]);
        } finally {
            await worker.stop(1000);
            await new Promise<void>(resolve => server.close(() => resolve()));
        }
    }, 15000);

    it("publishes a whole expiry burst even when deadlines and Session IDs sort in opposite orders", async () => {
        await pool.query(`
            INSERT INTO pma_platform.session_fencing(session_id,epoch,storage_binding)
                SELECT gen_random_uuid(),7,'kafka:test' FROM generate_series(1,300);
            INSERT INTO pma_platform.turns(id,session_id,state,lease_id,lease_until)
                SELECT gen_random_uuid(),session_id,'running',gen_random_uuid(),
                       now()-row_number() OVER (ORDER BY session_id)*interval '1 second'
                FROM pma_platform.session_fencing
        `);
        const published = new Set<string>(), errors: unknown[] = [];
        const publisher = startFencePublisher({
            pool, refreshMs: 60000, onError: e => errors.push(e),
            kafka: { topic: "test", async publish(record) {
                published.add(record.sessionId);
                return { partition: 0, offset: 0n };
            } },
        });
        try {
            await expect.poll(() => published.size, { timeout: 3000 }).toBe(300);
            expect(errors).toEqual([]);
        } finally {
            await publisher.close();
        }
    });

    it("skips the Session write lock only at an empty yield with a live lease", async () => {
        const sessionId = randomUUID();
        const target = { sessionId };
        const mail = new PlatformMailbox(pool);
        const draft = { source: "user", senderId: "user", requestKey: "first", mode: "followUp", content: "go" } as const;
        await new PlatformTurns(pool).configure(target, agent);
        await mail.accept(target, draft);
        const [lease] = await new SessionLeases(pool, 30000).claimBatch(1);
        await mail.reserveSession(sessionId, lease, false);
        const reserve = () => inTransaction(pool, "write", async db => {
            await db.query("SET LOCAL lock_timeout='200ms'");
            return (await db.query("SELECT FROM pma_platform.reserve_mail($1,'yield',$2)",
                [sessionId, lease.leaseId])).rowCount;
        });
        const locked = (check: () => Promise<void>) => inTransaction(pool, "write", async db => {
            await db.query("SELECT FROM pma_platform.session_fencing WHERE session_id=$1 FOR UPDATE", [sessionId]);
            await check();
        });
        await locked(async () => { expect(await reserve()).toBe(0); });
        await expect(mail.reserveBatch(target, "yield", { ...lease, leaseId: randomUUID() })).rejects.toThrow("lease");
        const pending = await mail.accept(target, { ...draft, requestKey: "next" });
        await locked(async () => { await expect(reserve()).rejects.toMatchObject({ code: "55P03" }); });
        expect((await mail.reserveBatch(target, "yield", lease)).map(m => m.id)).toEqual([pending.id]);
    });
});
