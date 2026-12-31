import { randomUUID as id } from "node:crypto";
import { getEventListeners } from "node:events";
import { mkdtemp, readFile, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { Pool } from "pg";
import type { TaskId } from "@earendil-works/pi-durable";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { provisionUser } from "../src/authentication.ts";
import { migratePostgres } from "../src/postgres.ts";
import { SessionLeases, type TurnClaim } from "../src/session-leases.ts";
import { TenantControl } from "../src/tenant-control.ts";
import { commandHash } from "../src/tool-executor.ts";
import { workspaceChannel, type Preparation } from "../src/sandbox-protocol.ts";
import { sandboxClient, startSandboxService } from "../src/sandbox-service.ts";
import type { SandboxProvider } from "../src/sandbox-provider.ts";
import { WorkspaceStorage, type Volume } from "../src/workspace-storage.ts";

function gate() {
    let open!: () => void;
    const wait = new Promise<void>(resolve => { open = resolve; });
    return { wait, open };
}

it("aborts one waiter without cancelling the shared request or spending its number", async () => {
    const lease = { sessionId: id(), leaseId: id(), epoch: "1" };
    const route = { backend: "test", boot: id(), allocation: id() };
    const first = id(), second = id(), response = gate();
    const prepare = vi.fn(async (): Promise<Preparation> => {
        await response.wait;
        return { decision: "ready", route, numbers: [first, second] };
    });
    const channel = workspaceChannel({ prepare, async execute() { throw Error("Unexpected send"); } });
    const stop = new AbortController(), live = new AbortController();
    const take = (signal: AbortSignal) => channel.take(lease, signal, 5000, () => true);
    const cancelled = take(stop.signal);
    const other = take(live.signal);
    stop.abort();
    await expect(cancelled).rejects.toBe(stop.signal.reason);
    response.open();
    expect(await other).toEqual({ route, id: second });
    expect(await take(live.signal)).toEqual({ route, id: first });
    expect(prepare).toHaveBeenCalledTimes(1);
    for (const { signal } of [stop, live]) expect(getEventListeners(signal, "abort")).toHaveLength(0);
});

it("shares the retry delay across tools on one lease", async () => {
    const lease = { sessionId: id(), leaseId: id(), epoch: "1" };
    const route = { backend: "test", boot: id(), allocation: id() };
    const prepare = vi.fn<() => Promise<Preparation>>()
        .mockResolvedValueOnce({ decision: "preparing" })
        .mockResolvedValueOnce({ decision: "ready", route, numbers: [id(), id()] });
    const channel = workspaceChannel({ prepare, async execute() { throw Error("Unexpected send"); } });
    let checks = 0;
    await channel.take(lease, undefined, 5000, () => ++checks === 1);
    const tickets = [1, 2].map(() => channel.take(lease, undefined, 5000, () => true));
    expect(prepare).toHaveBeenCalledTimes(1);
    expect(await Promise.all(tickets)).toMatchObject([{ route }, { route }]);
    expect(prepare).toHaveBeenCalledTimes(2);
});

const url = process.env.PMA_TEST_DATABASE_URL;
describe.skipIf(!url)("sandbox connection budget", () => {
    let admin: Pool, control: Pool, pool: Pool, db: string, root: string;
    let storage: WorkspaceStorage, provider: SandboxProvider;
    let server: Awaited<ReturnType<typeof startSandboxService>>, client: ReturnType<typeof sandboxClient>;
    let closing: Promise<void> | undefined;
    let workspace: () => Promise<string>, start: (workspaceId: string) => Promise<TurnClaim>;
    beforeEach(async () => {
        db = "budget_" + id().replaceAll("-", "");
        admin = new Pool({ connectionString: url });
        await admin.query("CREATE DATABASE " + db);
        const target = new URL(url!);
        target.pathname = "/" + db;
        control = new Pool({ connectionString: target.href });
        pool = new Pool({ connectionString: target.href, max: 10, connectionTimeoutMillis: 1000 });
        await migratePostgres(control);
        const { userId } = await provisionUser(
            { pool: control, secret: id(), origin: "https://test.invalid" },
            { username: "tester", password: id() },
        );
        const { rows: [actor] } = await control.query(
            'SELECT tenant_id AS "tenantId", user_id AS "userId" FROM pma_platform.tenant_members WHERE user_id=$1', [userId],
        );
        const api = new TenantControl(control, { agent: { model: { provider: "fake", modelId: "test" } } });
        workspace = async () =>
            (await api.request(actor, "POST", ["workspaces"], { name: id() }) as { workspaceId: string }).workspaceId;
        const leases = new SessionLeases(control, 30000);
        start = async workspaceId => {
            const sessionId = id();
            await api.request(actor, "POST", ["sessions"], {
                sessionId, workspaceId, requestKey: id(), mode: "steer", content: "test",
            });
            return (await leases.claimBatch(1, [], sessionId))[0];
        };
        root = await mkdtemp(join(tmpdir(), "budget-"));
        storage = new WorkspaceStorage({ root, poolId: id() });
        await storage.initialize();
        const mounts = new Map<string, Volume>();
        provider = {
            async create(allocation, volume) { mounts.set(allocation, volume); return allocation; },
            async inspect() { return "running"; },
            async find() { return undefined; },
            async checkMount({ allocation }, { name }) {
                const volume = mounts.get(allocation)!;
                return { workspace: await readFile(join(volume.path, name), "utf8"),
                    skills: await readFile(join(volume.skills!, name), "utf8") };
            },
            execute: vi.fn(async () => ({ text: "ok", isError: false })),
            destroy: vi.fn(async () => {}),
            close: vi.fn(async () => {}),
        };
        const secret = id();
        server = await startSandboxService({ pool, secret, provider, storage, backend: "test" });
        client = sandboxClient("http://127.0.0.1:" + server.port, secret);
    });
    afterEach(async () => {
        await (closing ?? server.close());
        closing = undefined;
        await Promise.all([pool.end(), control.end()]);
        await admin.query("DROP DATABASE " + db);
        await admin.end();
        await rm(root, { recursive: true, force: true });
    });

    it.each(["released", "busy", "fenced", "timeout"])("rechecks a waiting allocation at most once after a hint: %s", async (outcome) => {
        const workspaceId = await workspace();
        const lease = await start(workspaceId);
        const { rows: [owner] } = await control.query(
            'SELECT tenant_id AS "tenantId",assigned_user_id AS "userId" FROM pma_platform.workspaces WHERE workspace_id=$1',
            [workspaceId],
        );
        const wait = vi.spyOn(server.manager, "waitForChange");
        const queries = vi.spyOn(pool, "query");
        let pending!: ReturnType<typeof client.prepare>;
        await server.manager.withUpload({ workspaceId, ...owner }, async () => {
            pending = client.prepare(lease, true);
            await expect.poll(() => wait.mock.calls.length).toBe(1);
            if (outcome === "released") return;
            if (outcome === "fenced") {
                await control.query("UPDATE pma_platform.turns SET state='completed',lease_id=NULL,lease_until=NULL," +
                    "finished_at=now() WHERE id=$1", [lease.turn.id]);
            }
            if (outcome !== "timeout") await control.query("SELECT pg_notify('pma_allocation',$1)", [wait.mock.calls[0][0]]);
            expect(await pending).toEqual({ decision: outcome === "fenced" ? "fenced" : "preparing" });
        });
        if (outcome === "released") {
            const result = await pending;
            if (result.decision !== "ready") throw Error(result.decision);
            expect(result.numbers).toHaveLength(32);
        }
        expect(queries.mock.calls.filter(([text]) => String(text).includes("prepare_sandbox"))).toHaveLength(outcome === "timeout" ? 1 : 2);
        expect(wait).toHaveBeenCalledOnce();
        if (outcome === "timeout") expect((await client.prepare(lease)).decision).toBe("ready");
        expect(provider.execute).not.toHaveBeenCalled();
    });

    it("expires queued preparation before checkout and drains running queries on close", async () => {
        const release = gate();
        const query = vi.fn(async () => { await release.wait; return "ok"; });
        const prepare = () => server.manager.prepare(query);
        const active = Array.from({ length: 3 }, prepare);
        try {
            const waiting = Array.from({ length: 32 }, prepare);
            expect(await prepare()).toBeUndefined();
            expect(await Promise.all(waiting)).toEqual(waiting.map(() => undefined));
            const last = prepare();
            closing = server.close();
            expect(await last).toBeUndefined();
            expect(query).toHaveBeenCalledTimes(3);
            expect(provider.close).not.toHaveBeenCalled();
        } finally {
            release.open();
            expect(await Promise.all(active)).toEqual(["ok", "ok", "ok"]);
        }
    });

    it("admits a ready command during four blocked creates and a burst of locked preparations", async () => {
        const hot = await start(await workspace());
        const issued = await client.prepare(hot);
        if (issued.decision !== "ready") throw Error(issued.decision);
        const locked = await workspace();
        const slow: TurnClaim[] = [], waiting: TurnClaim[] = [];
        for (let i = 0; i < 4; i++) slow.push(await start(await workspace()));
        for (let i = 0; i < 9; i++) waiting.push(await start(locked));
        const release = gate(), create = provider.create;
        let active = 0;
        provider.create = async (...args) => { active++; await release.wait; return create(...args); };
        const owner = await control.connect();
        const creating = slow.map(lease => client.prepare(lease));
        try {
            await expect.poll(() => active).toBe(4);
            await owner.query("BEGIN");
            await owner.query("SELECT FROM pma_platform.workspaces WHERE workspace_id=$1 FOR UPDATE", [locked]);
            const blocked = Promise.all(waiting.map(lease => client.prepare(lease)));
            await expect.poll(async () => (await control.query(
                "SELECT FROM pg_stat_activity WHERE datname=current_database() " +
                "AND wait_event_type='Lock' AND query LIKE '%prepare_sandbox%'",
            )).rowCount, { interval: 10 }).toBe(3);
            const command = { name: "bash", arguments: { command: "pwd" } };
            const req = {
                command, epoch: hot.epoch, leaseId: hot.leaseId,
                address: { id: issued.numbers[0], epoch: hot.epoch, sessionId: hot.sessionId, taskId: 1 as TaskId,
                    deadline: Date.now() + 60000, commandHash: commandHash(command) },
            };
            expect((await client.execute(issued.route, req)).decision).toBe("inline");
            expect((await client.execute(issued.route, req)).decision).toBe("unconfirmed");
            expect(provider.execute).toHaveBeenCalledTimes(1);
            expect(await blocked).toEqual(waiting.map(() => ({ decision: "preparing" })));
            const refill = await client.prepare(hot, true);
            if (refill.decision !== "ready") throw Error(refill.decision);
            expect(refill.numbers).toHaveLength(32);
        } finally {
            await owner.query("ROLLBACK");
            owner.release();
            release.open();
            await Promise.all(creating);
        }
        expect((await client.prepare(waiting[0])).decision).toBe("ready");
    });

    it("continues periodic expiry during a stuck create and drains that one job on shutdown", async () => {
        const hot = await start(await workspace());
        const issued = await client.prepare(hot);
        if (issued.decision !== "ready") throw Error(issued.decision);
        await control.query(
            "UPDATE pma_platform.turns SET state='completed', lease_id=NULL, lease_until=NULL, " +
            "finished_at=now() WHERE id=$1", [hot.turn.id],
        );
        const cold = await start(await workspace());
        const release = gate(), create = provider.create;
        provider.create = vi.fn(async (...args: Parameters<typeof create>) => { await release.wait; return create(...args); });
        try {
            // Let only the background scanner pick this up.
            await control.query("SELECT * FROM pma_platform.prepare_sandbox($1,$2,$3,'test',$4)",
                [cold.sessionId, cold.epoch, cold.leaseId, storage.poolId]);
            await expect.poll(() => vi.mocked(provider.create).mock.calls.length, { timeout: 3000 }).toBe(1);
            await control.query("UPDATE pma_platform.sandbox_turn_uses SET release_at=now() WHERE turn_id=$1", [hot.turn.id]);
            await expect.poll(() => server.manager.load(issued.route.allocation), { timeout: 3000 }).toBeUndefined();
            expect(provider.destroy).toHaveBeenCalledTimes(1);
            expect(provider.create).toHaveBeenCalledTimes(1);
            closing = server.close();
            await expect.poll(() => pool.totalCount - pool.idleCount).toBe(1);
            expect(provider.close).not.toHaveBeenCalled();
            release.open();
            await closing;
            expect(provider.close).toHaveBeenCalledTimes(1);
        } finally {
            release.open();
        }
    });
});
