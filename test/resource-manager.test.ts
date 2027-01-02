import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { spawn } from "node:child_process";
import { randomUUID as id } from "node:crypto";
import { once } from "node:events";
import { mkdir, mkdtemp, readFile, readdir, rm, stat, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { Pool } from "pg";
import type { TaskId } from "@earendil-works/pi-durable";
import { provisionUser } from "../src/authentication.ts";
import { TenantControl } from "../src/tenant-control.ts";
import { commandHash, type ToolRequest } from "../src/tool-executor.ts";
import { ResourceManager } from "../src/resource-manager.ts";
import { boxliteProvider } from "../src/boxlite.ts";
import { cubeProvider } from "../src/cube.ts";
import { sandboxPrice, sandboxReport } from "../src/sandbox-metering.ts";
import { WorkspaceStorage, type Volume } from "../src/workspace-storage.ts";
import type { SandboxProvider } from "../src/sandbox-provider.ts";
import { SessionLeases, migratePostgres, type TurnClaim } from "../src/index.ts";
import { workspaceChannel, isPreparation } from "../src/sandbox-protocol.ts";
import { sandboxClient, startSandboxService } from "../src/sandbox-service.ts";

it("shares refills between concurrent commands and starts small after expiry", async () => {
    const lease = { sessionId: id(), leaseId: id(), epoch: "1" };
    expect(isPreparation({ ...lease, refill: 64 })).toBe(false);
    const sizes: number[] = [];
    const channel = workspaceChannel({
        async prepare(_lease, refill) {
            const length = refill ? 32 : 8;
            sizes.push(length);
            return { decision: "ready", route: { boot: id(), allocation: id(), backend: "local" },
                numbers: Array.from({ length }, () => id()) };
        },
        async execute() { throw Error("Unexpected execution"); },
    });
    const take = () => channel.take(lease, undefined, 5000, () => true);
    const time = vi.spyOn(performance, "now");
    try {
        const items = await Promise.all(Array.from({ length: 41 }, take));
        expect(new Set(items.map(item => typeof item === "object" && item.id)).size).toBe(41);
        expect(sizes).toEqual([8, 32, 32]);
        time.mockReturnValue(performance.now() + 61_000);
        await take();
        expect(sizes).toEqual([8, 32, 32, 8]);
    } finally {
        time.mockRestore();
    }
});

const db = process.env.PMA_TEST_DATABASE_URL;
describe.skipIf(!db)("workspace ownership", () => {
    let pool: Pool,
        admin: Pool,
        name: string,
        dir: string,
        w: string,
        storage: WorkspaceStorage,
        service: ResourceManager;
    let createCount: number,
        sent: number,
        deleted: number,
        disk: string,
        skillsDir: string,
        state: "running" | "unknown" | "stopped";
    let provider: SandboxProvider;
    let tc: TenantControl, actor: { userId: string; tenantId: string };
    const status = () => tc.request(actor, "GET", ["workspaces", w, "sandbox"], {});
    const stop = (allocationId: string) => tc.request(actor, "POST", ["workspaces", w, "stop-sandbox"], { allocationId });
    const periods = () => sql("SELECT * FROM pma_platform.sandbox_service_periods ORDER BY started_at");
    const sql = async (text: string, ...args: unknown[]) => (await pool.query(text, args)).rows;
    const current = async () =>
        (await sql("SELECT * FROM pma_platform.workspace_allocations WHERE workspace_id=$1", w))[0];
    const ownership = async () =>
        (await sql("SELECT storage_pool_id,storage_receipt FROM pma_platform.workspaces WHERE workspace_id=$1", w))[0];
    const peer = () => new ResourceManager({
        pool, provider, backend: "peer", storage: new WorkspaceStorage({ root: dir, poolId: storage.poolId }),
    });
    const uses = () => sql("SELECT * FROM pma_platform.sandbox_turn_uses");
    const binding = async (turn: string, backend = "local") =>
        (
            await sql(
                "SELECT * FROM pma_platform.bind_workspace($1,$2,$3,$4)",
                w,
                turn,
                backend,
                storage.poolId,
            )
        )[0];
    const finish = async (l: TurnClaim) =>
        sql(
            "UPDATE pma_platform.turns SET state='completed',lease_id=NULL,lease_until=NULL,finished_at=clock_timestamp() WHERE id=$1",
            l.turn.id,
        );
    const expire = () =>
        sql("UPDATE pma_platform.sandbox_turn_uses SET release_at=now() WHERE release_at IS NOT NULL");
    const prepare = async (lease: TurnClaim) => (await sql(
        "SELECT * FROM pma_platform.prepare_sandbox($1,$2,$3,'local',$4)",
        lease.sessionId, lease.epoch, lease.leaseId, storage.poolId,
    ))[0];
    function request(l: TurnClaim, task = 17): ToolRequest {
        const command = { name: "bash", arguments: { command: "pwd" } };
        return {
            address: {
                sessionId: l.sessionId,
                id: id(),
                taskId: task as TaskId,
                epoch: l.epoch,
                deadline: Date.now() + 60000,
                commandHash: commandHash(command),
            },
            epoch: l.epoch,
            leaseId: l.leaseId,
            command,
        };
    }
    let start: () => Promise<TurnClaim>;
    beforeEach(async () => {
        const url = new URL(db!);
        admin = new Pool({ connectionString: db });
        name = "manager_" + id().replaceAll("-", "");
        await admin.query("CREATE DATABASE " + name);
        url.pathname = "/" + name;
        pool = new Pool({ connectionString: url.href, max: 18 });
        await migratePostgres(pool);
        const { userId } = await provisionUser(
            { pool, secret: id(), origin: "https://test.invalid" },
            { username: "tester", password: id() },
        );
        const [workspace] = await sql(
            "SELECT workspace_id,tenant_id FROM pma_platform.workspaces WHERE assigned_user_id=$1",
            userId,
        );
        w = workspace.workspace_id;
        tc = new TenantControl(pool, { agent: { model: { provider: "fake", modelId: "faux-1" } } });
        actor = { tenantId: workspace.tenant_id, userId };
        const leases = new SessionLeases(pool, 30000);
        start = async () => {
            const sessionId = id();
            await tc.request({ tenantId: workspace.tenant_id, userId }, "POST", ["sessions"], {
                sessionId,
                requestKey: id(),
                workspaceId: w,
                content: "test",
                mode: "steer",
            });
            const [a] = await leases.claimBatch(1, [], sessionId);
            return a;
        };
        state = "running";
        sent = 0;
        createCount = 0;
        deleted = 0;
        dir = await mkdtemp(join(tmpdir(), "manager-"));
        storage = new WorkspaceStorage({ root: dir, poolId: id() });
        await storage.initialize();
        provider = {
            async create(_, v) {
                createCount++;
                disk = v.path;
                skillsDir = v.skills!;
                return "box";
            },
            async inspect() {
                return state;
            },
            async find() {
                return undefined;
            },
            async destroy() {
                deleted++;
            },
            async checkMount(_, { name, skills }) {
                return { workspace: await readFile(join(disk, name), "utf8"),
                    skills: skills ? await readFile(join(skillsDir, name), "utf8") : null };
            },
            async execute() {
                sent++;
                return { text: "ok", isError: false };
            },
            async close() {},
        };
        service = new ResourceManager({ pool, storage, provider, backend: "local" });
    });
    afterEach(async () => {
        await service.close();
        await pool.end();
        await admin.query("DROP DATABASE " + name);
        await admin.end();
        await rm(dir, { recursive: true, force: true });
    });
    it("wakes only exact waiters and merges allocation hints even during a blocked scan", async () => {
        const sender = await pool.connect(), lock = await pool.connect();
        const reads = vi.spyOn(pool, "query");
        const notify = (target: string) => sender.query("SELECT pg_notify('pma_allocation',$1)", [target]);
        vi.useFakeTimers({ toFake: ["setInterval", "clearInterval", "setTimeout", "clearTimeout"] });
        try {
            await service.start();
            await expect.poll(() => reads.mock.calls.length).toBe(3);
            expect(reads.mock.calls[0][0]).toContain("expire_sandbox_uses");
            await lock.query("BEGIN; LOCK TABLE pma_platform.workspace_allocations IN ACCESS EXCLUSIVE MODE");
            reads.mockClear();

            const first = id(), second = id(), woke = vi.fn();
            const a = service.waitForChange(first, 10000);
            const b = service.waitForChange(second, 10000).then(woke);
            await notify(first);
            await a;
            expect(woke).not.toHaveBeenCalled();
            await vi.advanceTimersByTimeAsync(35);
            await notify(second);
            await b;
            expect(reads).not.toHaveBeenCalled();
            await vi.advanceTimersByTimeAsync(15);
            expect(reads).toHaveBeenCalledTimes(1);

            // The next two windows expire while the first discovery query is blocked.
            for (let i = 0; i < 2; i++) {
                const seen = service.waitForChange(first, 10000);
                await notify(first);
                await seen;
                await vi.advanceTimersByTimeAsync(50);
            }
            expect(reads).toHaveBeenCalledTimes(1);
            await lock.query("ROLLBACK");
            await expect.poll(() => reads.mock.calls.length).toBe(4);
            const queries = reads.mock.calls.map(([text]) => String(text));
            expect(queries.filter(q => q.startsWith("SELECT allocation_id"))).toHaveLength(2);
            expect(queries.filter(q => q.startsWith("SELECT workspace_id"))).toHaveLength(2);

            const seen = service.waitForChange(first, 10000);
            await notify(first);
            await seen;
            await service.close();
            await vi.advanceTimersByTimeAsync(1000);
            expect(reads).toHaveBeenCalledTimes(4);
        } finally {
            lock.release(true);
            sender.release();
            reads.mockRestore();
            vi.useRealTimers();
        }
    });

    it("recovers missed reservations on reconnect and cleans deleted volumes from hints alone", async () => {
        const errors = vi.fn();
        service.options.onError = errors;
        vi.useFakeTimers({ toFake: ["setInterval", "clearInterval"] });
        try {
            await service.start();
            await expect.poll(() => pool.totalCount - pool.idleCount).toBe(1);
            expect(await sql("SELECT pg_terminate_backend(pid,1000) AS closed FROM pg_stat_activity " +
                "WHERE datname=current_database() AND query='LISTEN pma_allocation'")).toEqual([{ closed: true }]);
            await expect.poll(() => errors.mock.calls.length).toBe(1);
            const lease = await start();
            await binding(lease.turn.id);
            expect((await current()).phase).toBe("reserved");
            await vi.advanceTimersByTimeAsync(1000);
            await expect.poll(async () => (await current()).phase).toBe("ready");
            await finish(lease);
            await sql("UPDATE pma_platform.workspaces SET deleted_at=now() WHERE workspace_id=$1", w);
            await expect.poll(ownership).toEqual({ storage_pool_id: null, storage_receipt: null });
            expect(deleted).toBe(1);
            expect(errors).toHaveBeenCalledTimes(1);
        } finally {
            vi.useRealTimers();
        }
    });

    it("retries a failed retirement only on a relevant change or a clock tick", async () => {
        const lease = await start();
        const { target } = await binding(lease.turn.id);
        await service.reconcile(target);
        await finish(lease);
        await stop(target);
        const destroy = vi.fn(async () => { throw Error("lost"); });
        provider.destroy = destroy;
        const hint = async (key: string) => {
            const seen = service.waitForChange(key, 10000);
            await sql("SELECT pg_notify('pma_allocation',$1)", key);
            await seen;
            await vi.advanceTimersByTimeAsync(50);
            await expect.poll(() => pool.totalCount - pool.idleCount).toBe(1);
        };
        vi.useFakeTimers({ toFake: ["setInterval", "clearInterval", "setTimeout", "clearTimeout"] });
        try {
            await service.start();
            await expect.poll(() => destroy.mock.calls.length).toBe(1);
            // A same-value UPDATE would also send a hint for this allocation.
            await hint(id());
            expect(destroy).toHaveBeenCalledTimes(1);
            await hint(target);
            await expect.poll(() => destroy.mock.calls.length).toBe(2);
            await vi.advanceTimersByTimeAsync(900);
            await expect.poll(() => destroy.mock.calls.length).toBe(3);
            expect((await current()).phase).toBe("retiring");
        } finally {
            vi.useRealTimers();
        }
    });

    it.each([[10, 4], [3, 1], [2, 1]])("keeps a ready command admissible with %i pool connections", async (max, slots) => {
        const hot = await start(), cold: TurnClaim[] = [];
        for (let i = 0; i < 9; i++) {
            const workspace = await tc.request(actor, "POST", ["workspaces"], { name: "slow-" + i });
            w = (workspace as { workspaceId: string }).workspaceId;
            cold.push(await start());
        }
        const volumes = new Map<string, Volume>();
        let release!: () => void, active = 0, peak = 0;
        const gate = new Promise<void>(done => { release = done; });
        provider.create = async (allocation, volume) => {
            volumes.set(allocation, volume);
            if (volumes.size > 1) {
                peak = Math.max(peak, ++active);
                await gate;
                active--;
            }
            return allocation;
        };
        provider.checkMount = async ({ allocation }, { name }) => {
            const volume = volumes.get(allocation)!;
            return {
                workspace: await readFile(join(volume.path, name), "utf8"),
                skills: await readFile(join(volume.skills!, name), "utf8"),
            };
        };
        const url = new URL(db!), secret = id();
        url.pathname = "/" + name;
        const shared = new Pool({ connectionString: url.href, max, connectionTimeoutMillis: 1500 });
        const server = await startSandboxService({ ...service.options, pool: shared, secret });
        const client = sandboxClient("http://127.0.0.1:" + server.port, secret);
        let preparing: Promise<unknown>[] = [];
        try {
            const issued = await client.prepare(hot);
            if (issued.decision !== "ready") throw Error(issued.decision);
            preparing = cold.map(l => client.prepare(l).then(result => result.decision));
            await expect.poll(() => active).toBe(slots);
            const req = request(hot);
            req.address.id = issued.numbers[0];
            expect((await client.execute(issued.route, req)).decision).toBe("inline");
            expect(sent).toBe(1);
            release();
            expect(await Promise.all(preparing)).toEqual(cold.map(() => "ready"));
            expect(peak).toBe(slots);
            expect(volumes.size).toBe(10);
        } finally {
            release();
            await Promise.allSettled(preparing);
            await server.close();
            await shared.end();
        }
    });

    it("bounds and expires the wait before the first checkout and drains active jobs on close", async () => {
        const url = new URL(db!);
        url.pathname = "/" + name;
        const shared = new Pool({ connectionString: url.href, max: 3 });
        const manager = new ResourceManager({ ...service.options, pool: shared });
        const { target } = await binding((await start()).turn.id);
        let release!: () => void, entered!: () => void;
        const gate = new Promise<void>(done => { release = done; });
        const started = new Promise<void>(done => { entered = done; });
        const check = provider.checkMount;
        provider.checkMount = async (...args) => {
            entered();
            await gate;
            return check(...args);
        };
        const active = manager.reconcile(target);
        await started;
        const load = vi.spyOn(manager, "load");
        vi.useFakeTimers({ toFake: ["setTimeout", "clearTimeout"] });
        try {
            const waiting = Array.from({ length: 32 }, () => manager.reconcile(id()));
            expect(await manager.reconcile(id())).toBeUndefined();
            await vi.advanceTimersByTimeAsync(8000);
            await Promise.all(waiting);
            expect(manager.reconcile(target)).toBe(active);
            const queued = manager.reconcile(id());
            const stopped = manager.close();
            await queued;
            expect(load).not.toHaveBeenCalled();
            vi.useRealTimers();
            release();
            await stopped;
            expect(await active).toMatchObject({ allocation: target });
        } finally {
            vi.useRealTimers();
            release();
            await manager.close();
            await shared.end();
        }
    });

    it("removes the old workspace admission function only after drain", async () => {
        const a = await start();
        const signature = "pma_platform.check_sandbox_dispatch(uuid,bigint,uuid,bigint,uuid,timestamptz,bytea,text,uuid,uuid)";
        await sql(`CREATE FUNCTION ${signature} RETURNS boolean LANGUAGE sql AS 'SELECT false'`);
        await expect(migratePostgres(pool)).rejects.toThrow("Drain Turns");
        await finish(a);
        await migratePostgres(pool);
        await migratePostgres(pool);
        expect(await sql("SELECT to_regprocedure($1) IS NULL AS removed", signature)).toEqual([{ removed: true }]);
    });

    it("excludes first boot only during publication and keeps a ready sandbox's original expiry", async () => {
        const [account] = await sql(
            "SELECT tenant_id,assigned_user_id FROM pma_platform.workspaces WHERE workspace_id=$1",
            w,
        );
        const actor = { workspaceId: w, tenantId: account.tenant_id, userId: account.assigned_user_id };
        await expect(service.withUpload({ ...actor, userId: id() }, async () => {})).rejects.toThrow();
        const a = await start();
        const receipt = await service.withUpload(actor, async (volume) => {
            expect(createCount).toBe(0);
            expect((await current()).phase).toBe("upload");
            await service.sweep();
            expect((await current()).phase).toBe("upload");
            expect((await prepare(a)).route).toBe("wait");
            expect(await sql("SELECT FROM pma_platform.tool_operations")).toHaveLength(0);
            return volume.receipt;
        });
        expect(await current()).toBeUndefined();
        expect((await prepare(a)).route).toBe("preparing");
        await service.sweep();
        await finish(a);
        const first = await current(),
            deadline = await uses();
        expect(first.phase).toBe("ready");
        await service.withUpload(actor, async (volume) => {
            expect(volume.receipt).toBe(receipt);
            expect(await current()).toEqual(first);
        });
        expect(await uses()).toEqual(deadline);
        expect(createCount).toBe(1);
    });

    it("publishes through a peer on the same volume without transferring compute authority", async () => {
        const a = await start();
        const { target } = await binding(a.turn.id);
        await service.reconcile(target);
        const other = peer();
        const owner = { ...actor, workspaceId: w };
        const before = await current();
        const original = await ownership();
        const held = await uses();
        try {
            await other.withUpload(owner, async volume => {
                expect(volume.receipt).toBe(original.storage_receipt);
                expect(await storage.lock(w)).toBeFalsy();
                await writeFile(join(volume.path, "peer.txt"), "visible", { flag: "wx" });
            });
            await service.withUpload(owner, async volume => {
                expect(await readFile(join(volume.path, "peer.txt"), "utf8")).toBe("visible");
            });
            await expect(other.withUpload({ ...owner, userId: id() }, async () => {})).rejects.toThrow();
            expect((await sql("SELECT route FROM pma_platform.bind_workspace($1,null,'peer',$2)", w,id()))[0].route)
                .toBe("unavailable");
            await expect(binding(a.turn.id, "peer")).rejects.toMatchObject({ code: "PMA93" });
            expect(await current()).toEqual(before);
            expect(await uses()).toEqual(held);
            expect(createCount).toBe(1);
            expect(sent).toBe(0);
        } finally {
            await other.close();
        }
    });

    it("only the owning backend can reap a cold reservation after the writer releases its lock", async () => {
        const lock = (await storage.lock(w))!;
        const [{ target }] = await sql(
            "SELECT * FROM pma_platform.bind_workspace($1,null,'local',$2)",
            w,
            storage.poolId,
        );
        // Simulate a publication helper still running after the manager's copy closed.
        const helper = spawn("/usr/bin/cat", [], { stdio: ["pipe", "ignore", "ignore", lock.fd] });
        const closed = once(helper, "close");
        await lock.close();
        try {
            await service.sweep();
            expect((await current()).allocation_id).toBe(target);
        } finally {
            helper.stdin!.end();
            await closed;
        }
        const other = new ResourceManager({ ...service.options, backend: "other" });
        await other.sweep();
        expect((await current()).allocation_id).toBe(target);
        await service.sweep();
        expect(await current()).toBeUndefined();
        const [newOwner] = await sql(
            "SELECT * FROM pma_platform.bind_workspace($1,null,'local',$2)",
            w,
            storage.poolId,
        );
        await service.reconcile(target);
        expect((await current()).allocation_id).toBe(newOwner.target);
        await service.sweep();
        expect(await current()).toBeUndefined();
    });

    it("keeps the volume while a ready sandbox retires during publication", async () => {
        w = (await tc.request(actor, "POST", ["workspaces"], { name: id() }) as { workspaceId: string }).workspaceId;
        const a = await start();
        await service.reconcile((await prepare(a)).target);
        await finish(a);
        const other = peer();
        const owner = { ...actor, workspaceId: w };
        try {
            await service.withUpload(owner, async volume => {
                await tc.request(actor, "POST", ["workspaces", w, "delete"], {});
                await service.sweep();
                expect(await current()).toBeUndefined();
                await other.sweep();
                expect(await ownership()).toEqual({ storage_pool_id: storage.poolId, storage_receipt: volume.receipt });
                await writeFile(join(volume.path, "published"), "ok");
            });
            await expect(service.withUpload(owner, async () => {})).rejects.toMatchObject({ status: 404 });
            await other.sweep();
            expect(await ownership()).toEqual({ storage_pool_id: null, storage_receipt: null });
            await expect(stat(join(dir, w))).rejects.toMatchObject({ code: "ENOENT" });
        } finally {
            await other.close();
        }
    });

    it("can refill and run a ready command while publication holds the storage lock", async () => {
        const a = await start(), secret = id();
        const server = await startSandboxService({ ...service.options, secret });
        try {
            const client = sandboxClient("http://127.0.0.1:" + server.port, secret);
            expect((await client.prepare(a)).decision).toBe("ready");
            await service.withUpload({ ...actor, workspaceId: w }, async () => {
                const batch = await client.prepare(a, true);
                if (batch.decision !== "ready") throw Error(batch.decision);
                const command = request(a);
                command.address.id = batch.numbers[0];
                expect((await client.execute(batch.route, command)).decision).toBe("inline");
                expect(sent).toBe(1);
            });
        } finally {
            await server.close();
        }
    });

    it("drains first preparation after losing its PG session before settling a missing receipt", async () => {
        w = (await tc.request(actor, "POST", ["workspaces"], { name: id() }) as { workspaceId: string }).workspaceId;
        const { target } = await prepare(await start());
        const other = peer(), volume = storage.volume.bind(storage);
        let release!: () => void, enter!: () => void;
        const gate = new Promise<void>(done => { release = done; });
        const started = new Promise<void>(done => { enter = done; });
        vi.spyOn(storage, "volume").mockImplementationOnce(async (...args) => {
            enter();
            await gate;
            return volume(...args);
        });
        const first = service.reconcile(target);
        try {
            await started;
            const locks = await sql("SELECT pid FROM pg_locks WHERE locktype='advisory' AND granted " +
                "AND database=(SELECT oid FROM pg_database WHERE datname=current_database())");
            expect(locks).toHaveLength(1);
            expect(await sql("SELECT pg_terminate_backend($1,1000) AS closed", locks[0].pid)).toEqual([{ closed: true }]);
            await tc.request(actor, "POST", ["workspaces", w, "delete"], {});
            await other.sweep();
            expect(await current()).toBeUndefined();
            expect(await ownership()).toEqual({ storage_pool_id: storage.poolId, storage_receipt: null });
            release();
            await first;
            expect(await readdir(join(dir, w))).toContain(".pma-volume");
            expect(createCount).toBe(0);
            await other.sweep();
            expect(await ownership()).toEqual({ storage_pool_id: null, storage_receipt: null });
            await expect(stat(join(dir, w))).rejects.toMatchObject({ code: "ENOENT" });
        } finally {
            release();
            await first;
            await other.close();
        }
    });

    it.each([true, false])("checks CephFS creation evidence on restart, lost response %s", async lost => {
        const ceph = { filesystem: "fs", group: "group" };
        let created = false, sent = 0;
        const remote = () => {
            const disk = new WorkspaceStorage({ root: dir, poolId: storage.poolId, ceph });
            disk["checkRoot"] = async () => {};
            disk["subvolume"] = async (action, workspace) => {
                if (action === "create") {
                    sent++;
                    if (lost) throw Error("Timeout");
                    await mkdir(join(dir, workspace));
                    created = true;
                }
                if (!created) throw { stderr: "Error ENOENT: subvolume '" + workspace + "'" };
                return workspace;
            };
            return disk;
        };
        if (!lost) {
            const first = await remote().volume(w, null);
            expect(await remote().volume(w, null)).toEqual(first);
            expect(sent).toBe(1);
            return;
        }
        await binding((await start()).turn.id);
        await expect(remote().volume(w, null)).rejects.toThrow("Timeout");
        const restarted = remote();
        await expect(restarted.volume(w, null)).rejects.toThrow("Unconfirmed");
        expect(sent).toBe(1);
        await sql("UPDATE pma_platform.workspaces SET deleted_at=now() WHERE workspace_id=$1", w);
        service.options.storage = restarted;
        await service.sweep();
        expect(await ownership()).toEqual({ storage_pool_id: storage.poolId, storage_receipt: null });
        const intent = await readFile(join(dir, ".pma-creating-" + w), "utf8");
        expect(JSON.parse(intent)).toEqual([storage.poolId, ceph.filesystem, ceph.group, w]);
    });

    const failSettlement = (event: string) => sql(`
        CREATE FUNCTION pma_platform.fail_settlement() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN RAISE EXCEPTION 'injected settlement failure'; END $$;
        CREATE TRIGGER fail_settlement BEFORE ${event} FOR EACH ROW EXECUTE FUNCTION pma_platform.fail_settlement()`);
    const markers = async () => (await readdir(dir)).filter(file => file.startsWith(".pma-deleted-"));

    it("requires a confirmed Cube deletion, then retries only PG for the exact instance after restart", async () => {
        const { target } = await binding((await start()).turn.id);
        const volume = await storage.volume(w, null);
        const config = {
            api: "https://cube.invalid", apiKey: id(), envd: "https://{id}.invalid",
            template: "test", user: "user", receipts: join(dir, "cube"),
        };
        let network: unknown, code = 404;
        const traffic = id();
        const fetch = vi.spyOn(globalThis, "fetch").mockImplementation(async (_, init) => {
            if (init?.method === "POST") {
                network = JSON.parse(String(init.body)).network;
                return Response.json({ sandboxID: "test-box", trafficAccessToken: traffic });
            }
            if (init?.method === "DELETE") return new Response(null, { status: code });
            return Response.json({
                sandboxID: "test-box", metadata: { pmaAllocation: target }, state: "running",
                endAtStatus: "never", network, allowInternetAccess: true,
            });
        });
        try {
            const cube = await cubeProvider(config);
            service.options.provider = cube;
            const instance = await cube.create(target, volume);
            await sql("UPDATE pma_platform.workspaces SET storage_receipt=$1 WHERE workspace_id=$2", volume.receipt, w);
            await sql("UPDATE pma_platform.workspace_allocations SET instance_id=$1,phase='retiring'", instance);
            await service.sweep();
            expect(await markers()).toEqual([]);
            expect((await current()).phase).toBe("retiring");
            code = 204;
            await service.sweep();
            expect((await current()).phase).toBe("retiring");
            expect(await markers()).toEqual([]);
            expect(await cube.find(target)).toBe(instance);
            const attestation = join(config.receipts, target + ".destroyed");
            const confirm = () => writeFile(attestation, JSON.stringify({ allocation: target, instance }), { mode: 0o600 });
            await confirm();
            await failSettlement("DELETE ON pma_platform.workspace_allocations");
            await service.sweep();
            expect((await current()).phase).toBe("retiring");
            const [marker] = await markers();
            expect((await stat(join(dir, marker))).mode & 0o777).toBe(0o600);
            expect(await readFile(join(dir, marker), "utf8")).not.toContain(traffic);
            expect(await readdir(volume.path)).toEqual([]);
            expect(await cube.find(target)).toBe(instance);
            await sql("DROP TRIGGER fail_settlement ON pma_platform.workspace_allocations");
            const restarted = new ResourceManager({ ...service.options, provider: await cubeProvider(config) });
            fetch.mockClear();
            // A marker from a release which trusted a route-only 204 cannot free the volume.
            await rm(attestation);
            await restarted.sweep();
            expect((await current()).phase).toBe("retiring");
            await confirm();
            await sql("UPDATE pma_platform.workspace_allocations SET instance_id='replacement'");
            await restarted.sweep();
            expect((await current()).phase).toBe("retiring");
            await sql("UPDATE pma_platform.workspace_allocations SET instance_id=$1", instance);
            await restarted.sweep();
            expect(await current()).toBeUndefined();
            expect(await markers()).toEqual([]);
            expect(await cube.find(target)).toBeUndefined();
            expect(await readdir(config.receipts)).toEqual([]);
            expect(fetch).not.toHaveBeenCalled();
            await restarted.close();
        } finally {
            fetch.mockRestore();
        }
    });

    it.skipIf(!process.env.PMA_TEST_BOXLITE_IMAGE)("settles a removed BoxLite VM without inspecting it again", async () => {
        const box = await boxliteProvider({
            home: join(dir, "box"), image: process.env.PMA_TEST_BOXLITE_IMAGE!, cpus: 1, memoryMib: 512,
        });
        service.options.provider = box;
        const a = await start(), { target } = await binding(a.turn.id);
        const live = await service.reconcile(target);
        expect(live?.allocation).toBe(target);
        await finish(a);
        await stop(target);
        const remove = vi.spyOn(box, "destroy");
        await failSettlement("DELETE ON pma_platform.workspace_allocations");
        await service.sweep();
        expect((await current()).phase).toBe("retiring");
        expect(await markers()).toHaveLength(1);
        expect(await box.find(target)).toBeUndefined();
        const inspect = vi.spyOn(box, "inspect");
        await sql("DROP TRIGGER fail_settlement ON pma_platform.workspace_allocations");
        await service.sweep();
        expect(await current()).toBeUndefined();
        expect(await markers()).toEqual([]);
        expect(remove).toHaveBeenCalledTimes(1);
        expect(inspect).not.toHaveBeenCalled();
    }, 30000);

    it.each([true, false])("settles a confirmed directory deletion once, initial PG receipt %s", async saved => {
        await binding((await start()).turn.id);
        const volume = await storage.volume(w, null);
        await sql("UPDATE pma_platform.workspaces SET deleted_at=now(),storage_receipt=$1 WHERE workspace_id=$2",
            saved ? volume.receipt : null, w);
        const removed = vi.spyOn(storage, "destroy");
        await failSettlement("UPDATE OF storage_pool_id ON pma_platform.workspaces");
        await service.sweep();
        const stored = async () => (await sql("SELECT storage_receipt FROM pma_platform.workspaces WHERE workspace_id=$1", w))[0].storage_receipt;
        expect(await stored()).toBe(volume.receipt);
        expect(await markers()).toHaveLength(1);
        await expect(stat(volume.path)).rejects.toMatchObject({ code: "ENOENT" });
        await sql("DROP TRIGGER fail_settlement ON pma_platform.workspaces");
        const restarted = new ResourceManager(service.options);
        const wrong = id();
        await sql("UPDATE pma_platform.workspaces SET storage_receipt=$1 WHERE workspace_id=$2", wrong, w);
        await restarted.sweep();
        expect(await stored()).toBe(wrong);
        await sql("UPDATE pma_platform.workspaces SET storage_receipt=$1 WHERE workspace_id=$2", volume.receipt, w);
        await restarted.sweep();
        expect(await stored()).toBeNull();
        expect(await markers()).toEqual([]);
        expect(removed).toHaveBeenCalledTimes(1);
        await restarted.close();
    });

    it("keeps ownership when initialized bytes disappear or deletion evidence is corrupt", async () => {
        await binding((await start()).turn.id);
        const { receipt } = await storage.volume(w, null);
        await sql("UPDATE pma_platform.workspaces SET deleted_at=now(),storage_receipt=$1 WHERE workspace_id=$2", receipt, w);
        await rm(join(dir, w), { recursive: true });
        await service.sweep();
        expect(await markers()).toEqual([]);
        await writeFile(join(dir, ".pma-deleted-volume-" + w), "partial", { mode: 0o600 });
        await service.sweep();
        expect(await sql("SELECT storage_receipt FROM pma_platform.workspaces WHERE workspace_id=$1", w))
            .toEqual([{ storage_receipt: receipt }]);
    });

    it("stops only the observed idle machine and keeps its files and cost through slow destruction", async () => {
        expect(await status()).toMatchObject({ phase: "stopped" });
        expect(() => sandboxPrice('{"revision":"a","vcpuHour":-1,"gibHour":0}')).toThrow();
        service.options.price = sandboxPrice('{"revision":"r1","vcpuHour":0.04,"gibHour":0.01}');
        provider.inspect = async () => ({ cpuMilli: 1500, memoryMib: 2048 });
        const [a, b] = [await start(), await start()];
        const { target } = await binding(a.turn.id);
        expect(await periods()).toEqual([]);
        await binding(b.turn.id);
        await service.reconcile(target);
        expect(await status()).toMatchObject({ allocationId: target, busy: true, phase: "ready", cpuMilli: 1500, memoryMib: 2048 });
        await finish(a);
        await expect(stop(target)).rejects.toMatchObject({ status: 409 });
        await finish(b);
        expect(await status()).toMatchObject({ busy: false, releaseAt: expect.any(Date) });
        service.options.price = { revision: "r2", vcpuHour: 1, gibHour: 1 };
        await sql("UPDATE pma_platform.sandbox_service_periods SET started_at=clock_timestamp()-interval '2 hours'");
        const now = Date.now();
        const args = ["--tenant", actor.tenantId, "--workspace", w, "--user", actor.userId,
            "--from", new Date(now - 5400000).toISOString(), "--to", new Date(now - 1800000).toISOString()];
        const [report] = await sandboxReport(pool, args);
        expect(report).toMatchObject({ revision: "r1", allocations: "1", estimated_usd: "0.080000000000" });
        expect(Number(report.vcpu_hours)).toBe(1.5);
        expect(Number(report.gib_hours)).toBe(2);
        expect(await sandboxReport(pool, [...args.slice(0, 1), id(), ...args.slice(2)])).toEqual([]);
        expect(await stop(target)).toEqual({ ok: true });
        expect(await stop(target)).toEqual({ ok: true });
        expect(await status()).toMatchObject({ phase: "retiring" });
        const closed = await periods();
        expect(closed).toMatchObject([{ allocation_id: target, user_id: actor.userId, end_reason: "manual", ended_at: expect.any(Date) }]);
        const destroy = provider.destroy;
        provider.destroy = async () => { throw Error("lost"); };
        await service.sweep();
        expect((await current()).phase).toBe("retiring");
        provider.destroy = destroy;
        await service.sweep();
        expect(await periods()).toEqual(closed);
        expect(await stop(target)).toEqual({ ok: true });
        const previous = disk;
        const next = await start(), fresh = await binding(next.turn.id);
        await service.reconcile(fresh.target);
        expect(disk).toBe(previous);
        expect(fresh.target).not.toBe(target);
        await finish(next);
        await expect(stop(target)).rejects.toMatchObject({ status: 409 });
        expect((await current()).phase).toBe("ready");
        expect(await periods()).toMatchObject([{ price: { revision: "r1" } }, { price: { revision: "r2" }, ended_at: null }]);
    });

    it("skips a locked prefix before spending the expiry budget and leaves later allocations unlocked", async () => {
        const reserve = async () => {
            const workspace = await tc.request(actor, "POST", ["workspaces"], { name: id() });
            w = (workspace as { workspaceId: string }).workspaceId;
            return (await binding(id())).target;
        };
        const busy = await reserve(), next = await reserve(), last = await reserve();
        await service.reconcile(next);
        await sql("UPDATE pma_platform.sandbox_service_periods SET started_at=now()-interval '1 hour'");
        const [{ cutoff }] = await sql("SELECT date_trunc('second',now())-interval '5 minutes' AS cutoff");
        await sql(`UPDATE pma_platform.sandbox_turn_uses SET release_at=$1::timestamptz +
            CASE allocation_id WHEN $2 THEN interval '-2 minutes' WHEN $3 THEN interval '0' ELSE interval '1 minute' END`,
            cutoff, busy, next);
        await sql(`INSERT INTO pma_platform.sandbox_turn_uses(turn_id,allocation_id,release_at)
            SELECT gen_random_uuid(),a,$1::timestamptz-delay FROM
                (VALUES ($2::uuid,127,interval '2 minutes'),($3::uuid,128,interval '1 minute')) v(a,n,delay),
                generate_series(1,n)`, cutoff, busy, next);
        const reader = await pool.connect(), sweep = await pool.connect();
        try {
            await reader.query("BEGIN");
            await reader.query("SELECT FROM pma_platform.workspace_allocations WHERE allocation_id=$1 FOR SHARE", [busy]);
            await sweep.query("BEGIN");
            await sweep.query("SET LOCAL plan_cache_mode=force_generic_plan");
            await sweep.query("SET LOCAL lock_timeout='500ms'");
            const run = async () => (await sweep.query("SELECT * FROM pma_platform.expire_sandbox_uses(128)")).rows;
            expect(await run()).toEqual([{ target: next, action: "kept" }]);
            expect((await sweep.query("SELECT count(*)::int AS n FROM pma_platform.sandbox_turn_uses")).rows)
                .toEqual([{ n: 130 }]);
            // The 129th available use and the next allocation must wait for the next batch.
            await sql("SELECT FROM pma_platform.workspace_allocations WHERE allocation_id=$1 FOR UPDATE NOWAIT", last);
            expect(await run()).toEqual(expect.arrayContaining([
                { target: next, action: "retiring" }, { target: last, action: "cancelled" },
            ]));
            await sweep.query("COMMIT");
            expect(await periods()).toMatchObject([{ allocation_id: next, ended_at: cutoff, end_reason: "idle" }]);
            expect(await uses()).toHaveLength(128);
            await reader.query("COMMIT");
            expect(await run()).toEqual([{ target: busy, action: "cancelled" }]);
            expect(await uses()).toEqual([]);
        } finally {
            reader.release(true);
            sweep.release(true);
        }
    });

    it("uses the last effective release deadline across bounded batches and excludes cleanup time", async () => {
        const [a, b] = [await start(), await start()];
        const { target } = await binding(a.turn.id);
        await binding(b.turn.id);
        await service.reconcile(target);
        await finish(a);
        await finish(b);
        await sql("UPDATE pma_platform.sandbox_service_periods SET started_at=now()-interval '2 hours'");
        const [{ cutoff }] = await sql("SELECT date_trunc('second',now())-interval '10 minutes' AS cutoff");
        await sql(`UPDATE pma_platform.sandbox_turn_uses SET release_at=$1::timestamptz-
            CASE WHEN turn_id=$2 THEN interval '1 minute' ELSE interval '0' END`, cutoff, a.turn.id);
        expect(await status()).toMatchObject({ releaseAt: cutoff, usd: null });
        expect(await sql("SELECT * FROM pma_platform.expire_sandbox_uses(1)")).toMatchObject([{ action: "kept" }]);
        expect((await periods())[0].ended_at).toBeNull();
        await service.sweep();
        expect(await periods()).toMatchObject([{ ended_at: cutoff, end_reason: "idle", price: null }]);
        expect(deleted).toBe(1);
    });

    it("requires fresh evidence from both mounts before initial service and after a lost reply", async () => {
        const a = await start(), { target } = await binding(a.turn.id);
        const read = provider.checkMount;
        let first!: Awaited<ReturnType<typeof read>>;
        provider.checkMount = async (...args) => {
            first = await read(...args);
            return { workspace: first.skills!, skills: first.skills };
        };
        expect(await service.reconcile(target)).toBeUndefined();
        expect((await current()).phase).toBe("starting");
        expect(await periods()).toEqual([]);
        provider.checkMount = read;
        const live = (await service.reconcile(target))!;
        expect(live.instance).toBe("box");
        await service.unavailable(live);
        provider.checkMount = async () => { throw Error("unresponsive Guest"); };
        expect(await service.reconcile(target)).toBeUndefined();
        provider.checkMount = async () => first;
        expect(await service.reconcile(target)).toBeUndefined();
        expect(await status()).toMatchObject({ phase: "unavailable" });
        expect(await periods()).toMatchObject([{ end_reason: "unavailable" }]);
        expect(await readdir(disk)).toEqual([]);
        expect(await readdir(skillsDir)).toEqual([]);
        provider.checkMount = read;
        expect(await service.reconcile(target)).toEqual(live);
        expect(await periods()).toMatchObject([{ end_reason: "unavailable" }, { ended_at: null }]);
        expect([createCount, sent]).toEqual([1, 0]);
    });

    it("excludes unavailable time until verified recovery and ends service on workspace deletion", async () => {
        const a = await start(), { target } = await binding(a.turn.id);
        const live = (await service.reconcile(target))!;
        await service.unavailable(live);
        await service.unavailable(live);
        state = "unknown";
        await service.sweep();
        expect(await status()).toMatchObject({ phase: "unavailable" });
        expect(await periods()).toMatchObject([{ end_reason: "unavailable", ended_at: expect.any(Date) }]);
        state = "running";
        await service.sweep();
        await service.reconcile(target);
        await finish(a);
        const [{ deleted_at }] = await sql("UPDATE pma_platform.workspaces SET deleted_at=clock_timestamp() WHERE workspace_id=$1 RETURNING deleted_at", w);
        await service.sweep();
        expect(await periods()).toMatchObject([{ end_reason: "unavailable" }, { end_reason: "deleted", ended_at: deleted_at }]);
        await expect(stop(target)).rejects.toMatchObject({ status: 404 });
    });

    it("rechecks occupancy after a concurrent first use and denies a different member", async () => {
        const [a,b] = [await start(), await start()];
        const { target } = await binding(a.turn.id);
        await service.reconcile(target);
        await finish(a);
        const { userId } = await provisionUser({ pool, secret: id(), origin: "https://test.invalid" },
            { username: "other", password: id() });
        const [other] = await sql("SELECT tenant_id FROM pma_platform.workspaces WHERE assigned_user_id=$1", userId);
        const stranger = { userId, tenantId: other.tenant_id };
        await expect(tc.request(stranger, "GET", ["workspaces",w,"sandbox"], {})).rejects.toMatchObject({ status: 404 });
        await expect(tc.request(stranger, "POST", ["workspaces",w,"stop-sandbox"], { allocationId: target }))
            .rejects.toMatchObject({ status: 404 });
        const binder = await pool.connect();
        try {
            await binder.query("BEGIN");
            const [{ pid }] = (await binder.query("SELECT pg_backend_pid() AS pid")).rows;
            await binder.query("SELECT * FROM pma_platform.bind_workspace($1,$2,'local',$3)", [w,b.turn.id,storage.poolId]);
            const stopping = stop(target).catch(e => e);
            await expect.poll(async () => (await sql("SELECT FROM pg_stat_activity WHERE $1=ANY(pg_blocking_pids(pid))",pid)).length).toBe(1);
            await binder.query("COMMIT");
            expect(await stopping).toMatchObject({ status: 409 });
            expect(await status()).toMatchObject({ busy: true, phase: "ready" });
        } finally {
            await binder.query("ROLLBACK");
            binder.release();
        }
    });

    it("shares concurrent first use, keeps the other Turn, and retires only once", async () => {
        const [a, b] = [await start(), await start()];
        const [l, r] = await Promise.all([binding(a.turn.id), binding(b.turn.id)]);
        expect(r.target).toBe(l.target);
        const second = new ResourceManager(service.options);
        await Promise.all([service.reconcile(l.target), second.reconcile(r.target)]);
        expect(createCount).toBe(1);
        expect((await current()).phase).toBe("ready");
        expect((await binding(a.turn.id)).target).toBe(l.target);
        expect(await uses()).toHaveLength(2);
        await finish(a);
        expect(
            (
                await sql(
                    "SELECT u.release_at-t.finished_at=interval '30 minutes' AS ok FROM pma_platform.sandbox_turn_uses u JOIN pma_platform.turns t ON t.id=u.turn_id WHERE t.id=$1",
                    a.turn.id,
                )
            )[0].ok,
        ).toBe(true);
        await expire();
        await service.sweep();
        expect(await uses()).toHaveLength(1);
        expect(deleted).toBe(0);
        await finish(b);
        await expire();
        await Promise.all([service.sweep(), second.sweep()]);
        expect(deleted).toBe(1);
        expect(await current()).toBeUndefined();
        await second.close();
    });
    it("admits two first uses of a ready sandbox concurrently while excluding expiry", async () => {
        const [a, b, c] = [await start(), await start(), await start()];
        const { target } = await binding(a.turn.id);
        await service.reconcile(target);
        await finish(a);
        await expire();
        const first = await pool.connect(), second = await pool.connect();
        try {
            await first.query("BEGIN");
            await second.query("BEGIN");
            await second.query("SET LOCAL lock_timeout='500ms'");
            const prepare = "SELECT * FROM pma_platform.prepare_sandbox($1,$2,$3,'local',$4)";
            for (const [client, claim] of [[first, b], [second, c]] as const) {
                const result = await client.query(prepare, [claim.sessionId, claim.epoch, claim.leaseId, storage.poolId]);
                expect(result.rows[0]).toMatchObject({ route: "guest", target });
            }
            expect(await sql("SELECT * FROM pma_platform.expire_sandbox_uses(32)")).toHaveLength(0);
            await first.query("COMMIT");
            await second.query("ROLLBACK");
            expect(await sql("SELECT * FROM pma_platform.expire_sandbox_uses(32)")).toMatchObject([{ action: "kept" }]);
            expect((await uses()).map(row => row.turn_id)).toEqual([b.turn.id]);
        } finally {
            await first.query("ROLLBACK");
            await second.query("ROLLBACK");
            first.release();
            second.release();
        }
    });

    it.each(["expiry", "deletion", "removed", "recheck"] as const)(
        "rechecks a ready sandbox when %s wins the race with a new Turn",
        async reason => {
            const a = await start(), b = await start();
            const { target } = await binding(a.turn.id);
            await service.reconcile(target);
            await finish(a);
            await expire();
            const owner = await pool.connect(), binder = await pool.connect();
            try {
                const pid = (await binder.query("SELECT pg_backend_pid() AS pid")).rows[0].pid;
                await owner.query("BEGIN");
                if (reason === "deletion") {
                    await owner.query("UPDATE pma_platform.workspaces SET deleted_at=now() WHERE workspace_id=$1", [w]);
                } else if (reason === "recheck") {
                    await owner.query("UPDATE pma_platform.workspace_allocations SET recheck_id=gen_random_uuid() WHERE allocation_id=$1", [target]);
                } else {
                    expect((await owner.query("SELECT * FROM pma_platform.expire_sandbox_uses(32)")).rows)
                        .toMatchObject([{ action: "retiring" }]);
                    if (reason === "removed") {
                        await owner.query("DELETE FROM pma_platform.workspace_allocations WHERE allocation_id=$1", [target]);
                    }
                }
                const pending = binder.query("SELECT * FROM pma_platform.bind_workspace($1,$2,'local',$3)",
                    [w, b.turn.id, storage.poolId]);
                await expect.poll(async () => (await sql("SELECT cardinality(pg_blocking_pids($1)) AS n", pid))[0].n)
                    .toBeGreaterThan(0);
                await owner.query("COMMIT");
                const result = (await pending).rows[0];
                if (reason === "deletion") expect(result.route).toBe("retired");
                else if (reason === "recheck") expect(result.route).toBe("unavailable");
                else expect(result).toMatchObject({ route: "wait", target });
                expect((await uses()).some(row => row.turn_id === b.turn.id)).toBe(false);
            } finally {
                await owner.query("ROLLBACK");
                owner.release();
                binder.release();
            }
        },
    );

    it("settles overlapping completions and blocks direct uploads on an unreachable host", async () => {
        const [a, b] = [await start(), await start()];
        const { target } = await binding(a.turn.id);
        await binding(b.turn.id);
        const live = (await service.reconcile(target))!;
        state = "unknown";
        await service.unavailable(live);
        const old = (await current()).recheck_id;
        await service.unavailable(live);
        await sql("update pma_platform.workspace_allocations set recheck_id=null where recheck_id=$1", old);
        expect((await current()).recheck_id).toBeTruthy();
        expect(
            (
                await sql(
                    "select route from pma_platform.bind_workspace($1,null,'local',$2)",
                    w,
                    storage.poolId,
                )
            )[0].route,
        ).toBe("unavailable");
        await Promise.all([finish(a), finish(b)]);
        await expire();
        await service.sweep();
        expect((await current()).phase).toBe("retiring");
        expect(deleted).toBe(0);
        state = "running";
        await service.sweep();
        expect(deleted).toBe(1);
    });
    it("does not retry an uncertain create or turn an empty lookup into physical absence", async () => {
        const a = await start();
        provider.create = async () => {
            createCount++;
            throw Error("response lost");
        };
        await binding(a.turn.id);
        await service.sweep();
        await service.sweep();
        expect(createCount).toBe(1);
        expect((await current()).phase).toBe("starting");
        await finish(a);
        await expire();
        await service.sweep();
        expect((await current()).phase).toBe("retiring");
        expect(deleted).toBe(0);
    });
    it("never reopens a deleted workspace when creation completes late", async () => {
        const { target } = await binding((await start()).turn.id);
        provider.create = async () => {
            await sql("UPDATE pma_platform.workspaces SET deleted_at=now() WHERE workspace_id=$1", w);
            return "late";
        };
        expect(await service.reconcile(target)).toBeUndefined();
        expect(deleted).toBe(1);
        expect(await current()).toBeUndefined();
        await service.sweep();
        expect(
            (await sql("SELECT storage_receipt FROM pma_platform.workspaces WHERE workspace_id=$1", w))[0]
                .storage_receipt,
        ).toBeNull();
    });
    it("admits in-flight workspace calls across Stop and Task completion only while the same lease is valid", async () => {
        const a = await start(), secret = id();
        const server = await startSandboxService({ ...service.options, secret });
        try {
            const client = sandboxClient("http://127.0.0.1:" + server.port, secret);
            const batch = await client.prepare(a);
            if (batch.decision !== "ready") throw Error(batch.decision);
            const issue = (task: number) => {
                const req = request(a, task);
                req.address.id = batch.numbers.pop()!;
                return req;
            };
            const first = issue(17);
            await expect(client.submit(first)).rejects.toThrow("unavailable");
            expect((await client.execute({ ...batch.route, allocation: id() }, first)).decision).toBe("unconfirmed");
            expect((await client.execute(batch.route, first)).decision).toBe("inline");
            expect((await client.execute(batch.route, first)).decision).toBe("unconfirmed");
            const late = issue(18);
            late.address.deadline = Date.now() - 1;
            expect((await client.execute(batch.route, late)).decision).toBe("expired");
            const inFlight = issue(19);
            await sql(`INSERT INTO pi_durable.tasks(session_id,id,conversation_id,kind,status,abort_requested,background,record)
                VALUES($1,19,1,'"pi.tool"','terminal',false,false,'{}')`, a.sessionId);
            await sql("SELECT pma_platform.request_turn_stop($1,$2)", a.sessionId, a.turn.id);
            expect((await client.execute(batch.route, inFlight)).decision).toBe("inline");
            expect((await client.execute(batch.route, inFlight)).decision).toBe("unconfirmed");
            await finish(a);
            expect((await client.execute(batch.route, issue(20))).decision).toBe("fenced");
            expect(sent).toBe(2);
            expect(await sql("select from pma_platform.tool_operations")).toHaveLength(0);
        } finally {
            await server.close();
        }
    });
    it("uses a fresh statement snapshot for each command and honors committed membership revocation", async () => {
        const a = await start(), secret = id();
        const server = await startSandboxService({ ...service.options, secret });
        const lock = await pool.connect();
        try {
            const client = sandboxClient("http://127.0.0.1:" + server.port, secret);
            const batch = await client.prepare(a);
            if (batch.decision !== "ready") throw Error(batch.decision);
            const send = (task: number) => {
                const r = request(a, task);
                r.address.id = batch.numbers.pop()!;
                return client.execute(batch.route, r);
            };
            await lock.query("BEGIN");
            await lock.query("UPDATE pma_platform.tenant_members SET disabled_at=clock_timestamp()");
            expect((await send(23)).decision).toBe("inline");
            await lock.query("COMMIT");
            expect((await send(24)).decision).toBe("stopped");
            expect((await client.prepare(a)).decision).toBe("stopped");
            expect(sent).toBe(1);
        } finally {
            lock.release(true);
            await server.close();
        }
    });

    it("checks the projected operation identity and rejects a conflicting or saved operation", async () => {
        const a = await start(), secret = id();
        const server = await startSandboxService({ ...service.options, secret });
        try {
            const client = sandboxClient("http://127.0.0.1:" + server.port, secret);
            const batch = await client.prepare(a);
            if (batch.decision !== "ready") throw Error(batch.decision);
            let task = 20;
            for (const delta of [{}, { id: id() }, { epoch: "99" }, { deadline: 1 }, { commandHash: "wrong" }]) {
                const r = request(a, ++task);
                r.address.id = batch.numbers.pop()!;
                const { id: op, deadline, epoch, commandHash } = r.address;
                const memo = { id: op, deadline, epoch, commandHash, ...delta };
                await sql(`INSERT INTO pi_durable.tasks(session_id,id,conversation_id,kind,status,abort_requested,background,record)
                    VALUES($1,$2,1,'"pi.tool"','running',false,false,$3)`, a.sessionId, task,
                    JSON.stringify({ memos: { "pma.operation": memo } }));
                expect((await client.execute(batch.route, r)).decision).toBe(task === 21 ? "inline" : "conflict");
            }
            const saved = request(a, ++task);
            saved.address.id = batch.numbers.pop()!;
            await sql(`INSERT INTO pma_platform.tool_operations(session_id,task_id,operation_id,state,content)
                VALUES($1,$2,$3,'completed','{"kind":"delayed","result":"{}"}')`, a.sessionId, task, saved.address.id);
            expect((await client.execute(batch.route, saved)).decision).toBe("conflict");
            expect(sent).toBe(1);
        } finally {
            await server.close();
        }
    });

    it.each(["new lease", "expired", "reserved", "epoch", "retired", "workspace"] as const)(
        "rejects a previously issued number after a change to %s", async (change) => {
            const a = await start(), secret = id();
            const server = await startSandboxService({ ...service.options, secret });
            try {
                const client = sandboxClient("http://127.0.0.1:" + server.port, secret);
                const batch = await client.prepare(a);
                if (batch.decision !== "ready") throw Error(batch.decision);
                const r = request(a);
                r.address.id = batch.numbers.pop()!;
                switch (change) {
                    case "new lease": await sql("UPDATE pma_platform.turns SET lease_id=gen_random_uuid()"); break;
                    case "expired": await sql("UPDATE pma_platform.turns SET lease_until=clock_timestamp()"); break;
                    case "reserved": await sql("UPDATE pma_platform.session_fencing SET epoch_reserved=true"); break;
                    case "epoch": await sql("UPDATE pma_platform.session_fencing SET epoch=epoch+1"); break;
                    case "retired": await sql("UPDATE pma_platform.session_fencing SET retired_at=clock_timestamp()"); break;
                    case "workspace": await sql("UPDATE pma_platform.workspaces SET deleted_at=now() WHERE workspace_id=$1", w); break;
                }
                expect((await client.execute(batch.route, r)).decision).toBe(change === "workspace" ? "stopped" : "fenced");
                expect(sent).toBe(0);
            } finally {
                await server.close();
            }
        },
    );

    it("bounds outstanding numbers per lease and expires them even when they were never used", async () => {
        const a = await start(), b = await start(), secret = id();
        const server = await startSandboxService({ ...service.options, secret });
        const time = vi.spyOn(performance, "now");
        try {
            const client = sandboxClient("http://127.0.0.1:" + server.port, secret);
            const first = await client.prepare(a);
            if (first.decision !== "ready") throw Error(first.decision);
            expect(first.numbers).toHaveLength(8);
            for (let i = 0; i < 3; i++) expect((await client.prepare(a, true)).decision).toBe("ready");
            expect((await client.prepare(a, true)).decision).toBe("unavailable");
            for (let i = 0; i < 3; i++) expect((await client.prepare(a)).decision).toBe("ready");
            expect((await client.prepare(a)).decision).toBe("unavailable");
            expect((await client.prepare(b)).decision).toBe("ready");
            const op = request(a);
            op.address.id = first.numbers[0];
            time.mockReturnValue(performance.now() + 61_000);
            expect((await client.execute(first.route, op)).decision).toBe("unconfirmed");
            expect((await client.prepare(a)).decision).toBe("ready");
            expect(sent).toBe(0);
        } finally {
            time.mockRestore();
            await server.close();
        }
    });
    it("requires fresh numbers after restart and never moves a command to a new allocation", async () => {
        const a = await start(), secret = id();
        const launch = () => startSandboxService({ ...service.options, secret });
        const client = (port: number) => sandboxClient("http://127.0.0.1:" + port, secret);
        const original = await launch();
        const issued = await client(original.port).prepare(a);
        await original.close();
        if (issued.decision !== "ready") throw Error(issued.decision);
        const next = await launch();
        try {
            const receiver = client(next.port);
            const req = request(a);
            req.address.id = issued.numbers.pop()!;
            expect((await receiver.execute(issued.route, req)).decision).toBe("unconfirmed");
            const fresh = await receiver.prepare(a);
            if (fresh.decision !== "ready") throw Error(fresh.decision);
            expect(fresh.route.boot).not.toBe(issued.route.boot);
            expect(fresh.route.allocation).toBe(issued.route.allocation);
            expect((await receiver.execute(fresh.route, req)).decision).toBe("unconfirmed");
            const late = request(a, 18);
            late.address.id = fresh.numbers.pop()!;
            await sql("DELETE FROM pma_platform.sandbox_turn_uses");
            await sql("DELETE FROM pma_platform.workspace_allocations");
            const replacement = await receiver.prepare(a);
            if (replacement.decision !== "ready") throw Error(replacement.decision);
            expect(replacement.route.allocation).not.toBe(fresh.route.allocation);
            expect((await receiver.execute(fresh.route, late)).decision).toBe("unavailable");
            expect((await receiver.execute(replacement.route, late)).decision).toBe("unconfirmed");
            const newTask = request(a, 19);
            newTask.address.id = replacement.numbers.pop()!;
            expect((await receiver.execute(replacement.route, newTask)).decision).toBe("inline");
            expect(sent).toBe(1);
        } finally {
            await next.close();
        }
    });
    it("routes to the existing owner before admission and leaves an ambiguous send unknown", async () => {
        const a = await start(),
            secret = id();
        const server = await startSandboxService({ ...service.options, secret });
        const other = await startSandboxService({
            ...service.options,
            backend: "other",
            secret,
            peers: { local: "http://127.0.0.1:" + server.port },
        });
        try {
            const { target } = await binding(a.turn.id);
            await server.manager.reconcile(target);
            const client = sandboxClient("http://127.0.0.1:" + other.port, secret);
            const direct = sandboxClient("http://127.0.0.1:" + server.port, secret);
            const batch = await client.prepare(a);
            if (batch.decision !== "ready") throw Error(batch.decision);
            expect(batch.route.backend).toBe("local");
            expect(batch.numbers).toHaveLength(8);
            const more = await client.prepare(a, true);
            if (more.decision !== "ready") throw Error(more.decision);
            expect(more.numbers).toHaveLength(32);
            const r = request(a);
            r.address.id = batch.numbers.pop()!;
            provider.execute = async () => {
                sent++;
                state = "unknown";
                throw Error("guest response lost");
            };
            const results = await Promise.all(Array.from({length: 10}, (_, i) =>
                (i % 2 ? client : direct).execute(batch.route, r)));
            expect(results.filter(r => r.decision === "unconfirmed")).toHaveLength(9);
            expect(results.find(r => r.decision === "inline")).toMatchObject({
                reply: { isError: true, text: expect.stringContaining("Outcome unknown") },
            });
            await expect.poll(async () => (await current()).recheck_id).toBeTruthy();
            expect(await sql("select from pma_platform.tool_operations")).toHaveLength(0);
            expect(sent).toBe(1);
        } finally {
            await other.close();
            await server.close();
        }
    });
});
