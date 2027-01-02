import { EventEmitter, once } from "node:events";
import { setTimeout as delay } from "node:timers/promises";
import { ControlError } from "./tenant-control.ts";
import { DatabaseError, type Pool, type PoolClient } from "pg";
import { verifyMount, type Instance, type SandboxProvider } from "./sandbox-provider.ts";
import { WorkspaceStorage, type Volume } from "./workspace-storage.ts";
import type { SandboxPrice } from "./sandbox-metering.ts";
import { inTransaction } from "./postgres.ts";

type Allocation = {
    allocation_id: string;
    workspace_id: string;
    tenant_id: string;
    assigned_user_id: string;
    phase: "reserved" | "starting" | "ready" | "retiring" | "upload";
    instance_id: string | null;
    recheck_id: string | null;
    storage_receipt: string | null;
    deleted_at: Date | null;
};
export type FileOwner = { tenantId: string; userId: string; workspaceId: string };
export type ManagerOptions = {
    pool: Pool;
    storage: WorkspaceStorage;
    provider: SandboxProvider;
    price?: SandboxPrice;
    backend: string;
    onError?: (message: string) => void;
};

const allocationSql =
    "SELECT a.*, w.storage_receipt,w.deleted_at,w.tenant_id,w.assigned_user_id FROM pma_platform.workspace_allocations a " +
    "JOIN pma_platform.workspaces w USING(workspace_id) WHERE backend_id=$1 AND storage_pool_id=$2 AND allocation_id=$3";

type Budget = { free: number; waiting: Set<(admit: boolean) => void> };
const budget = (free: number): Budget => ({ free, waiting: new Set() });
type BackgroundScan = "full" | "changes";

export class ResourceManager {
    readonly options: ManagerOptions;
    private readonly running = new Map<string, Promise<Instance | undefined>>();
    private readonly cleaning = new Map<string, Promise<void>>();
    private readonly preparing = new Set<Promise<unknown>>();
    private readonly notifications: boolean;
    private readonly slow: Budget;
    private readonly preparation: Budget;
    private cleanupFirst = false;
    private listener?: PoolClient;
    private timer?: NodeJS.Timeout;
    private discovery?: NodeJS.Timeout;
    private pending?: BackgroundScan;
    private sweeping?: Promise<void>;
    private readonly attempted = new Set<string>();
    private stopping = false;
    private readonly changes = new EventEmitter().setMaxListeners(0);
    private cleanupCursor: string | null = null;
    private cursor: string | null = null;

    constructor(options: ManagerOptions) {
        if (!/^[a-zA-Z0-9_.-]{1,100}$/.test(options.backend)) throw Error("Invalid backend identity");
        const max = options.pool.options.max ?? 10;
        if (!Number.isSafeInteger(max) || max < 2) throw Error("Sandbox requires at least two pool connections");
        this.notifications = max >= 3;
        // Reserve LISTEN and two short queries (one for very small pools).
        const available = max - Number(this.notifications) - (max >= 5 ? 2 : 1);
        this.slow = budget(Math.min(4, Math.ceil(available / 2)));
        this.preparation = available === 1 ? this.slow : budget(available - this.slow.free);
        this.options = options;
    }

    async start() {
        await this.options.storage.check();
        if (this.notifications) await this.listen();
        this.timer = setInterval(() => this.wake(), 1000);
        this.wake();
    }

    async waitForChange(id: string, ms: number) {
        const signal = AbortSignal.timeout(ms);
        try {
            await once(this.changes, id, { signal });
            return true;
        } catch (e) {
            if (!signal.aborted) throw e;
            return false;
        }
    }

    private async listen() {
        const client = await this.options.pool.connect();
        this.listener = client;
        client.on("notification", (msg) => {
            if (msg.payload) {
                this.attempted.delete(msg.payload);
                this.changes.emit(msg.payload);
            }
            // Keep the first deadline even if changes arrive continuously.
            if (!this.stopping) this.discovery ??= setTimeout(() => this.wake("changes"), 50);
        });
        client.on("error", () => {
            if (this.listener === client) {
                this.listener = undefined;
                client.release(true);
                this.options.onError?.("Allocation listener disconnected. Using reconciliation.");
            }
        });
        try {
            await client.query("LISTEN pma_allocation");
        } catch (e) {
            if (this.listener === client) {
                this.listener = undefined;
                client.release(true);
            }
            throw e;
        }
    }

    private wake(mode: BackgroundScan = "full") {
        if (this.stopping) return;
        if (this.sweeping) {
            // A hint can arrive after its query's snapshot. A clock tick also covers those hints.
            if (this.pending !== "full") this.pending = mode;
            return;
        }
        clearTimeout(this.discovery);
        this.discovery = undefined;
        this.sweeping = this.scan(mode)
            .catch(() => this.options.onError?.("Resource reconciliation failed"))
            .finally(() => {
                this.sweeping = undefined;
                const next = this.pending;
                this.pending = undefined;
                if (next) this.wake(next);
            });
    }

    async close() {
        this.stopping = true;
        clearInterval(this.timer);
        clearTimeout(this.discovery);
        for (const limit of [this.slow, this.preparation]) {
            for (const resume of limit.waiting) resume(false);
        }
        await this.sweeping;
        const listener = this.listener;
        this.listener = undefined;
        listener?.release(true);
        await Promise.allSettled([...this.running.values(), ...this.cleaning.values(), ...this.preparing]);
        await this.options.provider.close();
    }

    sweep() {
        return this.scan("explicit");
    }

    private async scan(mode: BackgroundScan | "explicit") {
        if (mode === "full") {
            this.attempted.clear();
            if (this.notifications && !this.listener && !this.stopping) await this.listen();
        }
        if (mode !== "changes") {
            for (let i = 0; i < 8 && !this.stopping; i++) {
                const batch = await this.options.pool.query("SELECT * FROM pma_platform.expire_sandbox_uses()");
                if (!batch.rowCount) break;
            }
        }
        const background = mode !== "explicit";
        // Alternate first choice so even a single free slot can serve both kinds of work.
        if (background && !this.slow.free) return;
        if (background) this.cleanupFirst = !this.cleanupFirst;
        if (background && this.cleanupFirst) {
            await this.scanDeleted(true);
            await this.scanAllocations(true);
        } else {
            await this.scanAllocations(background);
            await this.scanDeleted(background);
        }
    }

    // An unrelated hint shouldn't retry a failed job before the next clock tick.
    private firstAttempt(id: string) {
        if (this.attempted.has(id)) return false;
        this.attempted.add(id);
        return true;
    }

    private async scanAllocations(background: boolean) {
        if (this.stopping || (background && !this.slow.free)) return;
        const { pool, backend } = this.options;
        const { rows } = await pool.query<{ allocation_id: string }>(
            "SELECT allocation_id FROM pma_platform.workspace_allocations WHERE backend_id=$1 " +
                "AND (phase IN ('reserved','starting','retiring','upload') OR recheck_id IS NOT NULL) " +
                "AND ($2::uuid IS NULL OR allocation_id>$2) ORDER BY allocation_id LIMIT 32",
            [backend, this.cursor],
        );
        if (background) {
            for (const row of rows) {
                if (!this.slow.free || this.stopping) return;
                this.cursor = row.allocation_id;
                if (this.firstAttempt(row.allocation_id)) void this.reconcile(row.allocation_id);
            }
        } else {
            for (let i = 0; i < rows.length && !this.stopping; i += 4)
                await Promise.all(rows.slice(i, i + 4).map((r) => this.reconcile(r.allocation_id)));
        }
        this.cursor = rows.length === 32 ? rows.at(-1)!.allocation_id : null;
    }

    private async scanDeleted(background: boolean) {
        if (this.stopping || (background && !this.slow.free)) return;
        const { pool, storage } = this.options;
        const { rows } = await pool.query<{ workspace_id: string }>(
            "SELECT workspace_id FROM pma_platform.workspaces w WHERE storage_pool_id=$1 AND deleted_at IS NOT NULL " +
                "AND NOT EXISTS (SELECT FROM pma_platform.workspace_allocations a WHERE a.workspace_id=w.workspace_id) " +
                "AND ($2::text IS NULL OR w.workspace_id>$2) ORDER BY workspace_id LIMIT 16",
            [storage.poolId, this.cleanupCursor],
        );
        for (const { workspace_id: id } of rows) {
            if (this.stopping || (background && !this.slow.free)) return;
            if (background) {
                this.cleanupCursor = id;
                if (!this.firstAttempt(id)) continue;
            }
            let job = this.cleaning.get(id);
            if (!job) {
                job = this.limited(this.slow, 8000, () => this.cleanup(id))
                    .catch(() => this.options.onError?.("Workspace cleanup still pending"))
                    .finally(() => this.cleaning.delete(id));
                this.cleaning.set(id, job);
            }
            if (!background) await job;
        }
        this.cleanupCursor = rows.length === 16 ? rows.at(-1)!.workspace_id : null;
    }

    // A command-free binding can back off on contention. Release before any external wait.
    async prepare<T>(run: () => Promise<T>): Promise<T | undefined> {
        const job = this.limited(this.preparation, 250, run);
        this.preparing.add(job);
        try {
            return await job;
        } catch (error) {
            if (error instanceof DatabaseError && error.code === "55P03") return;
            throw error;
        } finally {
            this.preparing.delete(job);
        }
    }

    // Acquire before even the initial load. Hand the slot directly to the oldest waiter.
    // Dropping an HTTP wait never cancels a running operation or releases its connection.
    private async limited<T>(limit: Budget, waitMs: number, run: () => Promise<T>): Promise<T | undefined> {
        if (this.stopping || limit.waiting.size >= 32) return;
        if (limit.free) limit.free--;
        else {
            const admitted = await new Promise<boolean>((resolve) => {
                const resume = (admit: boolean) => {
                    clearTimeout(timer);
                    limit.waiting.delete(resume);
                    resolve(admit);
                };
                const timer = setTimeout(resume, waitMs, false);
                limit.waiting.add(resume);
            });
            if (!admitted) return;
        }
        try {
            if (!this.stopping) return await run();
        } finally {
            const next = limit.waiting.values().next().value;
            if (next) next(true);
            else limit.free++;
        }
    }

    // A manager or its publishing helper may outlive the advisory lock's PG connection.
    private async withStorageLock<T>(w: string, run: (fd: number) => Promise<T>) {
        const guard = await this.options.storage.lock(w);
        if (!guard) return;
        try {
            return await run(guard.fd);
        } finally {
            await guard.close();
        }
    }

    // Serialize provider reconciliation across service restarts.
    // No database transaction spans an external call.
    private async exclusive<T>(w: string, run: (db: PoolClient) => Promise<T>) {
        const db = await this.options.pool.connect();
        let discard = false;
        const onError = () => {
            discard = true;
        };
        db.on("error", onError);
        try {
            if (
                !(await db.query("SELECT pg_try_advisory_lock(hashtextextended($1, 52)) AS ok", [w])).rows[0].ok
            )
                return;
            try {
                await db.query("SET synchronous_commit=on");
                return await run(db);
            } finally {
                try {
                    await db.query("SELECT pg_advisory_unlock(hashtextextended($1, 52))", [w]);
                    await db.query("RESET synchronous_commit");
                } catch {
                    discard = true;
                }
            }
        } finally {
            db.off("error", onError);
            db.release(discard);
        }
    }

    private async cleanup(w: string) {
        const { storage } = this.options;
        await this.withStorageLock(w, () => this.exclusive(w, async (db) => {
            const eligible = " WHERE workspace_id=$1 AND deleted_at IS NOT NULL AND storage_pool_id=$2 " +
                "AND NOT EXISTS (SELECT FROM pma_platform.workspace_allocations WHERE workspace_id=$1)";
            const {
                rows: [row],
            } = await db.query<{ storage_receipt: string | null }>(
                "SELECT storage_receipt FROM pma_platform.workspaces" + eligible,
                [w, storage.poolId],
            );
            if (!row) return;
            const receipt = row.storage_receipt ?? await storage.preparedReceipt(w);
            if (receipt && !row.storage_receipt) {
                // First preparation may have lost its PG acknowledgement. Pin the recovered identity before rm.
                const saved = await db.query(
                    "UPDATE pma_platform.workspaces SET storage_receipt=$3" + eligible + " AND storage_receipt IS NULL",
                    [w, storage.poolId, receipt],
                );
                if (!saved.rowCount) return;
            }
            const evidence = receipt ? await storage.deletion({ workspaceId: w, receipt }) : undefined;
            if (evidence && !evidence.confirmed) {
                await storage.destroy(w, receipt);
                await evidence.record();
            }
            const settled = await db.query(
                "UPDATE pma_platform.workspaces SET storage_pool_id=NULL,storage_receipt=NULL" +
                    eligible + " AND storage_receipt IS NOT DISTINCT FROM $3",
                [w, storage.poolId, receipt],
            );
            if (settled.rowCount === 1) await evidence?.forget();
        }));
    }

    async load(id: string, db: Pool | PoolClient = this.options.pool) {
        const { backend, storage } = this.options;
        return (await db.query<Allocation>(allocationSql, [backend, storage.poolId, id])).rows[0] as
            | Allocation
            | undefined;
    }

    async withUpload<T>(owner: FileOwner, publish: (volume: Volume, lock: number) => Promise<T>): Promise<T> {
        const until = Date.now() + 5000;
        do {
            const result = await this.withStorageLock(owner.workspaceId, async lock => {
                const route = await this.reserveUpload(owner);
                if (route.route === "wait") return route;
                try {
                    return { value: await publish(route.volume, lock) };
                } finally {
                    if (route.allocation) await this.finishUpload(route.allocation, owner.workspaceId);
                }
            });
            if (!result) await delay(50);
            else if ("value" in result) return result.value;
            else await this.waitForChange(result.id, Math.min(750, Math.max(1, until - Date.now())));
        } while (!this.stopping && Date.now() < until);
        throw Error("Workspace busy");
    }

    private async reserveUpload(
        owner: FileOwner,
    ): Promise<{ route: "publish"; allocation?: string; volume: Volume } | { route: "wait"; id: string }> {
        const { pool, backend, storage } = this.options;
        const w = owner.workspaceId;
        const route = await this.prepare(() => inTransaction(pool, "write", async (db) => {
            await db.query("SET LOCAL lock_timeout='150ms'");
            const checked = await db.query(
                "SELECT FROM pma_platform.tenant_members m JOIN pma_platform.workspaces w " +
                    "ON (m.tenant_id,m.user_id)=(w.tenant_id,w.assigned_user_id) " +
                    "WHERE w.workspace_id=$1 AND m.tenant_id=$2 AND m.user_id=$3 " +
                    "AND w.deleted_at IS NULL AND m.disabled_at IS NULL FOR SHARE OF m",
                [w, owner.tenantId, owner.userId],
            );
            if (!checked.rowCount) throw new ControlError(404);
            return (
                await db.query("SELECT * FROM pma_platform.bind_workspace($1,NULL,$2,$3)", [
                    w,
                    backend,
                    storage.poolId,
                ])
            ).rows[0];
        }));
        if (!route) return { route: "wait", id: w };
        if (route.route === "wait") return { route: "wait", id: route.target };
        if (route.route === "guest") {
            const { rows: [item] } = await pool.query<{ storage_receipt: string }>(
                `SELECT w.storage_receipt FROM pma_platform.workspaces w
                 JOIN pma_platform.workspace_allocations a USING (workspace_id)
                 WHERE w.workspace_id=$1 AND w.storage_pool_id=$2 AND w.deleted_at IS NULL
                   AND w.tenant_id=$3 AND w.assigned_user_id=$4 AND a.allocation_id=$5 AND a.instance_id=$6
                   AND a.phase='ready' AND a.recheck_id IS NULL`,
                [w, storage.poolId, owner.tenantId, owner.userId, route.target, route.instance],
            );
            if (!item?.storage_receipt) throw Error("Workspace unavailable");
            return { route: "publish", volume: await storage.volume(w, item.storage_receipt) };
        }
        if (route.route !== "direct" && route.route !== "initialize") throw Error("Workspace unavailable");
        try {
            const item = await this.load(route.target);
            if (!item || item.phase !== "upload" || item.workspace_id !== w || item.deleted_at)
                throw Error("Upload no longer authorized");
            const volume = await storage.volume(w, item.storage_receipt);
            if (!item.storage_receipt)
                await inTransaction(pool, "write", async (db) => {
                    const checked = await db.query(
                        "UPDATE pma_platform.workspaces w SET storage_receipt=$2 WHERE w.workspace_id=$1 " +
                            "AND (storage_receipt IS NULL OR storage_receipt=$2) AND deleted_at IS NULL " +
                            "AND EXISTS (SELECT FROM pma_platform.workspace_allocations WHERE workspace_id=$1 AND allocation_id=$3 AND phase='upload')",
                        [w, volume.receipt, route.target],
                    );
                    if (!checked.rowCount) throw Error("Upload no longer authorized");
                });
            return { route: "publish", allocation: route.target, volume };
        } catch (e) {
            await this.finishUpload(route.target, w);
            throw e;
        }
    }

    private async finishUpload(id: string, w: string) {
        return inTransaction(
            this.options.pool,
            "write",
            async (db) =>
                (
                    await db.query(
                        "DELETE FROM pma_platform.workspace_allocations a USING pma_platform.workspaces w " +
                            "WHERE a.allocation_id=$1 AND a.backend_id=$2 AND a.phase='upload' AND a.workspace_id=$3 " +
                            "AND w.workspace_id=a.workspace_id AND w.storage_pool_id=$4",
                        [id, this.options.backend, w, this.options.storage.poolId],
                    )
                ).rowCount === 1,
        );
    }

    async unavailable(target: Instance) {
        await this.options.pool.query(
            "UPDATE pma_platform.workspace_allocations SET recheck_id=gen_random_uuid() " +
                "WHERE allocation_id=$1 AND backend_id=$2 AND instance_id=$3",
            [target.allocation, this.options.backend, target.instance],
        );
    }

    reconcile(id: string): Promise<Instance | undefined> {
        const existing = this.running.get(id);
        if (existing) return existing;
        if (this.stopping || this.slow.waiting.size >= 32) return Promise.resolve(undefined);
        const job = this.limited(this.slow, 8000, () => this.manage(id))
            .catch(() => {
                this.options.onError?.("Sandbox verification pending for allocation " + id);
                return undefined;
            })
            .finally(() => this.running.delete(id));
        this.running.set(id, job);
        return job;
    }

    private async retire(db: PoolClient, row: Allocation, target: Instance, inspected: boolean): Promise<undefined> {
        const { provider, backend, storage } = this.options;
        const evidence = await storage.deletion({ ...target, backend, workspaceId: row.workspace_id });
        if (evidence.confirmed) await provider.verifyDeletion?.(target);
        else {
            if (!inspected && await provider.inspect(target) === "unknown") return;
            // Recheck the exact target without publishing another hint on every failed deletion.
            const match = " WHERE allocation_id=$1 AND instance_id=$2 AND backend_id=$3 " +
                "AND recheck_id IS NOT DISTINCT FROM $4 AND workspace_id=$5";
            const closing = await db.query(
                row.phase === "retiring" && !row.recheck_id
                    ? "SELECT FROM pma_platform.workspace_allocations" + match + " AND phase='retiring' FOR UPDATE"
                    : "UPDATE pma_platform.workspace_allocations SET phase='retiring',recheck_id=NULL" + match,
                [target.allocation, target.instance, backend, row.recheck_id, row.workspace_id],
            );
            if (!closing.rowCount) return;
            await provider.destroy(target, "retain");
            await evidence.record();
        }
        const settled = await db.query(
            "DELETE FROM pma_platform.workspace_allocations a USING pma_platform.workspaces w " +
                "WHERE a.allocation_id=$1 AND a.instance_id=$2 AND a.backend_id=$3 AND a.phase='retiring' " +
                "AND a.workspace_id=$4 AND w.workspace_id=a.workspace_id AND w.storage_pool_id=$5",
            [target.allocation, target.instance, backend, row.workspace_id, storage.poolId],
        );
        if (settled.rowCount === 1) {
            await provider.forgetReceipt?.(target);
            await evidence.forget();
        }
    }

    private async manage(id: string) {
        const { provider, backend, storage } = this.options;
        const initial = await this.load(id);
        if (!initial) return;
        if (initial.phase === "upload") {
            await this.withStorageLock(initial.workspace_id, () => this.finishUpload(id, initial.workspace_id));
            return;
        }
        const reconcile = () => this.exclusive(initial.workspace_id, async (db) => {
            const row = await this.load(id, db);
            if (!row || row.workspace_id !== initial.workspace_id || row.phase === "upload") return;
            const w = row.workspace_id;
            if (row.phase === "ready" && !row.recheck_id) return { allocation: id, instance: row.instance_id! };
            if (row.phase === "retiring" && row.instance_id)
                return this.retire(db, row, { allocation: id, instance: row.instance_id }, false);

            let instance = row.instance_id;
            let verified = false;
            if (row.phase === "reserved") {
                if (initial.phase !== "reserved" || row.deleted_at) return;
                const volume = await storage.volume(w, row.storage_receipt);
                volume.skills = await storage.userSkills(row.tenant_id, row.assigned_user_id);
                if (!row.storage_receipt)
                    await db.query(
                        "UPDATE pma_platform.workspaces SET storage_receipt=$3 WHERE workspace_id=$1 AND storage_pool_id=$2 AND storage_receipt IS NULL",
                        [w, storage.poolId, volume.receipt],
                    );
                const issued = await db.query(
                    "UPDATE pma_platform.workspace_allocations a SET phase='starting' FROM pma_platform.workspaces w " +
                        "WHERE a.allocation_id=$1 AND a.backend_id=$2 AND a.phase='reserved' AND w.workspace_id=a.workspace_id " +
                        "AND w.storage_receipt=$3 AND w.deleted_at IS NULL AND a.recheck_id IS NULL RETURNING a.allocation_id",
                    [id, backend, volume.receipt],
                );
                if (!issued.rowCount) return;
                instance = await provider.create(id, volume);
            } else if (!instance) {
                instance = (await provider.find(id)) ?? null;
                if (!instance || !row.storage_receipt) return;
                // A name lookup alone cannot authorize ownership, even for cleanup.
                const original = await storage.volume(w, row.storage_receipt);
                original.skills = await storage.userSkills(row.tenant_id, row.assigned_user_id, false);
                if (!original.skills) return;
                await verifyMount(provider, { allocation: id, instance }, original);
                verified = true;
            }
            const target = { allocation: id, instance };
            const state = await provider.inspect(target);
            if (state === "unknown") return;
            if (!row.instance_id) {
                const saved = await db.query(
                    "UPDATE pma_platform.workspace_allocations SET instance_id=$2 WHERE allocation_id=$1 AND instance_id IS NULL " +
                        "AND backend_id=$3 AND phase IN ('starting','retiring')",
                    [id, instance, backend],
                );
                if (!saved.rowCount) return;
            }
            const current = await this.load(id, db);
            if (!current || current.instance_id !== instance) return;
            if (state === "stopped" || current.phase === "retiring")
                return this.retire(db, row, target, true);
            if (!current.storage_receipt) return;
            const volume = await storage.volume(w, current.storage_receipt);
            if (!verified) {
                volume.skills = await storage.userSkills(row.tenant_id, row.assigned_user_id, false);
                if (!volume.skills) return;
                await verifyMount(provider, target, volume);
            }
            const spec = { ...(state === "running" ? {} : state), price: this.options.price };
            const ready = await db.query(
                "SELECT pma_platform.activate_sandbox($1,$2,$3,$4,$5) AS ok",
                [id, instance, backend, row.recheck_id, spec],
            );
            return ready.rows[0].ok ? target : undefined;
        });
        return initial.phase === "reserved" ? this.withStorageLock(initial.workspace_id, reconcile) : reconcile();
    }
}
