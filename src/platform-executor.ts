import { DatabaseError, Pool, type PoolClient } from "pg";
import type { PlatformOperation } from "./platform-command.ts";
import { inTransaction } from "./postgres.ts";
import { manageSchedule } from "./schedules.ts";
import { ScheduleError } from "./schedule-time.ts";

type Pending = { session_id: string; task_id: string; operation_id: string; plan: PlatformOperation | null };
type Result = { text: string; isError: boolean; details?: unknown };

async function executeSchedule(db: PoolClient, row: Pending, op: PlatformOperation): Promise<Result> {
    const { session_id: session, operation_id: id } = row;
    await db.query(`
        SELECT FROM pma_platform.tenant_members m JOIN pma_platform.sessions s
          ON (s.tenant_id,s.assigned_user_id)=(m.tenant_id,m.user_id) WHERE s.session_id=$1 FOR SHARE OF m
    `, [session]);
    await db.query("SELECT FROM pma_platform.session_fencing WHERE session_id=$1 FOR UPDATE", [session]);
    const access = await db.query(`
        SELECT FROM pma_platform.sessions s JOIN pma_platform.session_fencing f USING (session_id)
        WHERE s.session_id=$1 AND f.retired_at IS NULL AND pma_platform.available(s)
            AND (s.tenant_id IS NULL OR s.schedule_enabled)
            AND NOT pma_platform.edit_pending(s.session_id)
    `, [session]);
    if (!access.rowCount) return { text: "Schedules unavailable.", isError: true };
    const result = await manageSchedule(db, session, op.arguments, Date.now(), id, op.fireAt);
    return { text: JSON.stringify(result), isError: false };
}

export function executeNextCommand(pool: Pool): Promise<boolean> {
    return claimAndExecute(pool, {});
}

type Scan = { after?: [string, string] };

function claimAndExecute(pool: Pool, scan: Scan): Promise<boolean> {
    return inTransaction(pool, "write", async db => {
        const { rows: [row] } = await db.query<Pending>(`
            SELECT session_id,task_id,operation_id,
                   CASE WHEN content->>'tool'='schedule' THEN content END AS plan
            FROM pma_platform.tool_operations
            WHERE state='pending' ${scan.after ? "AND (session_id, task_id) > ($1, $2)" : ""}
            ORDER BY session_id, task_id LIMIT 1 FOR UPDATE SKIP LOCKED
        `, scan.after);
        if (!row) return false;
        scan.after = [row.session_id, row.task_id];
        const address = [row.session_id, row.task_id, row.operation_id];
        await db.query("SET LOCAL lock_timeout='2s'; SAVEPOINT command");
        let result: Result;
        try {
            if (!row.plan) {
                await db.query(`SELECT pma_platform.finish_platform_command(
                    $1,$2,$3,pma_platform.apply_agent_command($1,$2,$3)::text)`, address);
                return true;
            }
            result = await executeSchedule(db, row, row.plan);
        } catch (error) {
            const invalid = error instanceof DatabaseError && ["23505", "23514", "PMA07"].includes(error.code ?? "");
            if (!(error instanceof ScheduleError) && !invalid) throw error;
            await db.query("ROLLBACK TO command");
            result = { text: error instanceof ScheduleError ? error.message : "Platform command rejected.", isError: true };
        }
        await db.query("SELECT pma_platform.finish_platform_command($1,$2,$3,$4)", [...address, JSON.stringify(result)]);
        return true;
    });
}

export function startPlatformCommands(databaseUrl: string, onError?: (error: unknown) => void) {
    const pool = new Pool({ connectionString: databaseUrl, max: 4, connectionTimeoutMillis: 2000, statement_timeout: 10000 });
    pool.on("error", error => onError?.(error));
    const active = new Set<Promise<void>>();
    let stopped = false, again = false;
    async function run() {
        // A rolled-back row stays pending for the next sweep. Keep unrelated work moving.
        const scan: Scan = {};
        while (!stopped) {
            const before = scan.after;
            try {
                if (!await claimAndExecute(pool, scan)) return;
            } catch (error) {
                onError?.(error);
                if (before === scan.after) return;
            }
        }
    }
    function wake() {
        if (stopped) return;
        if (active.size >= 4) { again = true; return; }
        const work = run().finally(() => {
            active.delete(work);
            if (again) { again = false; wake(); }
        });
        active.add(work);
    }
    const timer = setInterval(wake, 1000);
    wake();
    return { wake, async close() {
        stopped = true;
        clearInterval(timer);
        await Promise.all(active);
        await pool.end();
    } };
}
