import type { Pool } from "pg";
import { inTransaction } from "./postgres.ts";
import { schedules } from "./schedules.ts";
import { activeAgentReader, type SessionLease } from "./session-leases.ts";

export async function readPlans(pool: Pool, lease: SessionLease) {
    return inTransaction(pool, "snapshot", async (db) => {
        const access = await db.query(
            `SELECT ${activeAgentReader} AND (s.tenant_id IS NULL OR s.schedule_enabled)`,
            [lease.sessionId, lease.leaseId, lease.epoch],
        );
        if (!access.rowCount) throw Error("Schedules unavailable");
        return schedules(db, lease.sessionId);
    });
}
