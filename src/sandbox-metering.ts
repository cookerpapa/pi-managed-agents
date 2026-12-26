import { parseArgs } from "node:util";
import type { Pool, PoolClient } from "pg";
import { Type, type Static } from "typebox";
import { Value } from "typebox/value";
import { UsageError, utc, uuid } from "./model-usage.ts";

const rate = Type.Number({ minimum: 0, maximum: 1_000_000 });
const schema = Type.Object({
    revision: Type.String({ pattern: "^[a-zA-Z0-9_.-]{1,80}$" }),
    vcpuHour: rate,
    gibHour: rate,
}, { additionalProperties: false });
export type SandboxPrice = Static<typeof schema>;

export function sandboxPrice(raw?: string): SandboxPrice | undefined {
    if (raw === undefined) return;
    let price: unknown;
    try { price = JSON.parse(raw); } catch {}
    if (!Value.Check(schema, price)) throw new UsageError("Invalid PMA_SANDBOX_PRICE");
    return price;
}

export async function sandboxReport(pool: Pool, args: string[]) {
    const arg = { type: "string" } as const;
    const { values: { tenant, from, to, user, workspace } } = parseArgs({
        args, options: { tenant: arg, from: arg, to: arg, user: arg, workspace: arg },
    });
    if (!Value.Check(uuid, tenant) || !from || !to || utc(from) >= utc(to) ||
        (user !== undefined && !Value.Check(uuid, user)) || (workspace !== undefined && !Value.Check(uuid, workspace)))
        throw new UsageError("Expected --tenant, --from and --to with valid filters");
    return (await pool.query(`
        SELECT workspace_id,backend_id,revision,count(DISTINCT allocation_id) AS allocations,
            sum(seconds) AS service_seconds, round(sum(vcpu_hours),9) AS vcpu_hours,
            round(sum(gib_hours),9) AS gib_hours,round(sum(estimated_usd),12) AS estimated_usd,
            count(*) FILTER (WHERE estimated_usd IS NULL) AS unpriced_periods
        FROM pma_platform.sandbox_usage($1,$2,$3,$4,$5)
        GROUP BY workspace_id,backend_id,revision ORDER BY workspace_id,backend_id,revision`,
        [tenant, from, to, user, workspace?.toLowerCase()])).rows;
}

export async function sandboxStatus(db: PoolClient, tenant: string, user: string, workspace: string) {
    return (await db.query(`
        SELECT a.allocation_id AS "allocationId",
            CASE WHEN a.phase IS NULL THEN 'stopped' WHEN a.phase='ready' AND a.recheck_id IS NOT NULL
              THEN 'unavailable' ELSE a.phase END AS phase,
            EXISTS (SELECT FROM pma_platform.sandbox_turn_uses u
                WHERE u.allocation_id=a.allocation_id AND u.release_at IS NULL) AS busy,
            pma_platform.sandbox_deadline(a.allocation_id) AS "releaseAt",statement_timestamp() AS "observedAt",
            p.cpu_milli AS "cpuMilli",p.memory_mib AS "memoryMib",
            usage.seconds,usage.usd
        FROM pma_platform.workspaces w
        LEFT JOIN pma_platform.workspace_allocations a ON a.workspace_id=w.workspace_id AND a.phase<>'upload'
        LEFT JOIN pma_platform.sandbox_service_periods p ON p.allocation_id=a.allocation_id AND p.ended_at IS NULL
        LEFT JOIN LATERAL (
            SELECT floor(sum(seconds))::int AS seconds,
                CASE WHEN bool_and(estimated_usd IS NOT NULL) THEN round(sum(estimated_usd),8) END AS usd
            FROM pma_platform.sandbox_usage($1,'-infinity','infinity',$2,$3,a.allocation_id)
            WHERE a.allocation_id IS NOT NULL
        ) usage ON true
        WHERE w.tenant_id=$1 AND w.assigned_user_id=$2 AND w.workspace_id=$3 AND w.deleted_at IS NULL`,
        [tenant, user, workspace])).rows[0];
}
