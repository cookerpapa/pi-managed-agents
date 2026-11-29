import { sql, type Kysely, type Transaction } from "kysely";
import type { Database } from "@pi-cloud/database";
import {
  TOOL_RETENTION_REUSE_MAX_MS,
  SESSION_ACTIVITY_FRESH_MS,
  type PhysicalResourceUse,
} from "@pi-cloud/protocol";

/** Deadline is resource policy, not an observation of physical existence. */
export async function recordResourceUse(
  database: Kysely<Database>,
  domain: string,
  uses: readonly PhysicalResourceUse[],
): Promise<number> {
  if (!uses.length) return 0;
  const payload = JSON.stringify(
    uses.map((use) => ({ ...use, observedAt: new Date(use.observedAt).toISOString() })),
  );
  const result = await sql<{ changed: string }>`with input as materialized (
    select kind,"tenantId"::uuid as tenant,id::uuid as id,max("observedAt") as at
    from jsonb_to_recordset(${payload}::jsonb) as t(kind text,"tenantId" text,id text,"observedAt" timestamptz)
    where "observedAt" between clock_timestamp()-${SESSION_ACTIVITY_FRESH_MS}*interval '1 millisecond' and clock_timestamp()+interval '5 seconds'
    group by kind,"tenantId"::uuid,id::uuid
  ), workspace_use as (
    update workspace_runtimes r set idle_expires_at=greatest(r.idle_expires_at,i.at+(r.creation_spec->>'retentionWindowMs')::bigint*interval '1 millisecond')
    from input i where i.kind='workspace' and r.workspace_runtime_id=i.id and r.tenant_id=i.tenant
      and r.sandbox_domain_id=${domain} and r.state='allocated' and not r.allocation_closed
      and r.idle_expires_at<i.at+(r.creation_spec->>'retentionWindowMs')::bigint*interval '1 millisecond'
    returning 1
  ), terminal_use as (
    update workspace_terminal_sessions r set idle_expires_at=greatest(r.idle_expires_at,i.at+(r.creation_spec->>'retentionWindowMs')::bigint*interval '1 millisecond')
    from input i where i.kind='terminal' and r.terminal_id=i.id and r.tenant_id=i.tenant
      and r.sandbox_domain_id=${domain} and r.state='active' and not r.allocation_closed
      and r.idle_expires_at<i.at+(r.creation_spec->>'retentionWindowMs')::bigint*interval '1 millisecond'
    returning 1
  ) select ((select count(*) from workspace_use)+(select count(*) from terminal_use))::text as changed`.execute(
    database,
  );
  return Number(result.rows[0]!.changed);
}

/** Called inside the existing resource owner's transaction. Workspace admission
 * locks first, then allocation rows, matching reserve/reuse lock order. */
export async function claimIdleExpiry(
  tx: Transaction<Database>,
  domain: string,
  owner: string,
  kind: "workspace" | "terminal",
  limit: number,
) {
  const table = kind === "workspace" ? "workspace_runtimes" : "workspace_terminal_sessions";
  const key = kind === "workspace" ? "workspace_runtime_id" : "terminal_id";
  const state = kind === "workspace" ? "allocated" : "active";
  const due = () =>
    tx
      .selectFrom(table)
      .selectAll()
      .where("sandbox_domain_id", "=", domain)
      .where("owner_instance_id", "=", owner)
      .where("state", "=", sql.lit(state))
      .where("allocation_closed", "=", sql.lit(false))
      .where("idle_expires_at", "<=", sql<Date>`statement_timestamp()`);
  // Lock skipping happens before LIMIT, so a busy old Workspace cannot starve
  // later due allocations. A fresh statement below rechecks renewals.
  const { rows: locked } = await sql<{ id: string }>`
    select w.id from ${sql.table(table)} r join workspaces w on w.id=r.workspace_id
    where r.sandbox_domain_id=${domain} and r.owner_instance_id=${owner}::uuid
      and r.state=${sql.lit(state)} and not r.allocation_closed and r.idle_expires_at<=statement_timestamp()
    order by r.idle_expires_at,r.${sql.ref(key)} limit ${limit}
    for update of w skip locked`.execute(tx);
  if (!locked.length) return [];
  const rows = await due()
    .where(
      "workspace_id",
      "in",
      locked.map((r) => r.id),
    )
    .orderBy("idle_expires_at")
    .limit(limit)
    .forUpdate()
    .skipLocked()
    .execute();
  const ids = rows.map((r) => (r as unknown as Record<string, string>)[key]!);
  if (!ids.length) return [];
  await sql`update ${sql.table(table)} set state='cleaning',allocation_closed=true,
    failure_code='runtime_idle_expired',updated_at=clock_timestamp()
    where ${sql.ref(key)}=any(${ids}::uuid[])`.execute(tx);
  // The existing allocation-close trigger fences all related Tool bindings.
  return rows;
}

// Only trusted execution calls this path after admission. Lock in a stable
// order and use the PG clock after acquiring the locks. A late expiry scan
// can lose to renewal, but a closed physical allocation never reopens.
export async function confirmElasticToolUse(
  database: Kysely<Database>,
  domains: readonly string[],
  targets: readonly import("@pi-cloud/protocol").ToolRetentionTarget[],
) {
  if (!domains.length || !targets.length) return [];
  return database.transaction().execute(async (tx) => {
    await sql`set local synchronous_commit=on`.execute(tx);
    const { rows } = await sql<{ tenantId: string; id: string; reuseMs: number }>`
      with requested as materialized (select distinct tenant,id from jsonb_to_recordset(${JSON.stringify(targets.map((t) => ({ tenant: t.tenantId, id: t.id })))}::jsonb) q(tenant uuid,id uuid)),
      locked as materialized (
        select r.tenant_id,r.workspace_runtime_id,r.idle_expires_at,
          (r.creation_spec->>'retentionWindowMs')::bigint * interval '1 millisecond' as retention
        from workspace_runtimes r join requested q on q.tenant=r.tenant_id and q.id=r.workspace_runtime_id
        where r.sandbox_domain_id=any(${[...domains]}::text[]) and r.state='allocated' and not r.allocation_closed
          and r.idle_expires_at is not null and r.creation_spec->>'retentionWindowMs' is not null
        order by r.workspace_runtime_id for update of r
      ), observed as materialized (select clock_timestamp() as at from (select count(*) from locked) barrier),
      windows as materialized (
        select l.*, least(l.retention / 3, ${TOOL_RETENTION_REUSE_MAX_MS} * interval '1 millisecond') as slack from locked l
      ), deadlines as materialized (
        select l.*,o.at,case when l.idle_expires_at>=o.at+l.retention-l.slack then l.idle_expires_at
          else o.at+l.retention end as expires
        from windows l cross join observed o
      ), renewed as (
        update workspace_runtimes r set idle_expires_at=d.expires from deadlines d where r.workspace_runtime_id=d.workspace_runtime_id
          and d.expires>d.idle_expires_at returning r.workspace_runtime_id
      )
      select tenant_id as "tenantId", workspace_runtime_id as id,
        least(floor(extract(epoch from slack)*1000),greatest(0,floor(extract(epoch from (expires-retention+slack-at))*1000)))::int as "reuseMs"
      from deadlines where expires=idle_expires_at or workspace_runtime_id in(select workspace_runtime_id from renewed)`.execute(
      tx,
    );
    return rows;
  });
}
