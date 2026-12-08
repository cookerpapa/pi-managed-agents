import { sql, type Kysely } from "kysely";
import type { Database } from "@pi-cloud/database";
import type { SessionWorkStatus } from "@pi-cloud/protocol";

/** Read the applied source position and phase together, including before the first Pi entry. */
export async function readSessionWorkView(
  db: Kysely<Database>,
  tenant: string,
  session: string,
  includeReceipts = false,
) {
  const {
    rows: [row],
  } = await sql<
    SessionWorkStatus & { requiresPlacementSnapshot: boolean }
  >`select session_id as "sessionId",flow_id as "historyFlow",revision,position,phase,
    ${includeReceipts ? sql`exists(select from messages m where m.tenant_id=w.tenant_id and m.flow_id=w.flow_id and m.role='user' and (pma_segments.message_history_metadata(m.content)->'inputDisplay')->>'source'='agent')` : sql`false`} as "requiresPlacementSnapshot"
    from session_work_status w where tenant_id=${tenant}::uuid and session_id=${session}::uuid`.execute(
    db,
  );
  if (!row) throw Error("Session work status unavailable");
  const { requiresPlacementSnapshot, ...work } = row;
  return { work, requiresPlacementSnapshot };
}
export async function readSessionWorkStatus(db: Kysely<Database>, tenant: string, session: string) {
  return (await readSessionWorkView(db, tenant, session)).work;
}
