import { sql, type Kysely } from "kysely";
import type { Database } from "@pi-cloud/database";
import type { SessionWorkStatus } from "@pi-cloud/protocol";

/** Control identity for the composer, including a claim with no Pi entry yet. */
export async function readSessionWorkStatus(db: Kysely<Database>, tenant: string, session: string) {
  const {
    rows: [work],
  } =
    await sql<SessionWorkStatus>`select session_id as "sessionId",flow_id as "historyFlow",turn_id as "turnId",position,phase
    from session_work_status where tenant_id=${tenant}::uuid and session_id=${session}::uuid`.execute(
      db,
    );
  if (!work) throw Error("Session work status unavailable");
  return work;
}
