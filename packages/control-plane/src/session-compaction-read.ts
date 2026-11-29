import type { Kysely } from "kysely";
import { sql } from "kysely";
import type { Database } from "@pi-cloud/database";
import {
  nativeCompactionState,
  type NativeCompactReceipt,
} from "@pi-cloud/pi-session-postgres/durable";
import type { ConversationCompactResource } from "@pi-cloud/protocol";
import { ControlPlaneStoreError } from "./control-plane-store-error.ts";

// The public window selects its current Flow. An inherited summary is usable
// model history, but its source Session's command is not a job in this window.
export async function readSessionCompaction(
  db: Kysely<Database>,
  tenant: string,
  session: string,
  command?: string,
): Promise<ConversationCompactResource | null> {
  type Task = Parameters<typeof nativeCompactionState>[0];
  type Submission = NonNullable<Parameters<typeof nativeCompactionState>[1]>;
  const {
    rows: [row],
  } = await sql<{
    run: string | null;
    receipt: NativeCompactReceipt | null;
    task: Task | null;
    submission: Submission | null;
    sequence: string | null;
  }>`select c.run,c.receipt,c.task,c.submission,c.sequence from flow_session_tips s
    join public.sessions p on p.tenant_id=s.tenant_id and p.id=s.id and p.pruned_at is null
    left join lateral (
      select t.id as run,m.content::jsonb as receipt,j.task,
        t.root_compacts->'submissions'->(j.task#>>'{state,outcome,result,submissionId}') as submission,
        t.root_compacts->>'seq' as sequence
      from turns t join messages m on m.tenant_id=t.tenant_id and m.pi_session_id=t.session_id and m.run_id=t.id
      cross join lateral(select t.root_compacts->'tasks'->(m.content::jsonb->>'taskId') as task) j
      where t.tenant_id=s.tenant_id and t.session_id=s.flow_id and m.compact_request_id is not null
        ${command ? sql`and m.compact_request_id=${command}::uuid` : sql``}
      order by t.mailbox_position desc,m.commit_seq desc,m.ordinal desc limit 1
    ) c on true where s.tenant_id=${tenant}::uuid and s.id=${session}::uuid`.execute(db);
  if (!row) throw new ControlPlaneStoreError("not_found", "Conversation was not found");
  if (!row.receipt) return null;
  if (!row.task || row.run !== row.receipt.runId || !row.sequence)
    throw Error("Incomplete projected compaction");
  return {
    sessionId: session,
    runId: row.run,
    turnId: row.run,
    commandId: row.receipt.requestId,
    initialOperation: false,
    acceptedAt: row.receipt.requestedAt,
    state: nativeCompactionState(row.task, row.submission ?? undefined),
    nativeSequence: Number(row.sequence),
    replayed: false,
  };
}
