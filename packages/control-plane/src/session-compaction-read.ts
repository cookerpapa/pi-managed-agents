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
  return (await readSessionCompactionView(db, tenant, session, command)).command;
}

export async function readSessionCompactionView(
  db: Kysely<Database>,
  tenant: string,
  session: string,
  command?: string,
): Promise<{ historyFlow: string; command: ConversationCompactResource | null }> {
  type Task = Parameters<typeof nativeCompactionState>[0];
  type Submission = NonNullable<Parameters<typeof nativeCompactionState>[1]>;
  const {
    rows: [row],
  } = await sql<{
    flow_id: string;
    mail: {
      id: string;
      turn: string | null;
      state: string;
      opened: boolean;
      at: string;
      position: string;
      turnState: string | null;
    } | null;
    run: string | null;
    receipt: NativeCompactReceipt | null;
    task: string | null;
    submission: string | null;
  }>`select s.flow_id,c.run,c.receipt,c.task,c.submission,q.mail from flow_session_tips s
    join public.sessions p on p.tenant_id=s.tenant_id and p.id=s.id and p.pruned_at is null
    left join lateral (
      select jsonb_build_object('id',m.id,'turn',m.turn_id,'state',m.state,'opened',m.starts_turn or (m.turn_id is null and not exists(
        select from user_or_agent_messages prior where prior.tenant_id=m.tenant_id and prior.session_id=m.session_id and prior.turn_id is null and prior.state='pending' and prior.position<m.position)),
        'position',m.position::text,'at',m.accepted_at,'turnState',t.state) as mail
      from user_or_agent_messages m left join turns t on t.id=m.turn_id and t.tenant_id=m.tenant_id
      where m.tenant_id=s.tenant_id and m.session_id=s.id and m.mode='compact' and (m.turn_id is null or t.session_id=s.flow_id)
        ${command ? sql`and m.id=${command}::uuid` : sql``}
      order by m.position desc limit 1
    ) q on true
    left join lateral (
      select m.run_id as run, m.content::jsonb as receipt, j.content as task, v.content as submission
      from lateral (select m.run_id,m.content from messages m
        where m.tenant_id=s.tenant_id and m.pi_session_id=s.flow_id and m.compact_request_id is not null
        ${command ? sql`and m.compact_request_id=${command}::uuid` : sql``}
        order by m.commit_seq desc,m.ordinal desc limit 1) m
      left join lateral (select z.content from messages z where z.tenant_id=s.tenant_id and z.run_id=m.run_id
        and z.pi_session_id=s.flow_id and z.compact_task_id=(m.content::jsonb->>'taskId')::bigint and z.role='pma.compact-task'
        order by z.commit_seq desc nulls last,z.ordinal desc nulls last limit 1) j on true
      left join lateral (select z.content from messages z where z.tenant_id=s.tenant_id and z.run_id=m.run_id
        and z.pi_session_id=s.flow_id and z.compact_task_id=(m.content::jsonb->>'taskId')::bigint and z.role='pma.compact-submission'
        order by z.commit_seq desc nulls last,z.ordinal desc nulls last limit 1) v on true
    ) c on true where s.tenant_id=${tenant}::uuid and s.id=${session}::uuid`.execute(db);
  if (!row) throw new ControlPlaneStoreError("not_found", "Conversation was not found");
  const mail = row.mail;
  if (
    mail &&
    (!row.receipt ||
      (mail.id !== row.receipt.requestId &&
        (mail.state === "pending" ||
          mail.state === "sending" ||
          Date.parse(mail.at) >= Date.parse(row.receipt.requestedAt))))
  ) {
    if (mail.state === "placed") throw Error("Adopted compact command has no native receipt");
    return {
      historyFlow: row.flow_id,
      command: {
        sessionId: session,
        commandId: mail.id,
        initialOperation: mail.opened,
        runId: mail.turn,
        turnId: mail.turn,
        acceptedAt: new Date(mail.at).toISOString(),
        state:
          mail.state === "withdrawn" || mail.turnState === "cancelled" ? "cancelled" : "queued",
        nativeSequence: 0,
        replayed: false,
      },
    };
  }
  if (!row.receipt) return { historyFlow: row.flow_id, command: null };
  if (!row.task || row.run !== row.receipt.runId) throw Error("Incomplete projected compaction");
  const task = JSON.parse(row.task) as { seq: number; record: Task };
  const submission = row.submission
    ? (JSON.parse(row.submission) as { seq: number; record: Submission })
    : undefined;
  return {
    historyFlow: row.flow_id,
    command: {
      sessionId: session,
      runId: row.run,
      turnId: row.run,
      commandId: row.receipt.requestId,
      initialOperation: mail?.id === row.receipt.requestId && mail.opened,
      acceptedAt: row.receipt.requestedAt,
      ...(mail?.id === row.receipt.requestId ? { mailboxPosition: mail.position } : {}),
      state: nativeCompactionState(task.record, submission?.record),
      nativeSequence: Math.max(task.seq, submission?.seq ?? 0),
      replayed: false,
    },
  };
}
