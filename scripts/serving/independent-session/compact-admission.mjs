import { sql } from "kysely";
import { compactFingerprint } from "@pi-cloud/pi-session-postgres/durable";
import { readSessionCompaction } from "../../../packages/control-plane/src/session-compaction-read.ts";
import { ControlPlaneStoreError } from "../../../packages/control-plane/src/control-plane-store-error.ts";
async function lockWindow(tx, tenant, session) {
  const {
    rows: [owner],
  } =
    await sql`select s.flow_id,s.pending_prune,s.desired_workspace,p.development_machine_faulted from sessions s join public.sessions p on p.tenant_id=s.tenant_id and p.id=s.id
        where s.tenant_id=${tenant}::uuid and s.id=${session}::uuid and s.parent_session_id is null and p.pruned_at is null for no key update of s`.execute(
      tx,
    );
  if (!owner) throw new ControlPlaneStoreError("not_found", "Conversation was not found");
  return owner;
}

export async function acceptSessionCompact(db, tenant, session, sender, id, key, instructions) {
  return db.transaction().execute(async (tx) => {
    await sql`set local synchronous_commit=on`.execute(tx);
    const owner = await lockWindow(tx, tenant, session);
    const hash = compactFingerprint(instructions);
    const {
      rows: [old],
    } =
      await sql`select mode,fingerprint from user_or_agent_messages where tenant_id=${tenant}::uuid and session_id=${session}::uuid and id=${id}::uuid`.execute(
        tx,
      );
    if (old && (old.mode !== "compact" || old.fingerprint !== hash))
      throw new ControlPlaneStoreError(
        "idempotency_conflict",
        "Compact identity was used for different instructions",
      );
    if (!old) {
      const {
        rows: [native],
      } = await sql`select content::jsonb->>'fingerprint' as fingerprint from messages
        where tenant_id=${tenant}::uuid and flow_id=${owner.flow_id}::uuid and compact_request_id=${id}::uuid limit 1`.execute(
        tx,
      );
      if (native) {
        if (native.fingerprint !== hash)
          throw new ControlPlaneStoreError(
            "idempotency_conflict",
            "Compact identity was used for different instructions",
          );
        const previous = await readSessionCompaction(tx, tenant, session, id);
        if (!previous) throw Error("Missing accepted native compact command");
        return { ...previous, replayed: true };
      }
      if (owner.pending_prune)
        throw new ControlPlaneStoreError("conflict", "Conversation history is being pruned");
      if (owner.development_machine_faulted)
        throw new ControlPlaneStoreError(
          "conflict",
          "The development machine has failed. Choose another machine or Workspace to continue",
        );
      if (owner.desired_workspace && owner.desired_workspace.cwd == null)
        throw new ControlPlaneStoreError(
          "conflict",
          "Choose a working directory before continuing",
        );
      const prior = await readSessionCompaction(tx, tenant, session);
      if (prior && ["queued", "summarizing", "awaiting_placement"].includes(prior.state))
        throw new ControlPlaneStoreError("conflict", "A compaction is already in progress");
      const {
        rows: [turn],
      } =
        await sql`select id,state,operation_kind,stop_request from turns where tenant_id=${tenant}::uuid and flow_id=${owner.flow_id}::uuid
          and state in ('running','queued','cancel_requested','settling') order by mailbox_position limit 1`.execute(
          tx,
        );
      if (turn?.stop_request || turn?.state === "cancel_requested")
        throw new ControlPlaneStoreError("conflict", "The Agent is stopping");
      await sql`insert into user_or_agent_messages(tenant_id,session_id,id,sender_id,source,mode,request_key,body,fingerprint,command_flow,turn_id)
          values(${tenant}::uuid,${session}::uuid,${id}::uuid,${sender}::uuid,'command','compact',${key},${instructions},${hash},${owner.flow_id}::uuid,${turn?.operation_kind === "compact" ? null : (turn?.id ?? null)}::uuid)`.execute(
        tx,
      );
      if (!turn)
        await sql`select * from open_next_session_turn(${tenant}::uuid,${session}::uuid)`.execute(
          tx,
        );
    }
    const receipt = await readSessionCompaction(tx, tenant, session, id);
    if (!receipt)
      throw new ControlPlaneStoreError(
        "conflict",
        "The compact command is outside the current Session history",
      );
    return { ...receipt, replayed: !!old };
  });
}

export function withdrawUnclaimedCompact(db, tenant, session, id) {
  return db.transaction().execute(async (tx) => {
    await sql`set local synchronous_commit=on`.execute(tx);
    await lockWindow(tx, tenant, session);
    const {
      rows: [mail],
    } = await sql`update user_or_agent_messages m set state='withdrawn',body=''
      where m.tenant_id=${tenant}::uuid and m.session_id=${session}::uuid and m.id=${id}::uuid and m.mode='compact' and m.state='pending'
        and (m.turn_id is null or (m.starts_turn and exists(select from turns t where t.id=m.turn_id and t.state='queued' and t.started_at is null)))
      returning m.turn_id`.execute(tx);
    if (mail?.turn_id) {
      await sql`update turns set state='cancelled',settled_at=clock_timestamp()
      where id=${mail.turn_id}::uuid and started_at is null and state='queued'`.execute(tx);
      await sql`select * from open_next_session_turn(${tenant}::uuid,${session}::uuid)`.execute(tx);
    }
    const observed = await readSessionCompaction(tx, tenant, session, id);
    if (!observed) throw new ControlPlaneStoreError("not_found", "Compact command was not found");
    return observed;
  });
}
