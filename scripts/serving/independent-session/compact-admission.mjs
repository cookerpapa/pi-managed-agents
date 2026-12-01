import { sql } from "kysely";
import { compactFingerprint } from "@pi-cloud/pi-session-postgres/durable";
import { readSessionCompaction } from "../../../packages/control-plane/src/session-compaction-read.ts";
import { ControlPlaneStoreError } from "../../../packages/control-plane/src/control-plane-store-error.ts";
async function lockWindow(tx, tenant, session) {
  const {
    rows: [owner],
  } =
    await sql`select s.flow_id from sessions s join public.sessions p on p.tenant_id=s.tenant_id and p.id=s.id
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
        where tenant_id=${tenant}::uuid and pi_session_id=${owner.flow_id}::uuid and compact_request_id=${id}::uuid limit 1`.execute(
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
      const prior = await readSessionCompaction(tx, tenant, session);
      if (prior && ["queued", "summarizing", "awaiting_placement"].includes(prior.state))
        throw new ControlPlaneStoreError("conflict", "A compaction is already in progress");
      const {
        rows: [turn],
      } =
        await sql`select id,state,operation_kind,stop_request from turns where tenant_id=${tenant}::uuid and session_id=${owner.flow_id}::uuid
          and state in ('running','queued','cancel_requested','settling') order by mailbox_position limit 1`.execute(
          tx,
        );
      if (turn?.stop_request || turn?.state === "cancel_requested")
        throw new ControlPlaneStoreError("conflict", "The Agent is stopping");
      await sql`insert into user_or_agent_messages(tenant_id,session_id,id,sender_id,source,mode,request_key,body,fingerprint,command_flow,turn_id)
          values(${tenant}::uuid,${session}::uuid,${id}::uuid,${sender}::uuid,'command','compact',${key},${instructions},${hash},${owner.flow_id}::uuid,${turn?.operation_kind === "compact" ? null : (turn?.id ?? null)}::uuid)`.execute(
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
    await sql`update user_or_agent_messages set state='withdrawn',body='' where tenant_id=${tenant}::uuid and session_id=${session}::uuid and id=${id}::uuid and mode='compact' and turn_id is null and state='pending'`.execute(
      tx,
    );
    const observed = await readSessionCompaction(tx, tenant, session, id);
    if (!observed) throw new ControlPlaneStoreError("not_found", "Compact command was not found");
    return observed;
  });
}
