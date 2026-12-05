import { sql } from "kysely";
import { ControlPlaneStoreError } from "../../../packages/control-plane/src/control-plane-store-error.ts";

// Serialize only retries of one management operation. Lock its management
// descendants in a consistent order before changing mail eligibility or work.
export async function manageSessions(inputs, { tenant, session }, { operationId, action, scope }) {
  // UUID comparisons and the advisory lock must agree with PostgreSQL even
  // when an HTTP client retries the same UUID using upper-case hex digits.
  operationId = operationId.toLowerCase();
  session = session.toLowerCase();
  tenant = tenant.toLowerCase();
  for (let attempt = 0; ; attempt++) {
    try {
      return await admit();
    } catch (error) {
      if (attempt >= 3 || error.code !== "40P01") throw error;
    }
  }
  function admit() {
    return inputs.db
      .transaction()
      .setIsolationLevel("read committed")
      .execute(async (tx) => {
        await sql`set local synchronous_commit=on`.execute(tx);
        await sql`select pg_advisory_xact_lock(hashtextextended(${operationId},247))`.execute(tx);
        const {
          rows: [prior],
        } =
          await sql`select tenant_id,aggregate_id,payload,aggregate_type from public.outbox where id=${operationId}::uuid`.execute(
            tx,
          );
        if (prior) {
          if (
            prior.aggregate_type !== "session_management" ||
            prior.tenant_id !== tenant ||
            prior.aggregate_id !== session ||
            prior.payload.action !== action ||
            prior.payload.scope !== scope
          )
            throw new ControlPlaneStoreError("conflict", "Management request changed");
          return prior.payload;
        }
        const { rows: locked } = await sql`with recursive family(id,family_id) as (
       select id,family_id from sessions where tenant_id=${tenant}::uuid and id=${session}::uuid
       union all select s.id,s.family_id from sessions s join family f on s.parent_session_id=f.id and s.family_id=f.family_id
         where s.tenant_id=${tenant}::uuid and ${scope === "subtree"}::boolean)
       select s.id from family f join sessions s on s.tenant_id=${tenant}::uuid and s.id=f.id
       order by s.id for no key update of s`.execute(tx);
        if (!locked.length)
          throw new ControlPlaneStoreError("not_found", "Session no longer exists");
        // A sender holding the Session lock may have inserted mail without
        // updating the Session row. Read again after locking: an earlier MVCC
        // snapshot could otherwise leave that committed letter asleep forever.
        const { rows: members } =
          await sql`select s.id,s.flow_id,s.agent_mail_paused,w.id as target_id
         from sessions s left join lateral(select id from session_stop_windows w
           where w.tenant_id=s.tenant_id and w.flow_id=s.flow_id and w.started_at is not null
             and w.state in ('running','queued','settling') and w.end_offset is null
           order by w.mailbox_position desc limit 1) w on true
         where s.tenant_id=${tenant}::uuid and s.id=any(${locked.map((s) => s.id)}::uuid[]) order by s.id`.execute(
            tx,
          );
        const targets = [];
        for (const member of members) {
          if (action === "resume") {
            if (!member.agent_mail_paused) continue;
            const resumed =
              await sql`update sessions set agent_mail_paused=false where tenant_id=${tenant}::uuid and id=${member.id}::uuid
          and flow_id=${member.flow_id}::uuid and agent_mail_paused returning id`.execute(tx);
            if (resumed.rows.length) targets.push({ sessionId: member.id, result: "resumed" });
          } else if (member.target_id) {
            const {
              rows: [target],
            } =
              await sql`select t.*,w.floor,w.end_offset from turns t join session_stop_windows w on w.id=t.id
          where t.id=${member.target_id}::uuid and t.tenant_id=${tenant}::uuid and t.flow_id=${member.flow_id}::uuid for no key update of t`.execute(
                tx,
              );
            if (
              !target ||
              target.end_offset !== null ||
              !["running", "queued", "settling"].includes(target.state)
            ) {
              targets.push({ sessionId: member.id, result: "finished" });
              continue;
            }
            const { request } = await inputs.admitStopIn(
              tx,
              tenant,
              member.id,
              member.flow_id,
              target,
            );
            targets.push({
              sessionId: member.id,
              result: "accepted",
              commandId: request.receipt.controlRequestId,
            });
          }
        }
        const receipt = { operationId, sessionId: session, action, scope, targets };
        await sql`insert into public.outbox(id,tenant_id,aggregate_id,aggregate_type,topic,payload,published_at)
      values(${operationId}::uuid,${tenant}::uuid,${session}::uuid,'session_management','session.management.v1',${JSON.stringify(receipt)}::jsonb,clock_timestamp())`.execute(
          tx,
        );
        return receipt;
      });
  }
}
