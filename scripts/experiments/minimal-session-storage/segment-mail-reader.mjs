import { sql } from "kysely";
export class SegmentMailReader {
  constructor(db) {
    this.db = db;
  }
  async lastPlaced(s) {
    const {
      rows: [row],
    } =
      await sql`select native_id from user_or_agent_messages where tenant_id=${s.tenantId}::uuid and session_id=${s.sessionId}::uuid and turn_id=${s.turnId}::uuid and state='placed' and mode<>'compact' order by native_id desc limit 1`.execute(
        this.db,
      );
    return row ? Number(row.native_id) : undefined;
  }
  async releaseBeforePlacement(s, id) {
    await this.db.transaction().execute(async (tx) => {
      await sql`select id from sessions where tenant_id=${s.tenantId}::uuid and id=${s.sessionId}::uuid for no key update`.execute(
        tx,
      );
      await sql`update user_or_agent_messages m set state=case when m.withdrawing then 'withdrawn' else 'pending' end,withdrawing=false,boundary_task=case when m.withdrawing and m.mode='follow_up' then m.boundary_task end,
        turn_id=case when m.starts_turn or m.mode='compact' or (m.withdrawing and m.mode='follow_up') then m.turn_id end
      from turns r where m.tenant_id=${s.tenantId}::uuid and m.session_id=${s.sessionId}::uuid and m.id=${id}::uuid and m.turn_id=r.id
      and r.id=${s.turnId}::uuid and r.lease_id=${s.writerId}::uuid and r.fencing_token=${s.fencingToken} and r.output_seal_id is null and m.state='sending'`.execute(
        tx,
      );
    });
  }
  // A reserved follow-up stays with its answer across a change of writer.
  async reservedFollowUp(s, id) {
    const { rows } =
      await sql`select m.* from user_or_agent_messages m join turns r on r.id=m.turn_id
      join sessions sess on sess.tenant_id=m.tenant_id and sess.id=m.session_id and (m.source<>'agent' or not sess.agent_mail_paused)
      where m.tenant_id=${s.tenantId}::uuid and m.session_id=${s.sessionId}::uuid and m.turn_id=${s.turnId}::uuid
        and m.mode='follow_up' and m.state='sending' and m.boundary_task is not null
        ${id ? sql`and m.id=${id}::uuid` : sql``}
        and r.lease_id=${s.writerId}::uuid and r.fencing_token=${s.fencingToken} and r.state='running'
        and r.output_seal_id is null`.execute(this.db);
    if (rows.length > 1) throw Error("Multiple reserved follow-ups on one Turn");
    return rows[0];
  }
  async selectAt(s, at, taskId = null, onEmpty) {
    const tool = at === "postTools",
      yieldPoint = at === "yield";
    if (
      !["start", "postTools", "yield", "compact"].includes(at) ||
      (tool || yieldPoint) !== Number.isSafeInteger(taskId)
    )
      throw Error("Invalid Session input boundary");
    const mode = tool
      ? sql`m.mode='steer'`
      : yieldPoint
        ? sql`m.mode='follow_up'`
        : at === "compact"
          ? sql`m.mode='compact'`
          : sql`m.mode<>'compact'`;
    const belongs = tool || yieldPoint ? sql`m.turn_id is null` : sql`m.turn_id=${s.turnId}::uuid`;
    const eligible = sql`m.tenant_id=${s.tenantId}::uuid and m.session_id=${s.sessionId}::uuid
      and ${belongs} and ${mode}`;
    const maybe =
      await sql`select 1 from deliverable_session_mail m where ${eligible} limit 1`.execute(
        this.db,
      );
    if (!maybe.rows.length) {
      onEmpty?.();
      return;
    }
    return this.db.transaction().execute(async (tx) => {
      await sql`set local synchronous_commit=on`.execute(tx);
      const locked =
        await sql`select flow_id from sessions where tenant_id=${s.tenantId}::uuid and id=${s.sessionId}::uuid for no key update`.execute(
          tx,
        );
      if (!locked.rows.length) return;
      const {
        rows: [m],
      } = await sql`with candidate as (
          select m.id,case when m.starts_turn
            then jsonb_build_object('initial',true,'position',r.mailbox_position,'acceptedAt',r.created_at) end as opening_display
          from deliverable_session_mail m join turns r on r.id=${s.turnId}::uuid and r.tenant_id=m.tenant_id
          where ${eligible} and
            r.flow_id=${locked.rows[0].flow_id}::uuid and r.lease_id=${s.writerId}::uuid and r.fencing_token=${s.fencingToken}
            and r.state='running' and r.output_seal_id is null
            and (${taskId}::bigint is null or not exists(select from user_or_agent_messages prev
              where prev.turn_id=r.id and prev.mode=m.mode and prev.boundary_task=${taskId}::bigint))
          order by ${at === "start" ? sql`m.starts_turn desc,m.position` : sql`m.position`} limit 1)
        update user_or_agent_messages m set state='sending',turn_id=${s.turnId}::uuid,opening_display=c.opening_display,boundary_task=${taskId}::bigint from candidate c
         where m.tenant_id=${s.tenantId}::uuid and m.session_id=${s.sessionId}::uuid and m.id=c.id returning m.*,
           ${
             at === "postTools"
               ? sql`exists(select from deliverable_session_mail more where (more.tenant_id,more.session_id)=(m.tenant_id,m.session_id) and more.turn_id is null
             and more.mode='steer' and more.id<>m.id)`
               : sql`false`
           } as more_steers`.execute(tx);
      return m;
    });
  }
}
