import { sql } from "kysely";

// The Session row is the same lock taken by mail admission, Stop and settlement.
// Only consider the first pending, unassigned input from each idle Session.
export async function lockMailboxHeads(tx, limit, hint, skipSession) {
  if (limit <= 0) return [];
  const target = hint
    ? sql`and m.tenant_id=${hint[0]}::uuid and m.session_id=${hint[1]}::uuid and m.id=${hint[2]}::uuid and s.flow_id=${hint[4]}::uuid`
    : sql``;
  const { rows } = await sql`select s.tenant_id,s.id,s.flow_id,m.id as input_id
    from user_or_agent_messages m join sessions s on (s.tenant_id,s.id)=(m.tenant_id,m.session_id)
    where m.turn_id is null and m.state='pending' ${target}
    ${skipSession ? sql`and s.id<>${skipSession}::uuid` : sql``}
    and not exists(select from user_or_agent_messages prior where prior.tenant_id=m.tenant_id and prior.session_id=m.session_id
      and prior.turn_id is null and prior.state='pending' and prior.position<m.position)
    and not exists(select from turns t where t.tenant_id=s.tenant_id and t.session_id=s.flow_id and
      (t.state not in ('completed','failed','timed_out','cancelled') or (t.output_seal_id is not null and t.output_sealed_at is null)))
    and not exists(select from session_leases l where l.tenant_id=s.tenant_id and l.pi_session_id=s.id::text and l.released_at is null)
    order by m.position limit ${limit} for no key update of s skip locked`.execute(tx);
  return rows;
}

export async function openMailboxTurns(tx, heads) {
  if (!heads.length) return [];
  const tuples = sql`unnest(${heads.map((h) => h.tenant_id)}::uuid[],${heads.map((h) => h.id)}::uuid[],${heads.map((h) => h.input_id)}::uuid[]) as h(tenant,session,input)`;
  // Refresh eligibility after acquiring the Session and capacity locks. A previous
  // transaction may have acquired and released the row during candidate selection.
  const { rows: turns } =
    await sql`insert into turns(id,tenant_id,session_id,mailbox_position,idempotency_key,initial_input,input_uploads,scheduled_origin,state,operation_kind)
    select gen_random_uuid(),s.tenant_id,s.flow_id,coalesce((select mailbox_position from turns p where
      p.tenant_id=s.tenant_id and p.session_id=s.flow_id order by mailbox_position desc limit 1),0)+1,
      m.id,case when m.mode='compact' then '' else m.body end,m.uploads,m.scheduled_origin,'queued',case when m.mode='compact' then 'compact' else 'chat' end
    from ${tuples} join sessions s on s.tenant_id=h.tenant and s.id=h.session
    join user_or_agent_messages m on (m.tenant_id,m.session_id,m.id)=(h.tenant,h.session,h.input)
    where m.turn_id is null and m.state='pending'
      and not exists(select from turns p where p.tenant_id=s.tenant_id and p.session_id=s.flow_id and
        (p.state not in ('completed','failed','timed_out','cancelled') or (p.output_seal_id is not null and p.output_sealed_at is null)))
      and not exists(select from user_or_agent_messages prior where prior.tenant_id=m.tenant_id and prior.session_id=m.session_id
        and prior.turn_id is null and prior.state='pending' and prior.position<m.position)
    returning id`.execute(tx);
  if (!turns.length) return [];
  const ids = turns.map((t) => t.id);
  await sql`update user_or_agent_messages m set turn_id=t.id,starts_turn=true
    from turns t where t.id=any(${ids}::uuid[]) and m.tenant_id=t.tenant_id
      and m.id=t.idempotency_key and m.turn_id is null and m.state='pending'
      and exists(select from sessions s where s.tenant_id=t.tenant_id and s.flow_id=t.session_id and s.id=m.session_id)`.execute(
    tx,
  );
  await sql`update user_or_agent_messages held set state='pending'
    from user_or_agent_messages opener where opener.turn_id=any(${ids}::uuid[])
      and opener.starts_turn and opener.source='user' and held.state='held'
      and (held.tenant_id,held.session_id)=(opener.tenant_id,opener.session_id)`.execute(tx);
  await sql`update sessions s set agent_mail_paused=false from user_or_agent_messages m
    where s.agent_mail_paused and (s.tenant_id,s.id)=(m.tenant_id,m.session_id) and m.turn_id=any(${ids}::uuid[])
      and m.starts_turn and m.source='user'`.execute(tx);
  return ids;
}
