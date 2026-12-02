-- Written only by the control observer, in the same WAL commit as its decisions.
create table if not exists control_seal_positions (
  topic text not null,
  partition integer not null check (partition >= 0),
  through_offset bigint not null check (through_offset >= -1),
  primary key (topic, partition)
);

create index if not exists observed_inputs_by_position on messages(source_topic,source_partition,source_offset)
  where source_input_id is not null or compact_request_id is not null;

create or replace function settle_input_range(src text,part integer,after_pos bigint,last_pos bigint)
returns void language plpgsql set search_path from current as $$
declare placed record; cmd record;
begin
  for placed in
    with evidence as materialized (
      select m.tenant_id,m.pi_session_id,m.commit_seq,m.entry_id,m.run_id,m.source_input_id from messages m where m.source_topic=src and m.source_partition=part
        and m.source_offset>after_pos and m.source_offset<=last_pos
        and m.source_input_id is not null
    ), receipts as (
      select e.tenant_id,e.run_id,e.source_input_id as input,(o.write#>>'{value,id}')::bigint as native_id
      from evidence e join messages n on n.tenant_id=e.tenant_id and n.pi_session_id=e.pi_session_id
        and n.commit_seq=e.commit_seq and n.ordinal=-1 and n.run_id=e.run_id and n.role='pi.native'
      cross join lateral json_to_recordset(n.content::json->'writes') o(write json)
      where e.source_input_id is not null and o.write->>'type'='submission' and o.write#>>'{value,status}'='placed'
        and o.write#>>'{value,requestId}'=e.source_input_id and (o.write#>>'{value,entry}')::bigint=e.entry_id
    )
    update user_or_agent_messages m set state='placed',native_id=r.native_id,withdrawing=false
    from receipts r where m.turn_id=r.run_id and m.tenant_id=r.tenant_id and m.id::text=r.input and m.state='sending'
    returning m.tenant_id,m.session_id,m.id,m.source
  loop
    if placed.source in ('user','schedule') then
      perform pg_notify('pma_segment_ready_'||md5(current_schema()),
        'placed:'||placed.tenant_id||':'||placed.session_id||':'||placed.id);
    end if;
  end loop;
  for cmd in select tenant_id,run_id,compact_request_id,content::jsonb as receipt from messages
    where source_topic=src and source_partition=part and source_offset>after_pos and source_offset<=last_pos
      and compact_request_id is not null
  loop
    update user_or_agent_messages set state='placed',body='',native_id=(cmd.receipt->>'taskId')::bigint
      where tenant_id=cmd.tenant_id and turn_id=cmd.run_id and id=cmd.compact_request_id
        and mode='compact' and state='sending' and fingerprint=cmd.receipt->>'fingerprint';
    if not found and exists(select from user_or_agent_messages m where m.tenant_id=cmd.tenant_id and m.turn_id=cmd.run_id
       and m.id=cmd.compact_request_id and m.mode='compact' and (m.state<>'placed' or m.fingerprint is distinct from (cmd.receipt->>'fingerprint')
       or m.native_id is distinct from (cmd.receipt->>'taskId')::bigint)) then
      raise exception 'Conflicting compact mailbox adoption' using errcode='PZ002';
    end if;
  end loop;
end $$;

create or replace function settle_session_seals(src text,part integer,replay_floor bigint,
  certified bigint,db_start text,page_size integer) returns bigint
language plpgsql set search_path from current as $$
declare
  last_pos bigint;
  b record;
  owner record;
  cutoff bigint;
  page_end bigint;
  result text;
  seal_id uuid;
begin
  if page_size not between 1 and 256 or part<0 or replay_floor<0 or certified<0 then
    raise exception 'Invalid control seal range'; end if;
  if db_start is distinct from (extract(epoch from pg_postmaster_start_time())*1000000)::bigint::text then
    raise exception 'Seal observation belongs to a different database incarnation'; end if;
  select through_offset into last_pos from control_seal_positions where topic=src and partition=part for update;
  if not found then
    insert into control_seal_positions values(src,part,-1) on conflict do nothing;
    select through_offset into strict last_pos from control_seal_positions where topic=src and partition=part for update;
  end if;
  -- An older owner can deliver an already-settled bound after reassignment.
  if last_pos>=certified then return last_pos; end if;
  if last_pos+1<replay_floor then
    raise exception 'Uncertified control seal prefix before Kafka floor' using errcode='PZS01';
  end if;
  -- A page contains complete Kafka positions, even with multiple adoptions
  -- at its last position. Settle each adopted prefix before its closing seal.
  select max(source_offset) into page_end from (
    select distinct source_offset from messages where source_topic=src and source_partition=part
      and source_offset>last_pos and source_offset<=certified
      and (sealed_writer_id is not null or source_input_id is not null or compact_request_id is not null)
    order by source_offset limit page_size) p;
  if page_end is null then raise exception 'Certified observer evidence is missing'; end if;
  cutoff:=last_pos;
  for b in select tenant_id,pi_session_id,run_id,sealed_writer_id,content::jsonb as seal,source_offset
    from messages where source_topic=src and source_partition=part and source_offset>last_pos and source_offset<=page_end
      and sealed_writer_id is not null order by source_offset
  loop
    perform settle_input_range(src,part,cutoff,b.source_offset);
    result:=b.seal->>'outcome'; seal_id:=(b.seal->>'sealId')::uuid;
    -- Acquire the same Session lock used by admission and Stop.
    perform from sessions where tenant_id=b.tenant_id and id=(b.seal->>'sessionId')::uuid and flow_id=b.pi_session_id for no key update;
    select l.released_at,l.writer_seal_offset,t.state,t.lease_id,t.fencing_token into strict owner
      from turns t join session_leases l on l.lease_id=b.sealed_writer_id and l.tenant_id=b.tenant_id
        and l.pi_session_id=b.seal->>'sessionId' and l.fencing_token=(b.seal->>'fencingToken')::bigint
      where t.id=b.run_id and t.tenant_id=b.tenant_id and t.session_id=b.pi_session_id for update of t,l;
    if owner.released_at is not null then
      if owner.writer_seal_offset is distinct from b.source_offset then raise exception 'Conflicting settled seal'; end if;
    else
      if owner.lease_id is distinct from b.sealed_writer_id or owner.fencing_token is distinct from (b.seal->>'fencingToken')::bigint
        or owner.state not in ('running','cancel_requested') then raise exception 'Seal does not own the target Turn'; end if;
      update session_leases set writer_seal_offset=b.source_offset,writer_sealed_at=clock_timestamp(),
        tool_bindings_closed_at=coalesce(tool_bindings_closed_at,clock_timestamp()),released_at=clock_timestamp()
        where lease_id=b.sealed_writer_id;
      if result='worker_lost' then
        update user_or_agent_messages set state=case when withdrawing then 'withdrawn' else 'pending' end,
          withdrawing=false,boundary_task=case when withdrawing and mode='follow_up' then boundary_task end,
          turn_id=case when starts_turn or mode='compact' or (withdrawing and mode='follow_up') then turn_id end
          where tenant_id=b.tenant_id and session_id=(b.seal->>'sessionId')::uuid and turn_id=b.run_id and state='sending'
            and (mode<>'follow_up' or boundary_task is null or withdrawing);
        update user_or_agent_messages set steer_seen_epoch=null where tenant_id=b.tenant_id and session_id=(b.seal->>'sessionId')::uuid
          and (turn_id is null or turn_id=b.run_id) and mode='steer' and state='pending'
          and steer_seen_epoch=owner.fencing_token;
        update turns set stop_on_resume=(stop_on_resume or state='cancel_requested'),state='queued',lease_id=null,fencing_token=null,
          recovery_requested_at=null,seal_offer_after=null,output_seal_id=null,output_sealed_at=null,output_seal_offset=null,
          projection_first=null,projection_partition=null,projection_pin=null,projection_state=null where id=b.run_id;
      elsif result in ('completed','cancelled','failed') then
        update turns set state=result,stop_reason=case when operation_kind='compact' then
          (select e.payload->>'stopReason' from session_terminal_events e where e.event_id=seal_id and e.tenant_id=b.tenant_id and e.run_id=b.run_id)
          else stop_reason end,
          settled_at=clock_timestamp(),output_seal_id=seal_id,output_sealed_at=clock_timestamp(),output_seal_offset=b.source_offset,
          recovery_requested_at=null,seal_offer_after=null,projection_first=null,projection_partition=null,projection_pin=null,
          projection_state=null,cancel_positions='{}'::jsonb where id=b.run_id;
      else raise exception 'Unknown writer seal outcome'; end if;
    end if;
    cutoff:=b.source_offset;
  end loop;
  if page_end>cutoff then perform settle_input_range(src,part,cutoff,page_end); end if;
  update control_seal_positions set through_offset=page_end where topic=src and partition=part;
  return page_end;
end $$;
