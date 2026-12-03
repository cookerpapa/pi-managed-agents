-- Pin exactly one visible path in the caller's transaction. Web admission
-- requires the sealed Turn's final answer. Request scopes may end on a Tool Result.
create or replace function pin_message_fork(t uuid,src uuid,dest uuid,target_run uuid,lane bigint,anchor bigint,kind text, request_ceiling bigint default null)
returns boolean language plpgsql as $$
declare target record; config record; ceiling bigint; last_id bigint;
begin
  if kind not in ('web','entry','request') then raise exception 'Invalid Fork policy'; end if;
  if target_run is null and kind='request' then
    select r.id into strict target_run from (
      select src as physical,1::bigint as lo,9223372036854775807::bigint as hi,9223372036854775807::bigint as visible
      union all select g.source_flow,g.first_entry,g.last_entry,g.through_seq from flow_segments g
        where g.tenant_id=t and g.destination_flow=src and g.conversation_id=lane
    ) path join message_entries m on m.tenant_id=t and m.pi_session_id=path.physical and m.conversation_id=lane
      and m.entry_id=anchor and m.entry_id between path.lo and path.hi and m.commit_seq<=path.visible
      join TURN_RELATION r on r.tenant_id=t and r.session_id=m.pi_session_id and TURN_CONTAINS_ENTRY;
  end if;
  select m.pi_session_id,m.entry_id,m.commit_seq,r.mailbox_position,r.state,settled.native_seq,settled.next_open_id,m.role,
    g.segment_no,g.through_seq,g.last_entry,g.tail_coverage,g.through_position,TURN_DISPLAY as output_display_seq into target
    from TURN_RELATION r join messages m on m.tenant_id=r.tenant_id and m.pi_session_id=r.session_id and TURN_CONTAINS_ENTRY
    left join settled_history_turns settled on kind<>'request' and settled.id=r.id and settled.tenant_id=t and settled.session_id=r.session_id
    left join flow_segments g on g.tenant_id=t and g.destination_flow=src and g.source_flow=m.pi_session_id
      and g.conversation_id=lane and m.entry_id between g.first_entry and g.last_entry and m.commit_seq<=g.through_seq
    where r.tenant_id=t and r.id=target_run and m.entry_id=anchor and m.conversation_id=lane
      and (m.pi_session_id=src or g.segment_no is not null)
      and (kind='request' or (r.state='completed' and (r.output_seal_id is null or r.output_sealed_at is not null) and settled.native_seq>=m.commit_seq and m.role='assistant'
        and m.content::json#>>'{model,0,stopReason}' in ('stop','length')));
  if not found or (target.pi_session_id=src and request_ceiling is not null and request_ceiling<target.commit_seq) then return false; end if;
  last_id:=target.entry_id;
  ceiling:=target.through_seq;
  if kind='web' then
    if target.tail_coverage is not null and target.mailbox_position=target.through_position then return false; end if;
    -- The sealed Turn bounds both coordinates. A newer Turn can already have
    -- published a previously reserved lower ID by the time somebody clicks Fork.
    ceiling:=least(ceiling,target.native_seq);
    -- Pi can publish a previously reserved ID. Select the actual greatest
    -- committed Entry under both inherited bounds; never guess from the anchor.
    -- Both supported openers mint a fresh object after the previous seal.
    -- Its ID is an optional scan bound. The commit ceiling still decides visibility.
    select m.entry_id into strict last_id from messages m where m.tenant_id=t and m.pi_session_id=target.pi_session_id
      and m.conversation_id=lane and m.commit_seq<=ceiling and m.entry_id between anchor and least(coalesce(target.last_entry,9007199254740991),coalesce(target.next_open_id-1,9007199254740991))
      order by m.entry_id desc limit 1;
    if exists(select from messages m where m.tenant_id=t and m.pi_session_id=target.pi_session_id
      and m.conversation_id=lane and m.role='assistant' and m.entry_id>anchor and m.entry_id<=last_id
      and m.commit_seq<=ceiling and m.content::json#>>'{model,0,stopReason}' in ('stop','length')) then return false; end if;
  elsif kind='request' then
    if target.pi_session_id=src then ceiling:=coalesce(request_ceiling,target.commit_seq); end if;
  else
    ceiling:=least(ceiling,target.native_seq);
  end if;
  select * into config from fork_agent_at(t,target.pi_session_id,lane,target.commit_seq);
  insert into flows(tenant_id,flow_id,native_id_floor,agent_base_stream,agent_base_seq,agent_base_ordinal)
    select t,dest,greatest(native_id_floor,last_id+1),config.pi_session_id,config.commit_seq,config.ordinal
    from flows where tenant_id=t and flow_id=target.pi_session_id;
  perform freeze_flow_segments(t,src,dest,target.pi_session_id,lane,last_id,ceiling,coalesce(target.mailbox_position,1),
    case when kind='request' then greatest(1,target.output_display_seq) end);
  return true;
end $$;

-- Session API authentication and public Session creation participate in the same
-- PG transaction. Bind the function to the candidate schema selected at install.
