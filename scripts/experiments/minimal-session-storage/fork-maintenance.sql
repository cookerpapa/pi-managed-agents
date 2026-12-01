-- Installed together for a new schema or atomically on an existing one.
alter table fork_gc add column if not exists not_before timestamptz not null default (statement_timestamp()+interval '7 days');
create index if not exists fork_gc_due on fork_gc(not_before,tenant_id,flow_id);
create table if not exists session_history_edits (
  tenant_id uuid not null, requested_session_id uuid not null, operation_key text not null,
  session_id uuid not null, old_flow_id uuid not null, kind text not null check(kind in ('prune','delete')),
  new_flow_id uuid, anchor_flow_id uuid, anchor_turn_id uuid, anchor_lane bigint, anchor_entry_id bigint, through_seq bigint,
  changed_at timestamptz not null default statement_timestamp(),
  primary key(tenant_id,session_id,old_flow_id),
  check(num_nonnulls(new_flow_id,anchor_flow_id,anchor_turn_id,anchor_lane,anchor_entry_id,through_seq)=case kind when 'prune' then 6 else 0 end)
);
drop function if exists detach_message_window(uuid,uuid,uuid,uuid,bigint,bigint,text);

-- Caller and directory mutation share one transaction. Stop/drain active writers
-- before deletion. Never replace a live source with another Session's target.
create or replace function detach_message_window(t uuid, window_id uuid, dest uuid, target_run uuid, lane bigint, anchor bigint, policy text, request_key text default null)
returns table(members uuid[],removed_turns bigint) language plpgsql set search_path from current as $$
declare own sessions%rowtype; streams uuid[]; total bigint;
  edit_key text:=coalesce(request_key,case when dest is null then 'delete:'||window_id::text else 'prune:'||dest::text end);
begin
  perform pg_advisory_xact_lock(hashtextextended(t::text,17));
  select * into strict own from sessions where tenant_id=t and id=window_id for update;
  if dest is not null and to_regclass('user_or_agent_messages') is not null then
    if exists(select from user_or_agent_messages m where m.tenant_id=t and m.session_id=window_id
      and m.turn_id is null and m.state='pending') then
      raise exception 'Source has unclaimed work' using errcode='PZ004';
    end if;
  end if;
  if dest is not null then
    select coalesce(sum(through_position),0) into total from flow_read_ranges(t,window_id);
    if not pin_message_fork(t,own.flow_id,dest,target_run,lane,anchor,policy) then
      raise exception 'Invisible or unfinished prune anchor' using errcode='PZ005';
    end if;
  end if;
  -- Each retained segment pins an entry range AND a publication ceiling.
  -- Compare the original call, even after the parent rotated its local flow.
  with recursive tree(id,flow_id) as (
    select c.id,c.flow_id from sessions c where c.tenant_id=t and
      ((dest is null and c.id=window_id) or
       (dest is not null and c.parent_session_id=window_id and not exists(
         select from TURN_RELATION r join flow_segments g on g.tenant_id=r.tenant_id and g.source_flow=r.session_id
         where r.tenant_id=t and r.id=c.parent_turn_id and g.destination_flow=dest
           and r.mailbox_position<=g.through_position and
           (c.parent_call_entry is null or (c.parent_call_entry between g.first_entry and g.last_entry
            and c.parent_call_seq<=g.through_seq)))))
    union all select c.id,c.flow_id from sessions c join tree p on c.parent_session_id=p.id
      where c.tenant_id=t and c.family_id=own.family_id)
    select coalesce(array_agg(id),'{}'),coalesce(array_agg(flow_id),'{}') into members,streams from tree;
  perform id from sessions where tenant_id=t and id=any(members) order by id for update;
  update TURN_RELATION set state='cancelled',settled_at=now() where tenant_id=t and session_id=any(streams)
    and state='queued' and started_at is null and lease_id is null;
  if dest is not null then streams:=array_append(streams,own.flow_id); end if;
  if exists(select from TURN_RELATION r where r.tenant_id=t and r.session_id=any(streams) and
    (r.state not in ('completed','failed','cancelled','timed_out') or (r.lease_id is not null and not exists(
       select from settled_history_turns settled where settled.tenant_id=t and settled.session_id=r.session_id and settled.id=r.id)) or (output_seal_id is not null and output_sealed_at is null))) then
    raise exception 'Source still running' using errcode='PZ004';
  end if;
  -- Keep one small fact per affected window. Neither the old Flow nor the
  -- public Session can own the lifetime of the operation record.
  insert into session_history_edits(tenant_id,requested_session_id,operation_key,session_id,old_flow_id,kind)
    select t,window_id,edit_key,s.id,s.flow_id,'delete' from sessions s where s.tenant_id=t and s.id=any(members);
  removed_turns:=0;
  if dest is not null then
    insert into conversation_worlds(tenant_id,pi_session_id,conversation_id,state)
      select t,dest,1,state from conversation_worlds where tenant_id=t and pi_session_id=own.flow_id and conversation_id=lane;
    insert into session_history_edits(tenant_id,requested_session_id,operation_key,session_id,old_flow_id,kind,new_flow_id,
      anchor_flow_id,anchor_turn_id,anchor_lane,anchor_entry_id,through_seq)
      select t,window_id,edit_key,window_id,own.flow_id,'prune',dest,g.source_flow,target_run,lane,anchor,g.through_seq
      from flow_segments g where g.tenant_id=t and g.destination_flow=dest order by g.segment_no desc limit 1;
    if not found then raise exception 'Missing retained history boundary'; end if;
    update sessions set flow_id=dest where tenant_id=t and id=window_id;
    select total-coalesce(sum(through_position),0) into removed_turns from flow_read_ranges(t,window_id);
  end if;
  delete from sessions where tenant_id=t and id=any(members);
  insert into fork_gc(tenant_id,flow_id) select t,unnest(streams)
    union select tenant_id,source_flow from flow_segments where tenant_id=t and destination_flow=any(streams)
    union select tenant_id,agent_base_stream from flows where tenant_id=t and flow_id=any(streams) and agent_base_stream is not null
    on conflict(tenant_id,flow_id) do update set after_seq=0,after_ordinal=-1,not_before=greatest(fork_gc.not_before,excluded.not_before);
  delete from flow_segments where tenant_id=t and destination_flow=any(streams);
  delete from inboxes where tenant_id=t and pi_session_id=any(streams);
  delete from conversation_worlds where tenant_id=t and pi_session_id=any(streams);
  return next;
end $$;

-- Inspect at most 512 message keys per transaction, including those kept by a
-- peer. A detach resets the cursor on each source whose reachability changed.
create or replace function collect_flow_batch(t uuid) returns boolean language plpgsql set search_path from current as $$
declare work fork_gc%rowtype; last_seq bigint; last_ord int; chunk int; base uuid;
begin
  perform pg_advisory_xact_lock(hashtextextended(t::text,17));
  select * into work from fork_gc where tenant_id=t and not_before<=statement_timestamp() and flow_delivery_allows_gc(t,flow_id) order by not_before,flow_id limit 1 for update;
  if not found then return false; end if;
  if exists(select from sessions where tenant_id=t and flow_id=work.flow_id) then
    delete from fork_gc where tenant_id=t and flow_id=work.flow_id;
    return true;
  end if;
  if not exists(select from flow_segments where tenant_id=t and source_flow=work.flow_id) then
    select agent_base_stream into base from flows where tenant_id=t and flow_id=work.flow_id;
    if base is not null then
      update flows set agent_base_stream=null,agent_base_seq=null,agent_base_ordinal=null
        where tenant_id=t and flow_id=work.flow_id;
      insert into fork_gc(tenant_id,flow_id,not_before) values(t,base,work.not_before)
        on conflict(tenant_id,flow_id) do update set after_seq=0,after_ordinal=-1,not_before=greatest(fork_gc.not_before,excluded.not_before);
    end if;
  end if;
  with page as materialized (
    select m.commit_seq,m.ordinal,m.entry_id,m.document_id,m.conversation_id
    from messages m where m.tenant_id=t and m.pi_session_id=work.flow_id
      and (m.commit_seq,m.ordinal)>(work.after_seq,work.after_ordinal) order by m.commit_seq,m.ordinal limit 512
  ), discarded as (
    delete from messages m using page p where m.tenant_id=t and m.pi_session_id=work.flow_id
      and m.role not in ('pma.model-retry','pma.compact-request','pma.compact-range','pma.compact-task','pma.compact-submission') and (m.commit_seq,m.ordinal)=(p.commit_seq,p.ordinal)
      and not exists(select from flow_segments g where g.tenant_id=t and g.source_flow=work.flow_id
        and g.conversation_id=p.conversation_id and p.entry_id between g.first_entry and g.last_entry and p.commit_seq<=g.through_seq)
      and (p.document_id is null or (
        not exists(select from flows f where f.tenant_id=t and
          (f.agent_base_stream,f.agent_base_seq,f.agent_base_ordinal)=(work.flow_id,p.commit_seq,p.ordinal))
        and not exists(select from flow_segments g join message_entries e on e.tenant_id=g.tenant_id
          and e.pi_session_id=g.source_flow and e.conversation_id=g.conversation_id
          and e.entry_id between g.first_entry and g.last_entry and e.commit_seq<=g.through_seq
          where g.tenant_id=t and g.source_flow=work.flow_id and g.conversation_id=p.conversation_id
          and e.commit_seq>=p.commit_seq and e.commit_seq<coalesce((select n.commit_seq from messages n
            where n.tenant_id=t and n.pi_session_id=work.flow_id and n.conversation_id=p.conversation_id
            and n.document_id is not null and (n.commit_seq,n.ordinal)>(p.commit_seq,p.ordinal)
            order by n.commit_seq,n.ordinal limit 1),9223372036854775807)))))
  select commit_seq,ordinal into last_seq,last_ord from page order by commit_seq desc,ordinal desc limit 1;
  if found then
    update fork_gc set after_seq=last_seq,after_ordinal=last_ord where tenant_id=t and flow_id=work.flow_id;
    return true;
  end if;
  -- Boundary rows have Kafka positions and no native coordinate. Collect
  -- them after the native scan, retaining seals of Turns still shared by a Fork.
  delete from messages where ctid in (
    select m.ctid from messages m join TURN_RELATION r on r.id=m.run_id and r.tenant_id=t
    where m.tenant_id=t and m.pi_session_id=work.flow_id and m.role in ('pma.writer-seal','pma.late-seal','pma.interrupted-text','pma.model-retry','pma.compact-task','pma.compact-submission','pma.tool-catalog','pma.compact-request','pma.compact-range')
      and not exists(select from flow_segments g where g.tenant_id=t and g.source_flow=work.flow_id
        and g.through_position>=r.mailbox_position)
    limit 512);
  get diagnostics chunk=row_count;
  if chunk=512 then return true; end if;
  delete from flow_input_assets a where a.tenant_id=t and a.source_flow=work.flow_id and a.request_key<>a.run_id::text
    and not exists(select from messages m where m.tenant_id=t and m.pi_session_id=a.source_flow
      and m.run_id=a.run_id and m.source_input_id=a.request_key);
  delete from TURN_RELATION where id in (select r.id from TURN_RELATION r where r.tenant_id=t and r.session_id=work.flow_id
    and r.mailbox_position>coalesce((select max(g.through_position) from flow_segments g
      where g.tenant_id=t and g.source_flow=work.flow_id),0)
    and not exists(select from messages m where m.tenant_id=t and m.run_id=r.id)
    order by r.mailbox_position limit 512);
  get diagnostics chunk=row_count;
  if chunk=512 then return true; end if;
  delete from fork_gc where tenant_id=t and flow_id=work.flow_id;
  delete from flows f where f.tenant_id=t and f.flow_id=work.flow_id
    and not exists(select from flow_segments where tenant_id=t and source_flow=f.flow_id)
    and not exists(select from messages where tenant_id=t and pi_session_id=f.flow_id);
  return true;
end $$;
