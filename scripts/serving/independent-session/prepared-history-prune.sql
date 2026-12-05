-- The parent and retiring children share the reservation until control applies the Kafka fact.
create index reserved_prune_sessions on sessions(tenant_id,pending_prune) where pending_prune is not null;
grant select(anchor) on history_prune_requests to pma_history_projector;

create function prepare_history_prune(r history_prune_requests) returns void
language plpgsql set search_path from current as $$
declare members uuid[]; n int;
begin
  perform pg_advisory_xact_lock(hashtextextended(r.tenant_id::text,17));
  perform pin_web_position(r.tenant_id,r.session_id,r.new_flow,r.address);
  with recursive retired(id) as (
    select c.id from sessions c where c.tenant_id=r.tenant_id and c.parent_session_id=r.session_id and not exists(
      select from turns w join flow_segments g on g.tenant_id=w.tenant_id and g.source_flow=w.flow_id
      left join messages call on call.tenant_id=w.tenant_id and call.flow_id=w.flow_id and call.entry_id=c.parent_call_entry
      where w.tenant_id=r.tenant_id and w.id=c.parent_turn_id and g.destination_flow=r.new_flow
        and w.mailbox_position<=g.through_position and (c.parent_call_entry is null or
          (c.parent_call_entry between g.first_entry and g.last_entry and
           (c.parent_call_seq,call.ordinal)<=(g.through_seq,g.through_ordinal))))
    union all select c.id from sessions c join retired p on c.parent_session_id=p.id where c.tenant_id=r.tenant_id)
    select coalesce(array_agg(id),'{}') into members from retired;
  perform from sessions where tenant_id=r.tenant_id and id=any(members) order by id for update;
  if exists(select from sessions s join turns w on w.tenant_id=s.tenant_id and w.flow_id=s.flow_id
      where s.tenant_id=r.tenant_id and s.id=any(members) and
        ((w.state not in ('completed','failed','cancelled','timed_out') and
          not(w.state='queued' and w.started_at is null and w.lease_id is null))
         or (w.output_seal_id is not null and w.output_sealed_at is null)
         or (w.lease_id is not null and not exists(select from settled_history_turns h
           where h.tenant_id=w.tenant_id and h.flow_id=w.flow_id and h.id=w.id))))
    or exists(select from public.session_leases where tenant_id=r.tenant_id and pi_session_id=any(members::text[]) and released_at is null)
    then raise exception 'A retiring child is still running' using errcode='PZ004'; end if;
  update sessions set pending_prune=r.operation_id where tenant_id=r.tenant_id and id=any(members) and pending_prune is null;
  get diagnostics n=row_count;
  if n<>cardinality(members) then raise exception 'Overlapping history maintenance' using errcode='PZ004'; end if;
end $$;

create or replace function guard_reserved_flow() returns trigger language plpgsql set search_path from current as $$
begin
  if tg_op='DELETE' then
    if old.pending_prune is null or (old.pending_prune::text=nullif(current_setting('pma.observed_prune',true),'') and
       exists(select from history_prune_requests r where r.operation_id=old.pending_prune and r.session_id<>old.id)) then return old; end if;
  elsif new.flow_id=old.flow_id then
    return new;
  elsif old.pending_prune::text=nullif(current_setting('pma.observed_prune',true),'')
    and exists(select from history_prune_requests r where r.operation_id=old.pending_prune
      and r.tenant_id=old.tenant_id and r.session_id=old.id and r.new_flow=new.flow_id and r.settled_at is null) then
    return new;
  end if;
  raise exception 'Flow change requires observed history maintenance' using errcode='PZ004';
end $$;

create function check_child_prune_reservation() returns trigger language plpgsql set search_path from current as $$
declare reserved uuid;
begin
  select pending_prune into strict reserved from sessions where tenant_id=new.tenant_id and id=new.parent_session_id for no key update;
  if reserved is not null then raise exception 'Parent is being pruned' using errcode='PZ004'; end if;
  return new;
end $$;
create trigger check_child_prune_reservation before insert on sessions for each row
  when(new.parent_session_id is not null) execute function check_child_prune_reservation();

-- Migrate genuine retained cuts with their original coordinates. A floor without
-- its old event is an import, with no invented operation, anchor or Kafka offset.
do $$ declare shape text; begin
  select pg_get_expr(conbin,conrelid) into strict shape from pg_constraint where conrelid='messages'::regclass and conname='message_record_shape';
  alter table messages drop constraint message_record_shape;
  execute format('alter table messages add constraint message_record_shape check ((%s) or
    (role=''pma.history-prune'' and content::jsonb->>''origin''=''import'' and source_offset is null
    and num_nonnulls(commit_seq,ordinal,conversation_id,document_id,entry_id,source_input_id,source_writer_id,sealed_writer_id)=0))',shape);
end $$;
update messages m set flow_id=s.flow_id,content=(m.content::jsonb||jsonb_build_object(
    'oldFlow',m.flow_id,'keepThrough',receipt.anchor_position))::text
  from sessions s join session_history_edits e on e.tenant_id=s.tenant_id and e.session_id=s.id and e.new_flow_id=s.flow_id
  join public.conversation_prune_operations receipt on receipt.tenant_id=e.tenant_id and receipt.session_id=e.session_id
    and receipt.idempotency_key=e.operation_key
  where m.tenant_id=s.tenant_id and m.flow_id=e.old_flow_id and m.role='pma.history-prune'
    and m.content::jsonb->>'sessionId'=s.id::text and m.content::jsonb->>'newFlow'=s.flow_id::text;
insert into messages(tenant_id,flow_id,role,content)
  select s.tenant_id,s.flow_id,'pma.history-prune',jsonb_build_object('sessionId',s.id,'newFlow',s.flow_id,
    'fencingToken',s.retired_flow_fence,'origin','import')::text
  from sessions s where s.retired_flow_fence>0 and not exists(select from messages m where m.tenant_id=s.tenant_id
    and m.flow_id=s.flow_id and m.role='pma.history-prune' and m.content::jsonb->>'newFlow'=s.flow_id::text
    and (m.content::jsonb->>'fencingToken')::bigint>=s.retired_flow_fence);
drop trigger preserve_retired_flow_fence on sessions;
drop function preserve_retired_flow_fence();
alter table sessions drop column retired_flow_fence restrict;

-- v50 may have committed intake or projection immediately before the drained upgrade.
-- Keep the same operation, generation and original source offset across the handoff.
do $$ declare r history_prune_requests%rowtype; begin
  for r in select * from history_prune_requests where settled_at is null order by tenant_id,session_id loop
    begin
      if exists(select from user_or_agent_messages m where m.tenant_id=r.tenant_id and m.session_id=r.session_id
          and m.turn_id is null and m.state='pending' and m.source in ('user','command')) then
        raise exception 'User input already accepted on the old window' using errcode='PZ004';
      end if;
      perform prepare_history_prune(r);
      update messages set flow_id=r.new_flow,content=(content::jsonb||jsonb_build_object('oldFlow',r.old_flow,'keepThrough',r.anchor))::text
        where tenant_id=r.tenant_id and role='pma.history-prune' and flow_id=r.old_flow and content::jsonb->>'operationId'=r.operation_id::text;
    exception when sqlstate 'PZ004' or sqlstate 'PZ005' then
      update history_prune_requests set settled_at=clock_timestamp(),failure=sqlstate where operation_id=r.operation_id;
      update sessions set pending_prune=null where tenant_id=r.tenant_id and id=r.session_id;
      perform open_next_session_turn(r.tenant_id,r.session_id);
    end;
  end loop;
end $$;
-- An archived v50 operation may already have outlived its destination. Keep
-- its original provenance so replay always matches by operation and contents.
update messages set content=(content::jsonb||jsonb_build_object('oldFlow',flow_id))::text
  where role='pma.history-prune' and source_offset is not null and not(content::jsonb ? 'oldFlow');
create index flow_prune_history on messages(tenant_id,flow_id) where role='pma.history-prune';


create or replace function observe_history_prune(t uuid, operation uuid, src_id text,part int,pos bigint) returns void
language plpgsql set search_path from current as $$
declare r history_prune_requests%rowtype; last_entry bigint; children uuid[]; removed bigint; stamp timestamptz;
begin
  select * into strict r from history_prune_requests where tenant_id=t and operation_id=operation for update;
  if r.settled_at is not null then return; end if;
  perform pg_advisory_xact_lock(hashtextextended(t::text,17));
  perform from public.sessions where tenant_id=t and id=r.session_id for update;
  perform from sessions where tenant_id=t and id=r.session_id and flow_id=r.old_flow and pending_prune=operation for no key update;
  if not found then raise exception 'Lost prune reservation'; end if;
  perform set_config('pma.observed_prune',operation::text,true);
  select g.last_entry into strict last_entry from flow_segments g where g.tenant_id=t and g.destination_flow=r.new_flow order by g.segment_no desc limit 1;
  perform set_config('pma.prune_bound',jsonb_build_object('sourceId',src_id,'partition',part,'offset',pos)::text,true);
  select members,removed_turns into strict children,removed from detach_message_window(t,r.session_id,r.new_flow,null,1,last_entry,'prepared',r.request_key);
  perform set_config('pma.prune_bound','',true);
  if cardinality(children)>0 then
    delete from public.sessions where tenant_id=t and session_kind='subagent' and id=any(children);
    perform from public.pi_sessions where tenant_id=t and id=any(children::text[]) order by id for update nowait;
    if exists(select from public.session_leases where tenant_id=t and pi_session_id=any(children::text[]) and released_at is null)
      or exists(select from public.sessions where tenant_id=t and pi_session_id=any(children::text[])) then
      raise exception 'Child Session still in use' using errcode='PZ004';
    end if;
    delete from public.session_leases where tenant_id=t and pi_session_id=any(children::text[]) and released_at is not null;
    delete from public.pi_sessions where tenant_id=t and id=any(children::text[]);
  end if;
  stamp:=clock_timestamp();
  update public.sessions set state='idle',updated_at=stamp,last_active_at=stamp,next_mailbox_position=1 where tenant_id=t and id=r.session_id;
  insert into public.conversation_prune_operations(tenant_id,session_id,idempotency_key,request_sha256,anchor_position,pruned_turn_count,pruned_session_count,created_at)
    values(t,r.session_id,r.request_key,r.fingerprint,r.anchor,removed,cardinality(children),stamp);
  delete from history_prune_requests where operation_id=operation;
  update sessions set pending_prune=null where tenant_id=t and id=r.session_id;
  perform open_next_session_turn(t,r.session_id);
end $$;
