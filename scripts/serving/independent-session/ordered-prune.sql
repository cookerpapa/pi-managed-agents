-- One control reservation per idle Session. It owns a generation but no Worker lease.
create table history_prune_requests (
  operation_id uuid primary key default gen_random_uuid(), tenant_id uuid not null,
  session_id uuid not null, request_key text not null, fingerprint text not null,
  old_flow uuid not null, new_flow uuid not null default gen_random_uuid(),
  generation bigint not null, anchor text not null, address jsonb not null,
  published_at timestamptz, settled_at timestamptz, failure text,
  unique(tenant_id,session_id,request_key),
  foreign key(tenant_id,session_id) references sessions(tenant_id,id) on delete cascade
);
create unique index one_pending_prune on history_prune_requests(tenant_id,session_id) where settled_at is null;
create index unpublished_prunes on history_prune_requests(operation_id) where published_at is null and settled_at is null;
grant select(operation_id,tenant_id,session_id,old_flow,new_flow,generation,settled_at) on history_prune_requests to pma_history_projector;
alter table sessions add column pending_prune uuid;
create function guard_reserved_flow() returns trigger language plpgsql set search_path from current as $$
begin
  if tg_op='DELETE' then
    if old.pending_prune is null then return old; end if;
  elsif new.flow_id=old.flow_id then
    return new;
  elsif old.pending_prune::text=nullif(current_setting('pma.observed_prune',true),'')
    and exists(select from history_prune_requests r where r.operation_id=old.pending_prune
      and r.tenant_id=old.tenant_id and r.session_id=old.id and r.new_flow=new.flow_id and r.settled_at is null) then
    return new;
  end if;
  raise exception 'Flow change requires observed history maintenance' using errcode='PZ004';
end $$;
create trigger guard_reserved_flow before delete or update of flow_id on sessions
  for each row execute function guard_reserved_flow();

create function reserve_history_prune(t uuid,s uuid,k text,digest text,anchor_token text,point jsonb, proposed_id uuid default gen_random_uuid())
returns history_prune_requests language plpgsql set search_path from current as $$
declare own sessions%rowtype; request history_prune_requests%rowtype; epoch bigint;
begin
  perform from public.sessions where tenant_id=t and id=s and pruned_at is null for no key update;
  if not found then raise exception 'Conversation is unavailable' using errcode='PZ005'; end if;
  select * into own from sessions where tenant_id=t and id=s for update;
  if not found then raise exception 'Session is unavailable' using errcode='PZ005'; end if;
  if exists(select from public.conversation_prune_operations where tenant_id=t and session_id=s and idempotency_key=k) then
    return null; -- The original receipt may have committed while intake waited for the Session lock.
  end if;
  select * into request from history_prune_requests where tenant_id=t and session_id=s and request_key=k;
  if found then
    if request.fingerprint<>digest then raise exception 'Prune key reused' using errcode='PZ006'; end if;
    return request;
  end if;
  if own.pending_prune is not null or own.flow_id<>(point->>'window')::uuid
    or exists(select from turns where tenant_id=t and flow_id=own.flow_id and
      (state not in ('completed','cancelled','timed_out','failed') or (output_seal_id is not null and output_sealed_at is null)))
    or exists(select from user_or_agent_messages where tenant_id=t and session_id=s and state='pending' and turn_id is null and (source<>'agent' or not own.agent_mail_paused))
    then raise exception 'History changed or Session is busy' using errcode='PZ004'; end if;
  insert into public.pi_sessions(tenant_id,id) values(t,s::text) on conflict do nothing;
  update public.pi_sessions set lease_epoch=lease_epoch+1 where tenant_id=t and id=s::text and lease_epoch<9007199254740991
    and not exists(select from public.session_leases where tenant_id=t and pi_session_id=s::text and released_at is null)
    returning lease_epoch into epoch;
  if not found then raise exception 'Generation unavailable' using errcode='PZ004'; end if;
  insert into history_prune_requests(operation_id,tenant_id,session_id,request_key,fingerprint,old_flow,generation,anchor,address)
    values(proposed_id,t,s,k,digest,own.flow_id,epoch,anchor_token,point) returning * into request;
  update sessions set pending_prune=request.operation_id where tenant_id=t and id=s;
  return request;
end $$;

do $$
declare shape text;
begin
  select pg_get_expr(conbin,conrelid) into strict shape from pg_constraint
    where conrelid='messages'::regclass and conname='message_record_shape';
  alter table messages drop constraint message_record_shape;
  execute format('alter table messages add constraint message_record_shape check ((role<>''pma.history-prune'' and (%s)) or
    (role=''pma.history-prune'' and source_offset is not null and num_nonnulls(entry_id,conversation_id,document_id,
    commit_seq,ordinal,sealed_writer_id,source_input_id,source_writer_id)=0))',shape);
end $$;
create unique index prune_fact_operation on messages(tenant_id,((content::jsonb)->>'operationId')) where role='pma.history-prune';
create index prune_observation on messages(source_topic,source_partition,source_offset) where role='pma.history-prune';
create index prune_session_boundary on messages(tenant_id,((content::jsonb)->>'sessionId'),source_offset desc) where role='pma.history-prune';

-- Each source may be shared and detached by commands on different partitions.
create table prune_gc_bounds(
  tenant_id uuid not null, flow_id uuid not null, source_id text not null, partition integer not null,
  through_offset bigint not null, primary key(tenant_id,flow_id,source_id,partition),
  foreign key(tenant_id,flow_id) references fork_gc(tenant_id,flow_id) on delete cascade
);
create function capture_prune_gc_bound() returns trigger language plpgsql set search_path from current as $$
declare proof jsonb:=nullif(current_setting('pma.prune_bound',true),'')::jsonb;
begin
  if proof is not null then
    insert into prune_gc_bounds values(new.tenant_id,new.flow_id,proof->>'sourceId',(proof->>'partition')::int,(proof->>'offset')::bigint)
      on conflict(tenant_id,flow_id,source_id,partition) do update set through_offset=greatest(prune_gc_bounds.through_offset,excluded.through_offset);
  end if;
  return null;
end $$;
create trigger capture_prune_gc_bound after insert or update of not_before on fork_gc
  for each row execute function capture_prune_gc_bound();
alter function flow_delivery_allows_gc(uuid,uuid) rename to flow_delivery_settled;
create function flow_delivery_allows_gc(t uuid,physical uuid) returns boolean language sql stable set search_path from current as $$
  select flow_delivery_settled(t,physical) and not exists(
    select from prune_gc_bounds b where b.tenant_id=t and b.flow_id=physical
    and ((nullif(current_setting('pma.gc_floors',true),'')::jsonb #>> array[b.source_id,b.partition::text])::bigint>b.through_offset) is not true)
$$;

create function observe_history_prune(t uuid, operation uuid, src_id text,part int,pos bigint) returns void
language plpgsql set search_path from current as $$
declare r history_prune_requests%rowtype; last_entry bigint; children uuid[]; removed bigint; stamp timestamptz; reason text;
begin
  select * into strict r from history_prune_requests where tenant_id=t and operation_id=operation for update;
  if r.settled_at is not null then return; end if;
  perform pg_advisory_xact_lock(hashtextextended(t::text,17));
  perform from public.sessions where tenant_id=t and id=r.session_id for update;
  perform from sessions where tenant_id=t and id=r.session_id and flow_id=r.old_flow and pending_prune=operation for no key update;
  if not found then raise exception 'Lost prune reservation'; end if;
  begin
    perform set_config('pma.observed_prune',operation::text,true);
    last_entry:=pin_web_position(t,r.session_id,r.new_flow,r.address);
    perform set_config('pma.prune_bound',jsonb_build_object('sourceId',src_id,'partition',part,'offset',pos)::text,true);
    select members,removed_turns into strict children,removed from detach_message_window(t,r.session_id,r.new_flow,null,1,last_entry,'visible',r.request_key);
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
  exception when sqlstate 'PZ004' or sqlstate 'PZ005' then
    reason:=sqlstate;
  end;
  if reason is null then
    delete from history_prune_requests where operation_id=operation;
  else
    update history_prune_requests set settled_at=clock_timestamp(),failure=reason where operation_id=operation;
  end if;
  update sessions set pending_prune=null where tenant_id=t and id=r.session_id;
  perform open_next_session_turn(t,r.session_id);
end $$;
