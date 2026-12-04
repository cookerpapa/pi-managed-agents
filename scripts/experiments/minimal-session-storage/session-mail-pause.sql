-- Applied after Flow naming on both fresh installs and drained upgrades.
-- Retain the individual delivery, attachment references and immutable arrival order.
do $$
begin
  if exists(select from user_or_agent_messages m join sessions s
      on (s.tenant_id,s.id)=(m.tenant_id,m.session_id)
      where m.state='held' and (not s.agent_mail_paused or m.source<>'agent'
        or m.turn_id is not null or m.starts_turn)) then
    raise exception 'Paused Agent mail has no matching Session pause';
  end if;
end $$;
alter table user_or_agent_messages drop constraint user_or_agent_messages_state_check,
  drop constraint user_or_agent_messages_check1;

create view deliverable_session_mail as
 select m.tenant_id,m.session_id,m.id,m.turn_id,m.starts_turn,m.mode,m.position,m.scheduled_origin
 from user_or_agent_messages m join sessions s on (s.tenant_id,s.id)=(m.tenant_id,m.session_id)
 where m.state='pending' and (m.source<>'agent' or not s.agent_mail_paused);

-- Activity flags and notifications only take effect after the control transaction commits.
create or replace function finish_session_mail() returns trigger language plpgsql set search_path from current as $$
declare sid uuid; cutoff bigint;
begin
  select id into sid from sessions where tenant_id=new.tenant_id and flow_id=new.flow_id for no key update;
  if sid is null then return null; end if;
  if new.state='cancelled' and new.stop_request is not null then
    cutoff:=(new.stop_request->>'mailThrough')::bigint;
    update sessions set agent_mail_paused=true where tenant_id=new.tenant_id and id=sid;
    update user_or_agent_messages set state='withdrawn',body=case when source='command' then '' else body end,
        withdrawing=false,return_requested=(source='user')
      where tenant_id=new.tenant_id and session_id=sid and (turn_id=new.id or (turn_id is null and arrival_position<=cutoff))
        and source in ('user','schedule','command') and state in ('pending','sending');
  end if;
  update user_or_agent_messages set state='withdrawn',withdrawing=false
    where turn_id=new.id and withdrawing and state in ('pending','sending');
  update user_or_agent_messages set turn_id=null,state='pending',starts_turn=false,boundary_task=null,
      steer_notice=null,steer_seen_epoch=null
    where turn_id=new.id and state in ('pending','sending');
  perform notify_session_mail_head(new.tenant_id,sid);
  return null;
end $$;

-- While the prior wire is in service, notify the local Worker on request. Only
-- the effective ordered outcome above owns mail disposition and the pause flag.
drop trigger agent_mail_stop on turns;
drop function pause_agent_mail() restrict;
create function notify_worker_stop() returns trigger language plpgsql set search_path from current as $$
declare route text;
begin
  select w.id||'/'||w.boot_id||':'||l.lease_id into route from session_leases l join workers w on w.id=l.worker_id
    where l.lease_id=new.lease_id and l.released_at is null;
  if route is not null then perform pg_notify('pma_segment_ready_'||md5(tg_table_schema),'stop:'||route); end if;
  return null;
end $$;
create trigger agent_mail_stop after update of state on turns for each row
  when(new.state='cancel_requested' and old.state<>new.state and new.lease_id is not null)
  execute function notify_worker_stop();

create or replace function notify_session_mail_head(tenant uuid,target uuid) returns void
language plpgsql set search_path from current as $$
declare flow uuid; first_input uuid; src uuid; version text;
begin
  select s.flow_id,m.id into flow,first_input from sessions s cross join lateral
    (select id from deliverable_session_mail where tenant_id=tenant and session_id=target
      and turn_id is null order by position limit 1) m
    where s.tenant_id=tenant and s.id=target;
  if not found then return; end if;
  if exists(select from turns where tenant_id=tenant and flow_id=flow and
      (state not in ('completed','cancelled','failed','timed_out') or (output_seal_id is not null and output_sealed_at is null))) then return; end if;
  select t.flow_id,case when t.state in ('completed','cancelled') and t.output_sealed_at is not null
    then t.output_seal_id::text end into src,version from turns t where t.tenant_id=tenant and t.flow_id=flow order by t.mailbox_position desc limit 1;
  if not found then
    select f.source_flow,t.output_seal_id::text into src,version
      from (select source_flow from flow_segments where tenant_id=tenant and destination_flow=flow order by segment_no desc limit 1) f
      cross join lateral (select output_seal_id from turns where tenant_id=tenant and flow_id=f.source_flow
        and state in ('completed','cancelled') and output_sealed_at is not null order by mailbox_position desc limit 1) t;
  end if;
  perform pg_notify('pma_segment_ready_'||md5(current_schema()),
    case when version is null then target::text else json_build_array(tenant,target,first_input,version,flow,src)::text end);
end $$;

create or replace function signal_mail_head() returns trigger language plpgsql set search_path from current as $$
begin
  if new.source='agent' and (select agent_mail_paused from sessions where (tenant_id,id)=(new.tenant_id,new.session_id)) then return null; end if;
  if not exists(select from deliverable_session_mail where tenant_id=new.tenant_id and session_id=new.session_id
      and turn_id is null and position<new.position) then
    perform notify_session_mail_head(new.tenant_id,new.session_id);
  end if;
  return null;
end $$;

create or replace function notify_segment_steer() returns trigger language plpgsql set search_path from current as $$
declare route text;
begin
  if new.starts_turn or new.mode <> 'steer' or new.state <> 'pending' then return new; end if;
  if tg_op='UPDATE' and old.mode='steer' and old.state='pending' and old.turn_id is not distinct from new.turn_id then return new; end if;
  new.steer_notice:=nextval('steer_notice_seq');
  new.steer_seen_epoch:=null;
  select w.id||'/'||w.boot_id||':'||l.lease_id into route
    from sessions s join turns r on r.tenant_id=s.tenant_id and r.flow_id=s.flow_id join session_leases l on l.lease_id=r.lease_id join workers w on w.id=l.worker_id
    where s.id=new.session_id and s.tenant_id=new.tenant_id and (new.source<>'agent' or not s.agent_mail_paused) and (new.turn_id is null or r.id=new.turn_id) and r.state='running' and r.output_seal_id is null
      and l.released_at is null and l.writer_failed_at is null;
  if route is not null then
    perform pg_notify('pma_segment_ready_'||md5(tg_table_schema),'steer:'||route||':'||new.steer_notice);
  end if;
  return new;
end $$;

create or replace function acknowledge_segment_steer(worker uuid,boot uuid,writer uuid,notice bigint) returns void
language plpgsql set search_path from current as $$
begin
  perform s.id from sessions s join turns r on r.tenant_id=s.tenant_id and r.flow_id=s.flow_id
    join session_leases l on l.lease_id=r.lease_id join workers w on w.id=l.worker_id
    where r.lease_id=writer and w.id=worker and w.boot_id=boot and r.output_seal_id is null for no key update of s;
  if not found then return; end if;
  update user_or_agent_messages m set steer_seen_epoch=r.fencing_token
    from sessions s join turns r on r.tenant_id=s.tenant_id and r.flow_id=s.flow_id join session_leases l on l.lease_id=r.lease_id join workers w on w.id=l.worker_id
    where r.lease_id=writer and w.id=worker and w.boot_id=boot and w.state='ready' and l.fencing_token=r.fencing_token
      and l.released_at is null and l.writer_failed_at is null and l.valid_until>clock_timestamp()
      and r.state='running' and r.output_seal_id is null and m.tenant_id=r.tenant_id and m.session_id=s.id and m.turn_id is null
      and (m.source<>'agent' or not s.agent_mail_paused) and m.state='pending' and m.mode='steer' and m.steer_notice<=notice and m.steer_seen_epoch is distinct from r.fencing_token;
end $$;


-- Preserve the v39 fork cutoff logic while changing just its quiescence test.
do $$
declare func regprocedure := 'detach_message_window(uuid,uuid,uuid,uuid,bigint,bigint,text,text)'::regprocedure;
  definition text := pg_get_functiondef(func);
  was text := 'from user_or_agent_messages m where m.tenant_id=t and m.session_id=window_id';
begin
  if strpos(definition,was)=0 then raise exception 'Unexpected history retirement admission'; end if;
  execute replace(definition,was,was||' and (m.source<>''agent'' or not own.agent_mail_paused)');
end $$;
update user_or_agent_messages set state='pending' where state='held';
drop index session_held_agent_mail;
alter table user_or_agent_messages
  add constraint session_mail_state check(state in ('pending','sending','placed','withdrawn')),
  add constraint session_mail_assignment check(turn_id is not null or (state in ('pending','withdrawn') and not starts_turn));
