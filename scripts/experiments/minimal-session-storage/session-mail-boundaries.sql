-- Install on a drained activation. A message's ordering for Stop is immutable
-- even if the user later swaps its delivery position with another message.
alter table user_or_agent_messages add column arrival_position bigint;
update user_or_agent_messages set arrival_position=position;
alter table user_or_agent_messages alter column arrival_position set not null;
create function stamp_mail_arrival() returns trigger language plpgsql as $$
begin new.arrival_position:=new.position; return new; end $$;
create trigger mail_arrival before insert on user_or_agent_messages for each row execute function stamp_mail_arrival();
create index session_mail_arrivals on user_or_agent_messages(tenant_id,session_id,arrival_position desc);
create index session_pending_modes on user_or_agent_messages(tenant_id,session_id,mode,position)
  where turn_id is null and state='pending';
create unique index one_followup_reservation on user_or_agent_messages(turn_id,boundary_task)
  where mode='follow_up' and state='sending' and boundary_task is not null;
-- Fresh children previously used strict input. Their first delivery still opens a Turn.
update user_or_agent_messages set mode='follow_up' where source in ('agent','schedule') and mode='input';
alter table user_or_agent_messages add constraint user_only_strict_input check(mode<>'input' or source='user');
update user_or_agent_messages set turn_id=null,boundary_task=null
  where turn_id is not null and state='pending' and not starts_turn and mode<>'compact';

create or replace function notify_segment_steer() returns trigger language plpgsql set search_path from current as $$
declare route text;
begin
  if new.starts_turn or new.mode <> 'steer' or new.state <> 'pending' then return new; end if;
  if tg_op='UPDATE' and old.mode='steer' and old.state='pending' and old.turn_id is not distinct from new.turn_id then return new; end if;
  new.steer_notice:=nextval('steer_notice_seq');
  new.steer_seen_epoch:=null;
  select w.id||'/'||w.boot_id||':'||l.lease_id into route
    from sessions s join turns r on r.tenant_id=s.tenant_id and r.session_id=s.flow_id join session_leases l on l.lease_id=r.lease_id join workers w on w.id=l.worker_id
    where s.id=new.session_id and s.tenant_id=new.tenant_id and (new.turn_id is null or r.id=new.turn_id) and r.state='running' and r.output_seal_id is null
      and l.released_at is null and l.writer_failed_at is null;
  if route is not null then
    perform pg_notify('pma_segment_ready_'||md5(tg_table_schema),'steer:'||route||':'||new.steer_notice);
  end if;
  return new;
end $$;

create or replace function acknowledge_segment_steer(worker uuid,boot uuid,writer uuid,notice bigint) returns void
language plpgsql set search_path from current as $$
begin
  perform s.id from sessions s join turns r on r.tenant_id=s.tenant_id and r.session_id=s.flow_id
    join session_leases l on l.lease_id=r.lease_id join workers w on w.id=l.worker_id
    where r.lease_id=writer and w.id=worker and w.boot_id=boot and r.output_seal_id is null for no key update of s;
  if not found then return; end if;
  update user_or_agent_messages m set steer_seen_epoch=r.fencing_token
    from sessions s join turns r on r.tenant_id=s.tenant_id and r.session_id=s.flow_id join session_leases l on l.lease_id=r.lease_id join workers w on w.id=l.worker_id
    where r.lease_id=writer and w.id=worker and w.boot_id=boot and w.state='ready' and l.fencing_token=r.fencing_token
      and l.released_at is null and l.writer_failed_at is null and l.valid_until>clock_timestamp()
      and r.state='running' and r.output_seal_id is null and m.tenant_id=r.tenant_id and m.session_id=s.id and m.turn_id is null
      and m.state='pending' and m.mode='steer' and m.steer_notice<=notice and m.steer_seen_epoch is distinct from r.fencing_token;
end $$;

create or replace function finish_session_mail() returns trigger language plpgsql set search_path from current as $$
declare sid uuid; cutoff bigint;
begin
  select id into sid from sessions where tenant_id=new.tenant_id and flow_id=new.session_id for no key update;
  if sid is null then return null; end if;
  if new.state='cancelled' or old.state='cancel_requested' then
    cutoff:=(new.stop_request->>'mailThrough')::bigint;
    update user_or_agent_messages set state='withdrawn',body=case when source='command' then '' else body end,withdrawing=false,return_requested=(source='user')
      where tenant_id=new.tenant_id and session_id=sid and (turn_id=new.id or (turn_id is null and arrival_position<=cutoff))
        and source in ('user','schedule','command') and state in ('pending','sending');
    update user_or_agent_messages set turn_id=null,state='held',starts_turn=false,boundary_task=null,steer_notice=null,steer_seen_epoch=null
      where tenant_id=new.tenant_id and session_id=sid and (turn_id=new.id or (turn_id is null and arrival_position<=cutoff))
        and source='agent' and state in ('pending','sending');
  else
    update user_or_agent_messages set state='withdrawn',withdrawing=false where turn_id=new.id and withdrawing and state in ('pending','sending');
    update user_or_agent_messages set turn_id=null,state='pending',starts_turn=false,boundary_task=null,steer_notice=null,steer_seen_epoch=null
      where turn_id=new.id and state in ('pending','sending');
  end if;
  perform notify_session_mail_head(new.tenant_id,sid);
  return null;
end $$;
