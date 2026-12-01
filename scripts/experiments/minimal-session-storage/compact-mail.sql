-- Manual commands use the ordinary Session ready queue but never become chat inputs.
alter table user_or_agent_messages drop constraint if exists user_or_agent_messages_source_check,
  drop constraint if exists user_or_agent_messages_mode_check, drop constraint if exists compact_mail_shape,
  add constraint user_or_agent_messages_source_check check(source in ('user','agent','schedule','command')),
  add constraint user_or_agent_messages_mode_check check(mode in ('input','steer','follow_up','compact')),
  add constraint compact_mail_shape check ((source='command')=(mode='compact') and (mode<>'compact' or uploads='[]'::jsonb));
create index if not exists session_compact_mail on user_or_agent_messages(tenant_id,session_id,position desc) where mode='compact';
create index if not exists pending_turn_compacts on user_or_agent_messages(turn_id) where mode='compact' and state='pending';

create or replace function signal_running_compact() returns trigger language plpgsql set search_path from current as $$
declare route text;
begin
  select w.id||'/'||w.boot_id||':'||l.lease_id into route from turns t join session_leases l on t.lease_id=l.lease_id
    join workers w on w.id=l.worker_id where t.id=new.turn_id and t.state='running' and t.output_seal_id is null and l.released_at is null;
  if route is not null then perform pg_notify('pma_segment_ready_'||md5(tg_table_schema),'compact:'||route); end if;
  return null;
end $$;
create or replace trigger active_compact_mail after insert or update of turn_id,state on user_or_agent_messages
for each row when(new.mode='compact' and new.turn_id is not null and new.state='pending') execute function signal_running_compact();

create or replace function finish_session_mail() returns trigger language plpgsql set search_path from current as $$
begin
  perform id from sessions where tenant_id=new.tenant_id and flow_id=new.session_id for no key update;
  if new.state='cancelled' or old.state='cancel_requested' then
    update user_or_agent_messages set state='withdrawn',body=case when source='command' then '' else body end,withdrawing=false,return_requested=(source='user')
      where turn_id=new.id and source in ('user','schedule','command') and state in ('pending','sending');
    update user_or_agent_messages set turn_id=null,state='held',starts_turn=false,
      boundary_task=null,steer_notice=null,steer_seen_epoch=null
      where turn_id=new.id and source='agent' and state in ('pending','sending');
  else
    update user_or_agent_messages set state='withdrawn',withdrawing=false where turn_id=new.id and withdrawing and state in ('pending','sending');
    update user_or_agent_messages set turn_id=null,state='pending',starts_turn=false,boundary_task=null,
      steer_notice=null,steer_seen_epoch=null where turn_id=new.id and state in ('pending','sending');
  end if;
  return null;
end $$;

-- Command submission, assignment and withdrawal can happen with no Worker. Wake
-- only interested Session viewers through the existing role management listener.
create or replace function signal_compact_observers() returns trigger language plpgsql set search_path from current as $$
begin
  perform pg_notify('pma_segment_ready_'||md5(tg_table_schema),'compact-view:'||new.tenant_id||':'||new.session_id);
  return null;
end $$;
create or replace trigger compact_observer_mail after insert or update of state,turn_id on user_or_agent_messages
for each row when(new.mode='compact' and new.state in ('pending','withdrawn'))
execute function signal_compact_observers();
