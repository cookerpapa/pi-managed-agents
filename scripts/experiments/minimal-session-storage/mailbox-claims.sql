-- Installed after the independent Turn queue. Existing queued Turns can drain;
-- new inputs become eligible without allocating a Turn or freezing its settings.
alter table user_or_agent_messages drop constraint user_or_agent_messages_check,
  drop constraint user_or_agent_messages_source_check,
  add column scheduled_origin jsonb,
  add check (source in ('user','agent','schedule')),
  add check ((source='schedule')=(scheduled_origin is not null)),
  add check ((turn_id is not null or (state in ('pending','held','withdrawn') and not starts_turn))
    and (state<>'held' or (turn_id is null and source='agent')));
create index pending_mail_heads on user_or_agent_messages(position)
  where turn_id is null and state='pending';
create index pending_mail_in_session on user_or_agent_messages(tenant_id,session_id,position)
  where turn_id is null and state='pending';

create function signal_mail_head() returns trigger language plpgsql set search_path from current as $$
declare flow uuid; src uuid; version text; payload text;
begin
  if exists(select from user_or_agent_messages where tenant_id=new.tenant_id and session_id=new.session_id
    and turn_id is null and state='pending' and position<new.position) then return null; end if;
  select flow_id into flow from sessions where tenant_id=new.tenant_id and id=new.session_id;
  if flow is null then return null; end if;
  select t.session_id,t.history_head->>'version' into src,version from turns t
    where t.tenant_id=new.tenant_id and t.session_id=flow order by t.mailbox_position desc limit 1;
  if not found then
    select f.source_flow,t.history_head->>'version' into src,version
      from (select source_flow from flow_segments where tenant_id=new.tenant_id and destination_flow=flow
        order by segment_no desc limit 1) f cross join lateral (select history_head from turns
        where tenant_id=new.tenant_id and session_id=f.source_flow and state='completed' and history_head is not null
        order by mailbox_position desc limit 1) t;
  end if;
  payload:=case when version is null then new.session_id::text
    else json_build_array(new.tenant_id,new.session_id,new.id,version,flow,src)::text end;
  perform pg_notify('pma_segment_ready_'||md5(tg_table_schema),payload);
  return null;
end $$;
create trigger wake_new_mail after insert on user_or_agent_messages for each row
  when(new.turn_id is null and new.state='pending') execute function signal_mail_head();
create trigger wake_released_mail after update of turn_id,state on user_or_agent_messages for each row
  when(new.turn_id is null and new.state='pending' and (old.turn_id is not null or old.state<>'pending'))
  execute function signal_mail_head();

create or replace function finish_session_mail() returns trigger language plpgsql set search_path from current as $$
begin
  perform id from sessions where tenant_id=new.tenant_id and flow_id=new.session_id for no key update;
  if new.state='cancelled' or old.state='cancel_requested' then
    update user_or_agent_messages set state='withdrawn',withdrawing=false,return_requested=(source='user')
      where turn_id=new.id and source in ('user','schedule') and state in ('pending','sending');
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
