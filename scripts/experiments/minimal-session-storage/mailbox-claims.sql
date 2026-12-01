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

create trigger wake_new_mail after insert on user_or_agent_messages for each row
  when(new.turn_id is null and new.state='pending') execute function signal_mail_head();
create trigger wake_released_mail after update of turn_id,state on user_or_agent_messages for each row
  when(new.turn_id is null and new.state='pending' and (old.turn_id is not null or old.state<>'pending'))
  execute function signal_mail_head();
