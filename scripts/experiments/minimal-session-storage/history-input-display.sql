alter table user_or_agent_messages add column if not exists command_flow uuid,
  add column if not exists opening_display jsonb;
-- The reservation already holds the Turn and returns its immutable position.
-- Clear the transient copy on the ordinary post-projection mailbox update.
create or replace function release_opening_display() returns trigger language plpgsql as $$
begin new.opening_display:=null; return new; end $$;
create or replace trigger release_opening_display before update of state on user_or_agent_messages for each row
  when(old.opening_display is not null and new.state<>'sending') execute function release_opening_display();
create or replace function stamp_placed_input() returns trigger language plpgsql set search_path from current as $$
declare mail user_or_agent_messages%rowtype;
begin
  if new.role='pma.compact-request' then
    select * into mail from user_or_agent_messages where tenant_id=new.tenant_id and id=new.compact_request_id and exists(select from sessions s where s.tenant_id=new.tenant_id and s.flow_id=new.pi_session_id and s.id=user_or_agent_messages.session_id);
    if not found or not mail.starts_turn then return new; end if;
  else
    if new.source_input_id !~* '^[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}$' then return new; end if;
    select * into mail from user_or_agent_messages where tenant_id=new.tenant_id and id=new.source_input_id::uuid and exists(select from sessions s where s.tenant_id=new.tenant_id and s.flow_id=new.pi_session_id and s.id=user_or_agent_messages.session_id) and state in ('sending','placed');
    if not found then return new; end if;
  end if;
  new.input_display:=coalesce(mail.opening_display,'{}'::jsonb)||jsonb_strip_nulls(jsonb_build_object(
    'source',mail.source,'scheduledOrigin',mail.scheduled_origin,
    'text',case when new.role='user' and (mail.uploads<>'[]'::jsonb or
       (new.content::jsonb#>'{model,0,content}') is distinct from to_jsonb(mail.body)) then mail.body end,
    'uploads',nullif(mail.uploads,'[]'::jsonb)));
  return new;
end $$;
drop trigger if exists stamp_placed_input on messages;
create trigger stamp_placed_input before insert on messages for each row
 when ((new.role='user' and new.source_input_id is not null) or new.role='pma.compact-request')
 execute function stamp_placed_input();
