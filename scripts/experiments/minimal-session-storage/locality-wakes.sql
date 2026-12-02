create or replace function signal_ready_turn() returns trigger language plpgsql set search_path from current as $$
declare target uuid; src uuid; version text; payload text;
begin
  select s.id into target from sessions s join turns r on r.tenant_id=s.tenant_id and r.session_id=s.flow_id
    where r.id=new.id and r.ready_at is not null and r.state='queued';
  if target is null then return null; end if;
  if new.started_at is null then
    src:=new.session_id;
    if new.mailbox_position=1 then
      select source_flow into src from flow_segments where tenant_id=new.tenant_id and destination_flow=new.session_id
        order by segment_no desc limit 1;
      select output_seal_id::text into version from turns where tenant_id=new.tenant_id and session_id=src
        and state in ('completed','cancelled') and output_sealed_at is not null order by mailbox_position desc limit 1;
    else
      select output_seal_id::text into version from turns where tenant_id=new.tenant_id and session_id=src
        and mailbox_position=new.mailbox_position-1 and state in ('completed','cancelled') and output_sealed_at is not null;
    end if;
  end if;
  payload:=case when version is null then target::text else json_build_array(new.tenant_id,target,new.id,version,new.session_id,src)::text end;
  perform pg_notify('pma_segment_ready_'||md5(tg_table_schema),payload);
  return null;
end $$;

-- A busy Session also owns unassigned pending mail. Wake for its head once
-- the control observer settles the Turn, including when no mail row changed.
create or replace function notify_session_mail_head(tenant uuid,target uuid) returns void
language plpgsql set search_path from current as $$
declare flow uuid; first_input uuid; src uuid; version text;
begin
  select s.flow_id,m.id into flow,first_input from sessions s cross join lateral
    (select id from user_or_agent_messages where tenant_id=tenant and session_id=target
      and turn_id is null and state='pending' order by position limit 1) m
    where s.tenant_id=tenant and s.id=target;
  if not found then return; end if;
  if exists(select from turns where tenant_id=tenant and session_id=flow and
      (state not in ('completed','cancelled','failed','timed_out') or (output_seal_id is not null and output_sealed_at is null))) then return; end if;
  select t.session_id,case when t.state in ('completed','cancelled') and t.output_sealed_at is not null
    then t.output_seal_id::text end into src,version from turns t where t.tenant_id=tenant and t.session_id=flow order by t.mailbox_position desc limit 1;
  if not found then
    select f.source_flow,t.output_seal_id::text into src,version
      from (select source_flow from flow_segments where tenant_id=tenant and destination_flow=flow order by segment_no desc limit 1) f
      cross join lateral (select output_seal_id from turns where tenant_id=tenant and session_id=f.source_flow
        and state in ('completed','cancelled') and output_sealed_at is not null order by mailbox_position desc limit 1) t;
  end if;
  perform pg_notify('pma_segment_ready_'||md5(current_schema()),
    case when version is null then target::text else json_build_array(tenant,target,first_input,version,flow,src)::text end);
end $$;

create or replace function signal_mail_head() returns trigger language plpgsql set search_path from current as $$
begin
  if not exists(select from user_or_agent_messages where tenant_id=new.tenant_id and session_id=new.session_id
      and turn_id is null and state='pending' and position<new.position) then
    perform notify_session_mail_head(new.tenant_id,new.session_id);
  end if;
  return null;
end $$;
