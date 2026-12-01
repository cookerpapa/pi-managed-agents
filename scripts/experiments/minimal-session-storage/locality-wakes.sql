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

create or replace function signal_mail_head() returns trigger language plpgsql set search_path from current as $$
declare flow uuid; src uuid; version text; payload text;
begin
  if exists(select from user_or_agent_messages where tenant_id=new.tenant_id and session_id=new.session_id
    and turn_id is null and state='pending' and position<new.position) then return null; end if;
  select flow_id into flow from sessions where tenant_id=new.tenant_id and id=new.session_id;
  if flow is null then return null; end if;
  select t.session_id,case when t.state in ('completed','cancelled') and t.output_sealed_at is not null then t.output_seal_id::text end into src,version from turns t
    where t.tenant_id=new.tenant_id and t.session_id=flow order by t.mailbox_position desc limit 1;
  if not found then
    select f.source_flow,t.output_seal_id::text into src,version
      from (select source_flow from flow_segments where tenant_id=new.tenant_id and destination_flow=flow
        order by segment_no desc limit 1) f cross join lateral (select output_seal_id from turns
        where tenant_id=new.tenant_id and session_id=f.source_flow and state in ('completed','cancelled') and output_sealed_at is not null
        order by mailbox_position desc limit 1) t;
  end if;
  payload:=case when version is null then new.session_id::text
    else json_build_array(new.tenant_id,new.session_id,new.id,version,flow,src)::text end;
  perform pg_notify('pma_segment_ready_'||md5(tg_table_schema),payload);
  return null;
end $$;
