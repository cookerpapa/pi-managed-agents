-- The Session lock serializes admission, settings changes, settlement and resume.
lock table user_or_agent_messages in share row exclusive mode;
do $$ begin
  if exists(select from turns where state='queued' and started_at is null and workspace_grant is not null
       and not workspace_grant ? 'environmentVersionId') then
    raise exception 'Drain existing Turns with an unfrozen environment version before upgrading';
  end if;
  if exists(select from turns where state not in ('completed','failed','timed_out','cancelled')
      or (output_seal_id is not null and output_sealed_at is null) group by tenant_id,flow_id having count(*)>1) then
    raise exception 'Drain multiple unfinished Turns in the same Session before upgrading';
  end if;
end $$;
drop trigger wake_new_mail on user_or_agent_messages;
drop trigger wake_released_mail on user_or_agent_messages;
drop function signal_mail_head() restrict;
drop trigger turn_signal_insert on turns;
drop trigger turn_signal_update on turns;
drop trigger turn_promote_successor on turns;
drop trigger turn_ready_before on turns;
drop function promote_ready_turn(), set_turn_ready(), turn_can_head(uuid,uuid,bigint) restrict;
drop index pending_mail_heads;
alter table turns drop column ready_at restrict, drop column idempotency_key restrict;
drop index if exists runs_one_active;
drop index turns_unsettled_by_session;
create unique index turns_unsettled_by_session on turns(tenant_id,flow_id)
 where state not in ('completed','failed','timed_out','cancelled') or (output_seal_id is not null and output_sealed_at is null);
create index turns_awaiting_claim on turns(created_at,id)
 where state='queued' and lease_id is null and output_seal_id is null;

drop trigger if exists freeze_claim_environment_version on turns;
drop function if exists freeze_claim_environment_version() restrict;
create or replace function freeze_turn_settings() returns trigger language plpgsql set search_path from current as $$
declare env uuid;
begin
  if tg_op='INSERT' then
    select desired_model,desired_workspace into strict new.model_snapshot,new.workspace_grant
      from sessions where tenant_id=new.tenant_id and flow_id=new.flow_id for no key update;
    if new.model_snapshot is null then raise exception 'Session has no model selection'; end if;
    if new.workspace_grant is not null then
      select e.id into env from public.workspaces w join public.environment_versions e
        on e.tenant_id=w.tenant_id and e.project_id=w.project_id
        where w.tenant_id=new.tenant_id and w.id=(new.workspace_grant->>'workspaceId')::uuid and w.deleted_at is null
        and case new.workspace_grant->>'executionMode'
          when 'elastic' then e.active
          when 'development_environment' then exists(select from public.development_environments d
            where d.tenant_id=w.tenant_id and d.workspace_id=w.id and d.id=(new.workspace_grant->>'developmentEnvironmentId')::uuid
            and d.environment_version_id=e.id) else false end;
      new.workspace_grant:=new.workspace_grant||jsonb_build_object('environmentVersionId',env);
    end if;
  elsif (old.model_snapshot,old.workspace_grant) is distinct from (new.model_snapshot,new.workspace_grant) then
    raise exception 'Admitted Turn settings are immutable';
  end if;
  return new;
end $$;

create function open_next_session_turn(tenant uuid,target uuid)
returns table(opened_turn uuid,opening_input uuid) language plpgsql set search_path from current as $$
declare physical uuid; paused boolean; sender_kind text; head record;
begin
  select flow_id,agent_mail_paused into physical,paused from sessions where tenant_id=tenant and id=target for no key update;
  if not found or exists(select from turns where tenant_id=tenant and flow_id=physical and
    (state not in ('completed','failed','timed_out','cancelled') or (output_seal_id is not null and output_sealed_at is null)))
    or exists(select from session_leases where tenant_id=tenant and pi_session_id=target::text and released_at is null)
    then return; end if;
  select id,mode,scheduled_origin into head from deliverable_session_mail
    where tenant_id=tenant and session_id=target and turn_id is null order by position limit 1;
  if not found then return; end if;
  insert into turns(id,tenant_id,flow_id,mailbox_position,scheduled_origin,state,operation_kind)
    select gen_random_uuid(),tenant,physical,coalesce(max(t.mailbox_position),0)+1,head.scheduled_origin,'queued',
      case when head.mode='compact' then 'compact' else 'chat' end
    from turns t where t.tenant_id=tenant and t.flow_id=physical returning id into opened_turn;
  update user_or_agent_messages set turn_id=opened_turn,starts_turn=true
    where tenant_id=tenant and session_id=target and id=head.id and turn_id is null and state='pending'
    returning id,source into strict opening_input,sender_kind;
  if paused and sender_kind='user' then
    update sessions set agent_mail_paused=false where tenant_id=tenant and id=target and agent_mail_paused;
  end if;
  return next;
end $$;

create function open_session_on_resume() returns trigger language plpgsql set search_path from current as $$
begin
  perform open_next_session_turn(new.tenant_id,new.id);
  return null;
end $$;
create trigger open_session_on_resume after update of agent_mail_paused on sessions for each row
  when(old.agent_mail_paused and not new.agent_mail_paused) execute function open_session_on_resume();

-- A withdrawn maintenance request and a confirmed empty Stop have no Pi baseline.
-- A missing seal or a frozen draft must never be mistaken for an empty execution.
create function previous_execution(t uuid,physical uuid,pos bigint) returns setof turns
language sql stable rows 1 set search_path from current as $$
  select r.* from turns r where r.tenant_id=t and r.flow_id=physical and r.mailbox_position<pos
    and (r.state<>'cancelled' or ((r.started_at is not null or r.output_seal_id is not null) and not exists(
      select from messages seal where seal.tenant_id=r.tenant_id and seal.flow_id=r.flow_id
        and seal.sealed_writer_id is not null and seal.source_offset=r.output_seal_offset
        and seal.content::jsonb->>'sealId'=r.output_seal_id::text and seal.content::jsonb->>'nativeSequence'='0'
        and not exists(select from messages draft where draft.tenant_id=r.tenant_id and draft.flow_id=r.flow_id
          and draft.role='pma.interrupted-text' and draft.source_topic=seal.source_topic
          and draft.source_partition=seal.source_partition and draft.source_offset=seal.source_offset))))
    order by r.mailbox_position desc limit 1
$$;

create or replace function signal_ready_turn() returns trigger language plpgsql set search_path from current as $$
declare target uuid; src uuid; version text; previous record;
begin
  select s.id into target from sessions s join turns r on r.tenant_id=s.tenant_id and r.flow_id=s.flow_id
    where r.id=new.id and r.state='queued' and r.lease_id is null and r.output_seal_id is null;
  if not found then return null; end if;
  if new.started_at is null then
    src:=new.flow_id;
    select state,output_sealed_at,output_seal_id into previous from previous_execution(new.tenant_id,src,new.mailbox_position);
    if not found then
      select source_flow into src from flow_segments where tenant_id=new.tenant_id and destination_flow=new.flow_id
        order by segment_no desc limit 1;
      select output_seal_id::text into version from turns where tenant_id=new.tenant_id and flow_id=src
        and state in ('completed','cancelled') and output_sealed_at is not null order by mailbox_position desc limit 1;
    elsif previous.state in ('completed','cancelled') and previous.output_sealed_at is not null then
      version:=previous.output_seal_id::text;
    end if;
  end if;
  perform pg_notify('pma_segment_ready_'||md5(tg_table_schema),
    case when version is null then target::text else json_build_array(new.tenant_id,target,new.id,version,new.flow_id,src)::text end);
  return null;
end $$;
create constraint trigger turn_signal_insert after insert on turns deferrable initially deferred for each row
  when(new.state='queued') execute function signal_ready_turn();
create constraint trigger turn_signal_update after update on turns deferrable initially deferred for each row
  when(new.state='queued' and old.state<>new.state) execute function signal_ready_turn();

create or replace function finish_session_mail() returns trigger language plpgsql set search_path from current as $$
declare sid uuid; cutoff bigint;
begin
  select id into sid from sessions where tenant_id=new.tenant_id and flow_id=new.flow_id for no key update;
  -- Unclaimed maintenance withdrawal promotes explicitly. Subtree retirement
  -- cancels its queued Turns under the same locks and is about to delete the windows.
  if sid is null or (new.state='cancelled' and new.started_at is null) then return null; end if;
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
  perform open_next_session_turn(new.tenant_id,sid);
  return null;
end $$;

drop function notify_session_mail_head(uuid,uuid) restrict;
-- Establish the head for already delivered v43 mail before any Worker starts.
select opened.* from (select distinct tenant_id,session_id from deliverable_session_mail where turn_id is null) m
 cross join lateral open_next_session_turn(m.tenant_id,m.session_id) opened;
