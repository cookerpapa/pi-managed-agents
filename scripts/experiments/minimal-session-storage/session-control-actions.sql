-- The existing control outbox also holds finished admissions. The actual Stop
-- publications are owned by their original per-work request and publisher.
do $$ begin
 if not exists(select from pg_constraint where conrelid='public.outbox'::regclass and conname='outbox_session_management') then
   alter table public.outbox drop constraint outbox_session_control_only;
   alter table public.outbox add constraint outbox_session_management check(
     (topic='session.event.accepted.v1' and aggregate_type='session_terminal_event') or
     (topic='session.control.changed.v1' and aggregate_type='session_control_change'
       and payload->>'kind'='control_change' and octet_length(payload::text)<=4096) or
     (topic='session.management.v1' and aggregate_type='session_management' and published_at is not null));
 end if;
end $$;

-- Settlement observes the exact native placement before advancing the durable
-- partition cursor. Both facts survive removal of the originating mailbox.
create index projected_agent_inputs on messages(tenant_id,flow_id,source_offset)
  where role='user' and input_display->>'source'='agent';
create function observed_agent_input(tenant uuid,physical uuid,src text,part integer,pos bigint,display jsonb,mail text) returns boolean
language sql stable set search_path from current as $$
 select case when display->>'source'='agent' then exists(
   select from control_seal_positions p where p.topic=src and p.partition=part and p.through_offset>=pos)
   and not exists(select from sessions s join user_or_agent_messages m on m.tenant_id=s.tenant_id
     and m.session_id=s.id and m.id=mail::uuid where s.tenant_id=tenant and s.flow_id=physical and m.state<>'placed')
 else true end
$$;

do $$ declare proc regprocedure; def text;
begin
 select oid::regprocedure into strict proc from pg_proc where proname='settle_input_range' and pronamespace=current_schema()::regnamespace;
 def:=pg_get_functiondef(proc);
 if strpos(def,'placed.source in (''user'',''schedule'')')=0 then raise exception 'Unexpected placement observer'; end if;
 execute replace(def,'placed.source in (''user'',''schedule'')','placed.source in (''user'',''schedule'',''agent'')');
end $$;
