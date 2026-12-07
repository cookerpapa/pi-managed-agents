alter table installation add column observer_cutover jsonb;

-- A placed Agent input can remain in a retained Fork after its original
-- Session and mailbox are removed. Keep the observer's Session identity in
-- the existing display provenance for these new messages.
do $$ declare definition text; amended text;
begin
  select pg_get_functiondef('stamp_placed_input()'::regprocedure) into definition;
  amended:=replace(definition,$old$'source',mail.source,$old$,
    $new$'source',mail.source,'observerSessionId',case when mail.source='agent' then mail.session_id end,$new$);
  if amended=definition then raise exception 'Unexpected placed input projection'; end if;
  execute amended;
end $$;

create or replace function observed_agent_input(tenant uuid,physical uuid,src text,part integer,pos bigint,display jsonb,mail text)
returns boolean language sql stable set search_path from current as $$
 select case when display->>'source'='agent' then (
   exists(select from control_seal_positions p where p.topic=src and p.partition=part and p.through_offset>=pos)
   or exists(select from installation i join session_observation_positions p
      on p.source_id=i.observer_cutover->>'sourceId' and p.partition=part
        and p.tenant_id=tenant and p.session_id=(display->>'observerSessionId')::uuid and p.source_offset>=pos
      where i.topic=src)
   ) and not exists(select from sessions s join user_or_agent_messages m on m.tenant_id=s.tenant_id
     and m.session_id=s.id and m.id=mail::uuid where s.tenant_id=tenant and s.flow_id=physical and m.state<>'placed')
 else true end
$$;
