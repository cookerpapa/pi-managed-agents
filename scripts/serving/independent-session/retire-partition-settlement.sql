alter table installation alter column observer_cutover set not null;

-- The installer verified settlement through the recorded cutover. A retained
-- Agent input may outlive its original Session and mailbox through a Fork.
create or replace function observed_agent_input(tenant uuid,physical uuid,src text,part integer,pos bigint,display jsonb,mail text)
returns boolean language sql stable set search_path from current as $$
 select case when display->>'source'='agent' then exists(
   select from installation i where i.topic=src and (
     pos < (i.observer_cutover->'offsets'->>part::text)::bigint
     or exists(select from session_observation_positions p
        where p.source_id=i.observer_cutover->>'sourceId' and p.partition=part and p.tenant_id=tenant
          and p.session_id=(display->>'observerSessionId')::uuid and p.source_offset>=pos)
   )) and not exists(select from sessions s join user_or_agent_messages m on m.tenant_id=s.tenant_id
     and m.session_id=s.id and m.id=mail::uuid where s.tenant_id=tenant and s.flow_id=physical and m.state<>'placed')
 else true end
$$;

drop function settle_session_seals(text,integer,bigint,bigint,text,integer);
drop function settle_input_range(text,integer,bigint,bigint);
drop table control_seal_positions;

do $$ declare definition text; updated text;
begin
  select pg_get_functiondef('settle_session_inputs(text,integer,bigint,bigint,uuid,uuid,integer)'::regprocedure) into definition;
  updated:=replace(definition,'(exact_t is null or (m.tenant_id,m.flow_id,m.ordinal)=(exact_t,exact_f,exact_ordinal))',
    '(m.tenant_id,m.flow_id,m.ordinal)=(exact_t,exact_f,exact_ordinal)');
  if updated=definition then raise exception 'Unexpected Session input settlement definition'; end if;
  execute updated;
end $$;
