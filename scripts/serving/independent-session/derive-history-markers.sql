-- Extract metadata from a disposable parse. Keep the original Pi payload,
-- including Unicode escapes unsupported by PostgreSQL's JSON extraction.
create function native_metadata_json(payload text)
returns json language sql immutable strict parallel safe as $fn$
  select regexp_replace(payload, $$\\u(0000|[dD][89a-fA-F][0-9a-fA-F]{2})$$, $$\\u0020$$, 'g')::json
$fn$;

create or replace function native_commit_max_id(payload text)
returns bigint language sql immutable strict parallel safe set search_path from current as $$
  select max(coalesce(o.write#>>'{value,id}',o.write#>>'{record,id}',o.write->>'id')::bigint)
  from json_to_recordset(native_metadata_json(payload)->'writes') o(write json)
$$;

create function native_world_at(t uuid,physical uuid,through bigint)
returns table(id bigint,commit_seq bigint)
language sql stable strict set search_path from current as $$
  with changes as materialized (
    select m.commit_seq,o.ordinal,o.write->>'type' as operation,
      coalesce(o.write#>>'{record,id}',o.write->>'id')::bigint as id
    from messages m cross join lateral json_to_recordset(native_metadata_json(m.content)->'writes')
      o(ordinal int,write json)
    where m.tenant_id=t and m.flow_id=physical and m.role='pi.native' and m.commit_seq<=through
      and ((o.write->>'type'='document.create' and o.write#>>'{record,kind}'='pi-cloud.runtime_world_state')
        or o.write->>'type'='document.retire')
  ), created as (
    select c.id,c.commit_seq,c.ordinal from changes c where c.operation='document.create'
    order by c.commit_seq desc,c.ordinal desc limit 1
  )
  select c.id,c.commit_seq from created c where not exists(select from changes retired
    where retired.operation='document.retire' and retired.id=c.id
      and (retired.commit_seq,retired.ordinal)>(c.commit_seq,c.ordinal))
$$;

lock table messages in access exclusive mode;
do $$
begin
  if exists(
    select from messages where context_head is not null and (
      entry_id is null or (native_metadata_json(content)->>'kind' in ('pi.compaction','pi.reset')) is not true
      or (native_metadata_json(content)->>'head')::bigint is distinct from context_head)
  ) then raise exception 'Retained context markers do not match the original heads'; end if;
  if exists(
    select from messages m left join lateral native_world_at(m.tenant_id,m.flow_id,m.commit_seq) w on true
    where m.native_world_change is not null and
      (m.role<>'pi.native' or w.id is distinct from nullif(m.native_world_change,0)
        or (w.id is not null and w.commit_seq is distinct from m.commit_seq))
  ) then raise exception 'Retained native writes do not reproduce the old world document address'; end if;
end $$;

update messages set role=native_metadata_json(content)->>'kind' where context_head is not null;

drop view message_entries restrict;
drop index visible_context_markers,native_world_address;
alter table messages drop column context_head restrict, drop column native_world_change restrict;

create index visible_context_markers on messages(tenant_id,flow_id,entry_id desc) include(commit_seq)
  where entry_id is not null and role in ('pi.compaction','pi.reset');
create view message_entries as select * from messages where entry_id is not null;
grant select on message_entries to pma_history_projector;
