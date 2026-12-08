-- Only the numeric identities are read here. PostgreSQL's JSON extraction also
-- decodes unrelated strings. Replace escapes it cannot decode in the temporary
-- input, preserving both their backslash parity and the original stored record.
create function native_commit_max_id(payload text)
returns bigint language sql immutable strict parallel safe set search_path from current as $fn$
  select max(coalesce(o.write#>>'{value,id}',o.write#>>'{record,id}',o.write->>'id')::bigint)
  from json_to_recordset(
    regexp_replace(payload, $$\\u(0000|[dD][89a-fA-F][0-9a-fA-F]{2})$$, $$\\u0020$$, 'g')::json->'writes'
  ) o(write json)
$fn$;

lock table messages in access exclusive mode;

do $$
begin
  if exists(select from messages where role='pi.native'
    and native_commit_max_id(content) is distinct from native_max_id) then
    raise exception 'Retained native writes do not match the stored object numbers';
  end if;
end $$;

create or replace function segment_next_native_id(t uuid,physical uuid,through bigint)
returns bigint language sql stable strict set search_path from current as $$
  select greatest(f.native_id_floor,
    case when f.native_inbox_created<=through then f.native_inbox_id+1 end,
    (select m.entry_id+1 from messages m where m.tenant_id=t and m.flow_id=physical
      and m.entry_id is not null and m.commit_seq<=through order by m.entry_id desc limit 1),
    (select max(native_commit_max_id(m.content))+1 from messages m where m.tenant_id=t
      and m.flow_id=physical and m.role='pi.native' and m.commit_seq<=through))
  from flows f where f.tenant_id=t and f.flow_id=physical
$$;

drop view message_entries restrict;
drop index native_object_number;
do $$
declare shape text;
begin
  select pg_get_expr(conbin,conrelid) into strict shape from pg_constraint
    where conrelid='messages'::regclass and conname='message_record_shape';
  shape:=replace(shape,' AND (native_max_id > 0)','');
  if strpos(shape,'native_max_id')<>0 then raise exception 'Unexpected native history row constraint'; end if;
  alter table messages drop constraint message_record_shape, drop column native_max_id restrict;
  execute format('alter table messages add constraint message_record_shape check (%s)',shape);
end $$;
create view message_entries as select * from messages where entry_id is not null;
grant select on message_entries to pma_history_projector;
