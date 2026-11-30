-- Source positions describe actual committed facts. A Flow has one writing
-- Session, including after a prune; inherited entries stay in their source Flow.
alter table session_history_edits
  add column if not exists removed_topic text,
  add column if not exists removed_partition integer,
  add column if not exists removed_through bigint;
create index if not exists retired_message_source on session_history_edits
  (removed_topic,removed_partition,removed_through desc) where removed_through is not null;
create index if not exists retained_message_source on messages
  (source_topic,source_partition,source_offset desc) where source_offset is not null;

create index if not exists tool_result_for_task on messages(run_id,tool_task_id)
  where role='toolResult' and tool_task_id is not null;

create or replace function remember_removed_source() returns trigger
language plpgsql set search_path from current as $$
declare removed record;
begin
  for removed in select tenant_id,pi_session_id,source_topic,source_partition,max(source_offset) as last_offset
    from removed_messages where source_offset is not null
      and (tg_nargs=0 or source_topic=tg_argv[0])
    group by tenant_id,pi_session_id,source_topic,source_partition
  loop
    update session_history_edits set removed_topic=removed.source_topic,
      removed_partition=removed.source_partition,
      removed_through=greatest(removed_through,removed.last_offset)
      where tenant_id=removed.tenant_id and old_flow_id=removed.pi_session_id
        and (removed_topic is null or (removed_topic,removed_partition)=(removed.source_topic,removed.source_partition));
    -- A deletion with no prior retirement is not proof that a Flow was reclaimed.
    if not found and exists(select from session_history_edits where tenant_id=removed.tenant_id and old_flow_id=removed.pi_session_id)
      then raise exception 'Retired Flow changed Kafka partition'; end if;
  end loop;
  return null;
end $$;
create or replace trigger retain_collected_projection_evidence after delete on messages
 referencing old table as removed_messages for each statement execute function remember_removed_source(/* installation topic */);

create or replace function retained_projection_next(t text,p integer) returns bigint
language sql stable set search_path from current as $$
  select greatest(
    (select max(source_offset) from messages where source_topic=t and source_partition=p),
    (select max(removed_through) from session_history_edits where removed_topic=t and removed_partition=p),
    -1::bigint)+1
$$;

create or replace function prefix_inbox(uuid,uuid,bigint,bigint,bigint,int,text,uuid,uuid) returns table(accepted boolean,writes int)
language plpgsql set search_path from current as $$
declare items_json jsonb := $7::jsonb; created bigint;
begin
  perform 1 from turns where tenant_id=$1 and session_id=$2 and id=$8 and lease_id=$9 and state in ('running','cancel_requested') for share;
  if not found then return query select false,0; return; end if;
  if $3<>1 or jsonb_typeof(items_json)<>'array' or exists(select from jsonb_array_elements(items_json) i where i->>'mode' is distinct from 'write') then
    raise exception 'Only native maintenance may enter the independent Inbox';
  end if;
  update flows set native_inbox_id=$4,native_inbox_created=coalesce(native_inbox_created,$5),native_inbox_seq=$5,native_inbox_ordinal=$6
    where tenant_id=$1 and flow_id=$2 and (native_inbox_id is null or
      (native_inbox_id=$4 and (native_inbox_seq,native_inbox_ordinal)<($5,$6))) returning native_inbox_created into created;
  if not found then
    return query select true,count(*)::int from flows f where f.tenant_id=$1 and f.flow_id=$2
      and f.native_inbox_id=$4 and (f.native_inbox_seq,f.native_inbox_ordinal)>=($5,$6);
    return;
  end if;
  if items_json='[]'::jsonb then
    delete from native_inbox_payloads where tenant_id=$1 and pi_session_id=$2 and conversation_id=$3;
  else
    insert into native_inbox_payloads values($1,$2,$3,$4,$5,$6,items_json,created)
    on conflict(tenant_id,pi_session_id,conversation_id) do update set commit_seq=$5,ordinal=$6,items=excluded.items;
  end if;
  return query select true,1;
end $$;
