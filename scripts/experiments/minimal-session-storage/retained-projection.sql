create index if not exists retained_message_source on messages
  (source_topic,source_partition,source_offset desc) where source_offset is not null;

create index if not exists tool_result_for_task on messages(run_id,tool_task_id)
  where role='toolResult' and tool_task_id is not null;

create or replace function retained_projection_next(t text,p integer) returns bigint
language sql stable set search_path from current as $$
  select coalesce(max(source_offset),-1::bigint)+1 from messages where source_topic=t and source_partition=p
$$;

create or replace function prefix_inbox(uuid,uuid,bigint,bigint,bigint,int,text,uuid,uuid) returns table(accepted boolean,writes int)
language plpgsql set search_path from current as $$
declare created bigint;
begin
  perform 1 from turns where tenant_id=$1 and session_id=$2 and id=$8 and lease_id=$9 and state in ('running','cancel_requested') for share;
  if not found then return query select false,0; return; end if;
  if $3<>1 or $7::jsonb is distinct from '[]'::jsonb then
    raise exception 'Serial Session input requires an empty native Inbox';
  end if;
  update flows set native_inbox_id=$4,native_inbox_created=coalesce(native_inbox_created,$5),native_inbox_seq=$5,native_inbox_ordinal=$6
    where tenant_id=$1 and flow_id=$2 and (native_inbox_id is null or
      (native_inbox_id=$4 and (native_inbox_seq,native_inbox_ordinal)<($5,$6))) returning native_inbox_created into created;
  if not found then
    return query select true,count(*)::int from flows f where f.tenant_id=$1 and f.flow_id=$2
      and f.native_inbox_id=$4 and (f.native_inbox_seq,f.native_inbox_ordinal)>=($5,$6);
    return;
  end if;
  return query select true,1;
end $$;
