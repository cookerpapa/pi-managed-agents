-- Each batch carries tenant, Flow, native commit, source offset, entries and fencing generation.
CREATE OR REPLACE FUNCTION append_flow_batches(src text, part integer, batches jsonb[])
 RETURNS void
 LANGUAGE plpgsql
 SET search_path FROM CURRENT
AS $function$
declare written integer;
begin
  with entries as materialized (
    select (b.item->>0)::uuid tenant,(b.item->>1)::uuid flow,(b.item->>2)::bigint seq,
      (b.item->>3)::bigint pos,(b.item->>5)::bigint generation,b.position,v.*,
      case when v.input is not null or v.compact_request_id is not null
        then projected_input_display((b.item->>0)::uuid,(b.item->>1)::uuid,v.role,v.input,v.compact_request_id,v.content)
      end as display
    from unnest(batches) with ordinality b(item,position)
    cross join lateral rows from (jsonb_to_recordset(b.item->4) as (
      id bigint,conversation bigint,role text,content text,input text,ordinal int,
      assistant bigint,task bigint,refs jsonb,display_through bigint,
      source_session_id uuid,compact_request_id uuid,compact_task_id bigint
    )) with ordinality v
    where v.conversation=1
  ), projected as (
    insert into messages(tenant_id,flow_id,entry_id,role,content,commit_seq,ordinal,assistant_entry_id,tool_task_id,
      source_topic,source_partition,source_offset,display_through,source_session_id,source_generation,compact_request_id,compact_task_id)
    select tenant,flow,id,role,case when input is null and display is null then content
        else message_history_content(content,input,display) end,seq,ordinal,assistant,task,
      src,part,pos,display_through,source_session_id,generation,compact_request_id,compact_task_id
    from entries order by position,ordinality
  on conflict(tenant_id,flow_id,commit_seq,ordinal) do update set ordinal=excluded.ordinal
    where (messages.entry_id,messages.role,
      messages.assistant_entry_id,messages.tool_task_id,
      messages.display_through,messages.source_topic,messages.source_partition,
      messages.compact_request_id,messages.compact_task_id)
    is not distinct from (excluded.entry_id,excluded.role,
      excluded.assistant_entry_id,excluded.tool_task_id,
      excluded.display_through,excluded.source_topic,excluded.source_partition,
      excluded.compact_request_id,excluded.compact_task_id)
    and (message_history_metadata(messages.content)->>'inputId')
      is not distinct from (message_history_metadata(excluded.content)->>'inputId')
    and (message_history_body(messages.content)=message_history_body(excluded.content) or case when messages.role='pi.agent' then messages.content::jsonb=excluded.content::jsonb
       when messages.role in ('pma.tool-intent','pma.delegation')
       and excluded.role=messages.role then not(messages.content::jsonb ? 'delivery')
       and messages.content::jsonb=excluded.content::jsonb-'delivery' else false end)
    and messages.source_offset<=excluded.source_offset
    returning tenant_id,flow_id,commit_seq,ordinal
  ), retained as (
    insert into flow_attachment_positions(tenant_id,flow_id,commit_seq,ordinal,attachment_id)
    select p.tenant_id,p.flow_id,p.commit_seq,p.ordinal,a.id
    from projected p join entries e on (e.tenant,e.flow,e.seq,e.ordinal)=(p.tenant_id,p.flow_id,p.commit_seq,p.ordinal)
    cross join lateral history_attachment_ids(e.refs,e.display) a(id)
    where e.id is not null and (e.refs is not null or e.display ? 'uploads')
    on conflict do nothing
  )
  select count(*) into written from projected;
  if written<>(select sum(jsonb_array_length(item->4)) from unnest(batches) b(item)) then
    raise exception 'Conflicting native Flow record' using errcode='PZ002';
  end if;
end $function$;
