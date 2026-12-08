-- Retain the accepted presentation at INSERT time, before the observer can
-- release the mailbox reservation. A retry keeps the original content.
create function projected_input_display(t uuid,f uuid,kind text,input_id text,command_id uuid,native_body text)
returns jsonb language sql stable set search_path from current as $$
  select coalesce(mail.opening_display,'{}'::jsonb)||jsonb_strip_nulls(jsonb_build_object(
    'source',mail.source,'observerSessionId',case when mail.source='agent' then mail.session_id end,
    'scheduledOrigin',mail.scheduled_origin,
    'text',case when kind='user' and (mail.uploads<>'[]'::jsonb or
      (native_metadata_json(native_body)::jsonb#>'{model,0,content}') is distinct from to_jsonb(mail.body)) then mail.body end,
    'uploads',nullif(mail.uploads,'[]'::jsonb)))
  from user_or_agent_messages mail join sessions s on s.tenant_id=mail.tenant_id and s.id=mail.session_id
  where s.tenant_id=t and s.flow_id=f
    and mail.id=case when kind='pma.compact-request' then command_id
      when kind='user' and input_id ~* '^[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}$' then input_id::uuid end
    and ((kind='pma.compact-request' and mail.starts_turn) or (kind='user' and mail.state in ('sending','placed')))
$$;

-- Each batch carries tenant, Flow, native commit, source offset, entries and fencing generation.
CREATE OR REPLACE FUNCTION append_flow_batches(src text, part integer, batches jsonb[])
 RETURNS void
 LANGUAGE plpgsql
 SET search_path FROM CURRENT
AS $function$
declare written integer;
begin
  insert into messages(tenant_id,flow_id,entry_id,role,content,
    commit_seq,ordinal,assistant_entry_id,tool_task_id,
    source_topic,source_partition,source_offset,display_through,source_session_id,source_generation,compact_request_id,compact_task_id)
  select (b.item->>0)::uuid,(b.item->>1)::uuid,v.id,v.role,case when num_nonnulls(v.input,v.compact_request_id,v.refs)=0 then v.content
      else message_history_content(v.content,v.input,
      case when v.input is not null or v.compact_request_id is not null
        then projected_input_display((b.item->>0)::uuid,(b.item->>1)::uuid,v.role,v.input,v.compact_request_id,v.content) end,v.refs) end,
    (b.item->>2)::bigint,v.ordinal,v.assistant,v.task,
    src,part,(b.item->>3)::bigint,v.display_through,v.source_session_id,(b.item->>5)::bigint,v.compact_request_id,v.compact_task_id
  from unnest(batches) with ordinality b(item,position)
  cross join lateral rows from (jsonb_to_recordset(b.item->4) as (
    id bigint,conversation bigint,role text,content text,input text,ordinal int,
    assistant bigint,task bigint,refs jsonb,display_through bigint,
    source_session_id uuid,
    compact_request_id uuid,compact_task_id bigint
  )) with ordinality v
  where v.conversation=1
  order by b.position,v.ordinality
  on conflict(tenant_id,flow_id,commit_seq,ordinal) do update set ordinal=excluded.ordinal
    where (messages.entry_id,messages.role,
      messages.assistant_entry_id,messages.tool_task_id,
      messages.display_through,messages.source_topic,messages.source_partition,
      messages.compact_request_id,messages.compact_task_id)
    is not distinct from (excluded.entry_id,excluded.role,
      excluded.assistant_entry_id,excluded.tool_task_id,
      excluded.display_through,excluded.source_topic,excluded.source_partition,
      excluded.compact_request_id,excluded.compact_task_id)
    and coalesce(message_history_metadata(messages.content)-'inputDisplay','{}'::jsonb)
      is not distinct from coalesce(message_history_metadata(excluded.content)-'inputDisplay','{}'::jsonb)
    and (message_history_body(messages.content)=message_history_body(excluded.content) or case when messages.role='pi.agent' then messages.content::jsonb=excluded.content::jsonb
       when messages.role in ('pma.tool-intent','pma.delegation')
       and excluded.role=messages.role then not(messages.content::jsonb ? 'delivery')
       and messages.content::jsonb=excluded.content::jsonb-'delivery' else false end)
    and messages.source_offset<=excluded.source_offset;
  get diagnostics written=row_count;
  if written<>(select sum(jsonb_array_length(item->4)) from unnest(batches) b(item)) then
    raise exception 'Conflicting native Flow record' using errcode='PZ002';
  end if;
end $function$;

