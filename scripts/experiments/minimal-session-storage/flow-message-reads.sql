create view chat_frozen_history as
 select i.tenant_id,i.pi_session_id,1::bigint as conversation_id,null::bigint as entry_id,
   (b.content::jsonb->>'nativeSequence')::bigint as commit_seq,2147483647 as ordinal,i.role,i.content,i.input_display,
   i.tool_task_id,i.assistant_entry_id,i.source_input_id,i.created_at,i.display_through,i.source_topic,i.source_partition,i.source_offset
 from messages i join messages b on b.tenant_id=i.tenant_id and b.pi_session_id=i.pi_session_id and b.sealed_writer_id is not null
   and (b.source_topic,b.source_partition,b.source_offset)=(i.source_topic,i.source_partition,i.source_offset)
 where i.role='pma.interrupted-text';
create view chat_history_records as
 select tenant_id,pi_session_id,conversation_id,entry_id,commit_seq,ordinal,role,content,input_display,
   tool_task_id,assistant_entry_id,source_input_id,created_at,display_through,source_topic,source_partition,source_offset
 from messages where commit_seq is not null and role<>'pi.native'
 union all select * from chat_frozen_history;

create or replace function visible_message_attachment(t uuid,win uuid,asset uuid) returns boolean language sql stable set search_path from current as $$
 with visible as materialized (select * from chat_history_ranges(t,win))
 select exists(select from visible f join messages m on m.tenant_id=t and m.pi_session_id=f.physical
  and m.conversation_id=f.source_lane and m.entry_id between f.entry_lo and f.entry_hi and m.commit_seq<=f.cut_seq
  where m.attachment_refs ? asset::text)
 or exists(select from flow_input_assets a join visible f on f.physical=a.source_flow
  join messages m on m.tenant_id=a.tenant_id and m.pi_session_id=f.physical and m.conversation_id=f.source_lane
  and m.entry_id between f.entry_lo and f.entry_hi and m.commit_seq<=f.cut_seq
  where a.tenant_id=t and a.attachment_id=asset and (m.source_input_id=a.request_key
    or (a.request_key=a.run_id::text and exists(select from jsonb_array_elements(coalesce(m.input_display->'uploads','[]')) u
      where coalesce(u#>>'{image,id}',u#>>'{original,attachment,id}')=asset::text))))
$$;

-- The native task and entry identify the matching result inside its Flow.
drop function if exists chat_frozen_text(uuid,uuid,uuid,bigint,bigint,bigint,bigint,text);
create or replace function chat_frozen_text(t uuid,physical uuid,cut bigint,lo bigint,hi bigint,ceiling bigint,payload text)
returns text language sql stable set search_path from current as $$
  select jsonb_build_object('blocks',coalesce(jsonb_agg(b.block order by b.n),'[]'::jsonb))::text
    from jsonb_array_elements(payload::jsonb->'blocks') with ordinality as b(block,n)
    where not exists(select from messages a where a.tenant_id=t and a.pi_session_id=physical
      and a.role='assistant' and a.conversation_id=1 and a.entry_id between lo and hi and a.commit_seq>cut and a.commit_seq<=ceiling
      and (b.block->>'messageId') ~ '^live:1:[0-9]+:[0-9]+:[0-9]+$'
      and a.content::jsonb->>'byTaskId'=split_part(b.block->>'messageId',':',3) and a.content::jsonb#>>'{model,0,stopReason}'='aborted'
      and starts_with(a.content::jsonb#>>array['model','0','content',split_part(b.block->>'messageId',':',5),'text'],b.block->>'text'))
$$;
