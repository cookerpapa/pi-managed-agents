-- Resolve the logical window through the segmented schema even when the API
-- uses a public Session metadata view first in its search path.
create or replace view chat_history_windows as select tenant_id,id,flow_id from sessions;

create or replace function chat_history_ranges(t uuid, win uuid)
returns table(segment_no integer,physical uuid,source_lane bigint,entry_lo bigint,entry_hi bigint,
  cut_seq bigint,prior_positions bigint,through_position bigint,tail_coverage bigint)
language sql stable set search_path from current as $$
  with own as (select flow_id from sessions where tenant_id=t and id=win),
  path as (
    select g.segment_no,g.source_flow,g.conversation_id,g.first_entry,g.last_entry,g.through_seq,g.through_position,g.tail_coverage
    from flow_segments g join own on own.flow_id=g.destination_flow where g.tenant_id=t
    union all select 2147483647,flow_id,1,1,9007199254740991,9007199254740991,null,null from own
  ) select p.segment_no,p.source_flow,p.conversation_id,p.first_entry,p.last_entry,p.through_seq,
    coalesce(sum(p.through_position) over(order by p.segment_no rows between unbounded preceding and 1 preceding),0)::bigint,
    p.through_position,p.tail_coverage from path p
$$;

-- A frozen draft has a Kafka identity, but intentionally has no Pi entry
-- or commit ordinal. Its cursor sorts after every write at the sealed cutoff.
create or replace view chat_frozen_history(tenant_id,pi_session_id,run_id,conversation_id,entry_id,commit_seq,ordinal,role,content,
 input_display,tool_task_id,assistant_entry_id,source_input_id,created_at,display_through) as
 select i.tenant_id,i.pi_session_id,i.run_id,1::bigint,null::bigint,(b.content::jsonb->>'nativeSequence')::bigint,2147483647,
   i.role,i.content,null::jsonb,null::bigint,null::bigint,null::text,i.created_at,i.display_through
 from messages i cross join lateral (
   select b.content from messages b where b.run_id=i.run_id and b.tenant_id=i.tenant_id and b.pi_session_id=i.pi_session_id
     and b.sealed_writer_id is not null and (b.source_topic,b.source_partition,b.source_offset)=(i.source_topic,i.source_partition,i.source_offset)
   limit 1
 ) b where i.role='pma.interrupted-text';

create or replace view chat_history_records as
 select m.tenant_id,m.pi_session_id,m.run_id,m.conversation_id,m.entry_id,m.commit_seq,m.ordinal,m.role,m.content,
   m.input_display,m.tool_task_id,m.assistant_entry_id,m.source_input_id,m.created_at,m.display_through
 from messages m where m.commit_seq is not null and m.role<>'pi.native'
 union all select * from chat_frozen_history;

-- Once a replacement has committed Pi's aborted entry, that entry presents
-- the same block. Respect the viewer's original range and publication ceiling.
create or replace function chat_frozen_text(t uuid,physical uuid,run_key uuid,cut bigint,lo bigint,hi bigint,ceiling bigint,payload text)
returns text language sql stable set search_path from current as $$
  select jsonb_build_object('blocks',coalesce(jsonb_agg(b.block order by b.n),'[]'::jsonb))::text
    from jsonb_array_elements(payload::jsonb->'blocks') with ordinality as b(block,n)
    where not exists(select from messages a where a.tenant_id=t and a.pi_session_id=physical and a.run_id=run_key
      and a.role='assistant' and a.conversation_id=1 and a.entry_id between lo and hi and a.commit_seq>cut and a.commit_seq<=ceiling
      and (b.block->>'messageId') ~ '^live:1:[0-9]+:[0-9]+:[0-9]+$'
      and a.content::jsonb->>'byTaskId'=split_part(b.block->>'messageId',':',3) and a.content::jsonb#>>'{model,0,stopReason}'='aborted'
      and starts_with(a.content::jsonb#>>array['model','0','content',split_part(b.block->>'messageId',':',5),'text'],b.block->>'text'))
$$;
