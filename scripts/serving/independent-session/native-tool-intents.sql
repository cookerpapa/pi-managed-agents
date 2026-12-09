-- Keep dispatch metadata separate from the bytes of the original Pi writes.
create function embed_native_tool_intents(body text, intents jsonb) returns text
language sql immutable parallel safe as $$
  select case when intents is null then body else '{"pmaHistory":'||(
    jsonb_build_object('toolIntents',intents)||coalesce((
      select jsonb_build_object('toolSessionId',intent#>>'{delivery,scope,sessionId}',
        'toolSourceId',intent#>>'{delivery,sourceId}')
      from jsonb_array_elements(intents) intent where intent ? 'delivery' limit 1
    ),'{}'::jsonb))::text||E'\n,'||substring(body from 2) end
$$;

-- Archived intents admitted before observation stay archived when replayed.
create function same_native_tool_intents(stored jsonb, replayed jsonb) returns boolean
language sql immutable parallel safe as $$
  select stored is not distinct from replayed or coalesce(
    jsonb_array_length(stored)=jsonb_array_length(replayed) and not exists(
      select from jsonb_array_elements(stored) with ordinality a(intent,n)
      join jsonb_array_elements(replayed) with ordinality b(intent,n) using(n)
      where a.intent<>b.intent and (a.intent ? 'delivery' or a.intent<>b.intent-'delivery')
    ),false)
$$;

lock table messages in access exclusive mode;

do $$
begin
  if exists(select from messages i where i.role='pma.tool-intent' and not exists(
    select from messages m where m.tenant_id=i.tenant_id and m.flow_id=i.flow_id and m.commit_seq=i.commit_seq
      and m.source_topic=i.source_topic and m.source_partition=i.source_partition and m.source_offset=i.source_offset
      and m.role='pi.native' and m.ordinal=-1
  )) then raise exception 'Tool admission has no native commit at its source position'; end if;
end $$;

with admissions as (
  select tenant_id,flow_id,commit_seq,
    jsonb_agg(content::jsonb||jsonb_build_object('ordinal',ordinal) order by ordinal) as intents,
    min(source_session_id::text)::uuid as stamped_session
  from messages where role='pma.tool-intent'
  group by tenant_id,flow_id,commit_seq
)
update messages m set content=embed_native_tool_intents(m.content,a.intents),
  source_session_id=coalesce(m.source_session_id,a.stamped_session)
from admissions a where (m.tenant_id,m.flow_id,m.commit_seq)=(a.tenant_id,a.flow_id,a.commit_seq)
  and m.ordinal=-1 and m.role='pi.native';

delete from messages where role='pma.tool-intent';
alter table messages add constraint no_standalone_tool_intent check (role<>'pma.tool-intent');

drop index observable_tool_delivery,session_tool_delivery,observed_workspace_intents,flow_admitted_task;
create unique index flow_delegated_task on messages(tenant_id,flow_id,tool_task_id) where role='pma.delegation';
create index observable_tool_delivery on messages(source_topic,source_partition,source_offset,ordinal)
  where role in ('pma.delegation','pma.tool-cancel','pma.tool-recovery') and content::jsonb ? 'delivery';
create index session_tool_delivery on messages(tenant_id,(content::jsonb#>>'{delivery,scope,sessionId}'),
  source_topic,source_partition,source_offset,ordinal)
  where role in ('pma.delegation','pma.tool-cancel','pma.tool-recovery') and content::jsonb ? 'delivery';

create index native_tool_intent_flow on messages(tenant_id,flow_id,source_topic,source_partition,source_offset)
  where role='pi.native' and message_history_metadata(content) ? 'toolIntents';
create index observable_native_tools on messages(source_topic,source_partition,source_offset)
  where role='pi.native' and message_history_metadata(content) ? 'toolSessionId';
create index session_native_tools on messages(tenant_id,(message_history_metadata(content)->>'toolSessionId'),
  source_topic,source_partition,source_offset)
  where role='pi.native' and message_history_metadata(content) ? 'toolSessionId';

create view native_tool_intents as
  select m.tenant_id,m.flow_id,null::bigint as entry_id,m.commit_seq,(i.intent->>'ordinal')::int as ordinal,
    'pma.tool-intent'::text as role,(i.intent-'ordinal')::text as content,
    (i.intent->>'taskId')::bigint as tool_task_id,(i.intent->>'assistantEntry')::bigint as assistant_entry_id,
    m.created_at,m.source_topic,m.source_partition,m.source_offset
  from messages m cross join lateral jsonb_array_elements(message_history_metadata(m.content)->'toolIntents') i(intent)
  where m.role='pi.native' and message_history_metadata(m.content) ? 'toolIntents';

create view flow_tool_admissions as
  select tenant_id,flow_id,commit_seq,ordinal,content,tool_task_id,source_topic,source_partition,source_offset
  from native_tool_intents
  union all
  select tenant_id,flow_id,commit_seq,ordinal,content,tool_task_id,source_topic,source_partition,source_offset
  from messages where role='pma.delegation';

create view tool_observations as
  select m.tenant_id,m.flow_id,m.commit_seq,(i.intent->>'ordinal')::int as ordinal,
    'pma.tool-intent'::text as role,i.intent as intent,m.content as native_body,
    m.source_topic,m.source_partition,m.source_offset,
    message_history_metadata(m.content)->>'toolSessionId' as session_id,
    message_history_metadata(m.content)->>'toolSourceId' as source_id
  from messages m cross join lateral jsonb_array_elements(message_history_metadata(m.content)->'toolIntents') i(intent)
  where m.role='pi.native' and message_history_metadata(m.content) ? 'toolSessionId' and i.intent ? 'delivery'
  union all
  select m.tenant_id,m.flow_id,m.commit_seq,m.ordinal,m.role,m.content::jsonb,null::text,
    m.source_topic,m.source_partition,m.source_offset,m.content::jsonb#>>'{delivery,scope,sessionId}',
    m.content::jsonb#>>'{delivery,sourceId}'
  from messages m where m.role in ('pma.delegation','pma.tool-cancel','pma.tool-recovery') and m.content::jsonb ? 'delivery';

create or replace view chat_history_records as
  select tenant_id,flow_id,entry_id,commit_seq,ordinal,role,content,tool_task_id,assistant_entry_id,created_at,
    source_topic,source_partition,source_offset from messages where commit_seq is not null and role<>'pi.native'
  union all select * from chat_frozen_history
  union all select * from native_tool_intents;

grant select on flow_tool_admissions to pma_history_projector;
