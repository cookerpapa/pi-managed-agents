-- Keep the same coordinates and Fork references, including for a retired document.
lock table messages in access exclusive mode;
-- Keep the document text verbatim. It can contain Unicode escapes that jsonb
-- cannot represent as decoded characters, including an escaped NUL.
update messages
  set content=jsonb_build_object('documentId',document_id,'document',nullif(content,'null'))::text
  where role='pi.agent';

drop function fork_agent_at(uuid,uuid,bigint,bigint),agent_config_at(uuid,uuid,bigint,bigint) restrict;
drop view message_entries restrict;
drop index messages_agent_at;

do $$
declare shape text;
begin
  select pg_get_expr(conbin,conrelid) into strict shape from pg_constraint
    where conrelid='messages'::regclass and conname='message_record_shape';
  shape:=replace(replace(replace(shape,
    ' AND (document_id IS NOT NULL)',''),
    ' AND (document_id IS NULL)',''),
    ', document_id','');
  if strpos(shape,'document_id')<>0 then raise exception 'Unexpected Agent document row constraint'; end if;
  alter table messages drop constraint message_record_shape, drop column document_id restrict;
  execute format($check$alter table messages add constraint message_record_shape check (
    (%s) and case when role='pi.agent' then (
      entry_id is null and jsonb_typeof(content::jsonb->'documentId')='number'
      and (content::jsonb->>'documentId')::bigint>0
      and jsonb_typeof(content::jsonb->'document') in ('string','null')
    ) is true else true end
  )$check$,shape);
end $$;

create index messages_agent_at on messages(tenant_id,flow_id,commit_seq desc,ordinal desc)
  where role='pi.agent';

create view message_entries as select * from messages where entry_id is not null;
grant select on message_entries to pma_history_projector;

create function agent_config_at(t uuid,s uuid,lane bigint,through_seq bigint)
returns table(flow_id uuid,commit_seq bigint,ordinal int,document_id bigint,content text)
language sql stable set search_path from current as $$
  select m.flow_id,m.commit_seq,m.ordinal,(m.content::jsonb->>'documentId')::bigint,
    coalesce(m.content::jsonb->>'document','null')
  from messages m
  where m.tenant_id=t and m.flow_id=s and lane=1 and m.role='pi.agent' and m.commit_seq<=through_seq
  order by m.commit_seq desc,m.ordinal desc limit 1
$$;

create function fork_agent_at(t uuid,s uuid,lane bigint,through_seq bigint)
returns table(flow_id uuid,commit_seq bigint,ordinal int,document_id bigint,content text)
language sql stable set search_path from current as $$
  with local as materialized (select * from agent_config_at(t,s,lane,through_seq))
  select * from local
  union all
  select m.flow_id,m.commit_seq,m.ordinal,(m.content::jsonb->>'documentId')::bigint,
    coalesce(m.content::jsonb->>'document','null')
  from flows b join messages m on m.tenant_id=b.tenant_id
    and (m.flow_id,m.commit_seq,m.ordinal)=(b.agent_base_stream,b.agent_base_seq,b.agent_base_ordinal)
  where b.tenant_id=t and b.flow_id=s and lane=1 and m.role='pi.agent' and not exists(select from local)
$$;
