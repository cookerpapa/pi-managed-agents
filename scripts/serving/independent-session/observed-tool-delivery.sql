do $$
declare shape text; body text; updated text;
begin
  select pg_get_expr(conbin,conrelid) into strict shape from pg_constraint
    where conrelid='messages'::regclass and conname='message_record_shape';
  alter table messages drop constraint message_record_shape;
  execute format('alter table messages add constraint message_record_shape check ((%s) or
    (role in (''pma.tool-cancel'',''pma.tool-recovery'') and ordinal>=0
      and num_nonnulls(source_offset,commit_seq,ordinal,conversation_id)=4
      and num_nonnulls(sealed_writer_id,entry_id,document_id,assistant_entry_id,tool_task_id,source_input_id,
        navigation_caption,attachment_refs,compact_task_id,compact_range_task_id,compact_request_id,retry_task_id,retry_attempt)=0
      and content::jsonb ? ''delivery''))',shape);

  -- Preserve the original identity on historical replay. A row with no
  -- delivery descriptor never gains dispatch eligibility from being replayed.
  select pg_get_functiondef('append_flow_entries(uuid,uuid,bigint,jsonb,text,integer,bigint)'::regprocedure) into body;
  updated:=replace(body,'messages.role,messages.content,messages.source_input_id',
    'messages.role,messages.source_input_id');
  updated:=replace(updated,'excluded.role,excluded.content,excluded.source_input_id',
    'excluded.role,excluded.source_input_id');
  updated:=replace(updated,'and messages.source_offset<=pos',
    'and (messages.content=excluded.content or case when messages.role in (''pma.tool-intent'',''pma.delegation'')
       and excluded.role=messages.role then not(messages.content::jsonb ? ''delivery'')
       and messages.content::jsonb=excluded.content::jsonb-''delivery'' else false end)
     and messages.source_offset<=pos');
  if updated=body or strpos(updated,'messages.content=excluded.content or case')=0
    or strpos(updated,'messages.role,messages.content,messages.source_input_id')<>0
    or strpos(updated,'excluded.role,excluded.content,excluded.source_input_id')<>0 then
    raise exception 'Unexpected Flow append contract for tool delivery'; end if;
  execute updated;
end $$;

create index observable_tool_delivery on messages(source_topic,source_partition,source_offset,ordinal)
  where role in ('pma.tool-intent','pma.delegation','pma.tool-cancel','pma.tool-recovery') and content::jsonb ? 'delivery';

create index session_tool_delivery on messages(tenant_id,((content::jsonb#>>'{delivery,scope,sessionId}')),
  source_topic,source_partition,source_offset,ordinal)
  where role in ('pma.tool-intent','pma.delegation','pma.tool-cancel','pma.tool-recovery') and content::jsonb ? 'delivery';
