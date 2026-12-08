-- The retired range rows only described in-flight selection. This installer is
-- run after those tasks have settled. Keep their actual native task and Entries.
delete from messages where compact_range_task_id is not null;

drop view message_entries restrict;
drop index flow_compact_range;
alter table messages drop constraint message_record_shape,
  drop column compact_range_task_id restrict;

alter table messages add constraint message_record_shape check (
  (role<>'pma.history-prune'
   and (compact_task_id is not null)=(role in ('pma.compact-task','pma.compact-submission'))
   and num_nonnulls(retry_task_id,retry_attempt)=case when role='pma.model-retry' then 2 else 0 end
   and (compact_request_id is null)=(role<>'pma.compact-request')
   and (
     (role='pi.native' and native_max_id>0 and ordinal=-1 and source_offset is not null
       and conversation_id=1 and commit_seq is not null
       and num_nonnulls(sealed_writer_id,entry_id,document_id,assistant_entry_id,tool_task_id,source_input_id)=0)
     or (role='pma.model-retry' and retry_task_id>0 and retry_attempt>0 and source_offset is not null
       and num_nonnulls(commit_seq,ordinal,conversation_id)=3
       and num_nonnulls(sealed_writer_id,entry_id,document_id,assistant_entry_id,tool_task_id,
         source_input_id,navigation_caption,attachment_refs)=0)
     or (role in ('pma.compact-task','pma.compact-submission') and compact_task_id>0 and conversation_id is not null
       and num_nonnulls(source_offset,commit_seq,ordinal) in (0,3)
       and num_nonnulls(sealed_writer_id,entry_id,document_id,assistant_entry_id,tool_task_id,
         source_input_id,navigation_caption,attachment_refs)=0)
     or (role='pma.compact-request' and compact_request_id is not null and source_offset is not null
       and num_nonnulls(commit_seq,ordinal,conversation_id)=3
       and num_nonnulls(sealed_writer_id,entry_id,document_id,assistant_entry_id,tool_task_id,
         source_input_id,navigation_caption,attachment_refs)=0)
     or (role='pma.writer-seal' and sealed_writer_id is not null and source_offset is not null
       and num_nonnulls(entry_id,document_id,conversation_id,commit_seq,ordinal,assistant_entry_id,tool_task_id,
         source_input_id,navigation_caption,attachment_refs)=0)
     or (role in ('pma.tool-catalog','pma.late-seal','pma.interrupted-text') and source_offset is not null
       and num_nonnulls(sealed_writer_id,entry_id,document_id,conversation_id,commit_seq,ordinal,assistant_entry_id,
         tool_task_id,source_input_id,navigation_caption,attachment_refs)=0)
     or (role in ('pma.delegation','pma.tool-intent')
       and num_nonnulls(commit_seq,ordinal,conversation_id,tool_task_id,assistant_entry_id,source_offset)=6
       and num_nonnulls(sealed_writer_id,entry_id,document_id,source_input_id,navigation_caption)=0)
     or (role not in ('pi.native','pma.compact-task','pma.compact-submission','pma.model-retry','pma.compact-request',
       'pma.writer-seal','pma.tool-catalog','pma.delegation','pma.tool-intent','pma.late-seal','pma.interrupted-text')
       and sealed_writer_id is null and commit_seq is not null and ordinal is not null and conversation_id is not null
       and ((entry_id is not null and document_id is null)
         or (entry_id is null and document_id is not null and role='pi.agent' and source_input_id is null
           and navigation_caption is null and assistant_entry_id is null and tool_task_id is null)))
   ))
  or (role='pma.history-prune' and source_offset is not null
    and num_nonnulls(entry_id,conversation_id,document_id,commit_seq,ordinal,sealed_writer_id,
      source_input_id,source_writer_id)=0)
  or (role='pma.history-prune' and content::jsonb->>'origin'='import' and source_offset is null
    and num_nonnulls(commit_seq,ordinal,conversation_id,document_id,entry_id,source_input_id,
      source_writer_id,sealed_writer_id)=0)
  or (role in ('pma.tool-cancel','pma.tool-recovery') and ordinal>=0
    and num_nonnulls(source_offset,commit_seq,ordinal,conversation_id)=4
    and num_nonnulls(sealed_writer_id,entry_id,document_id,assistant_entry_id,tool_task_id,source_input_id,
      navigation_caption,attachment_refs,compact_task_id,compact_request_id,retry_task_id,retry_attempt)=0
    and content::jsonb ? 'delivery')
);

create view message_entries as select * from messages where entry_id is not null;
grant select on message_entries to pma_history_projector;

-- Earlier installers assemble this collector with the active Flow coordinates.
-- Remove only the retired record type from both of its retention predicates.
do $$ declare current_definition text; updated text;
begin
  select pg_get_functiondef('collect_flow_batch(uuid)'::regprocedure) into current_definition;
  updated:=replace(current_definition, ',''pma.compact-range''', '');
  if updated=current_definition then raise exception 'Unexpected Flow history collector definition'; end if;
  execute updated;
end $$;
