alter table messages add column if not exists opening_writer_id uuid, add column if not exists display_through bigint, add column if not exists compact_request_id uuid, add column if not exists compact_range_task_id bigint, add column if not exists retry_task_id bigint, add column if not exists retry_attempt int;
alter table messages drop constraint message_record_shape,
  add constraint message_record_shape check ((num_nonnulls(retry_task_id,retry_attempt)=case when role='pma.model-retry' then 2 else 0 end) and (compact_range_task_id is null) = (role<>'pma.compact-range') and (compact_request_id is null) = (role<>'pma.compact-request') and (
    (role='pma.model-retry' and retry_task_id>0 and retry_attempt>0 and source_offset is not null
      and num_nonnulls(commit_seq,ordinal,conversation_id)=3 and num_nonnulls(opening_writer_id,sealed_writer_id,entry_id,document_id,
        assistant_entry_id,tool_task_id,source_input_id,navigation_caption,attachment_refs)=0)
    or (role='pma.compact-range' and compact_range_task_id>0 and source_offset is not null
      and num_nonnulls(commit_seq,ordinal,conversation_id)=3
      and num_nonnulls(opening_writer_id,sealed_writer_id,entry_id,document_id,assistant_entry_id,tool_task_id,source_input_id,navigation_caption,attachment_refs)=0)
    or (role='pma.compact-request' and compact_request_id is not null and source_offset is not null
      and num_nonnulls(commit_seq,ordinal,conversation_id)=3
      and num_nonnulls(opening_writer_id,sealed_writer_id,entry_id,document_id,assistant_entry_id,tool_task_id,source_input_id,navigation_caption,attachment_refs)=0)
    or (role='pma.writer-start' and opening_writer_id is not null and source_offset is not null and
      num_nonnulls(sealed_writer_id,entry_id,document_id,conversation_id,commit_seq,ordinal,assistant_entry_id,tool_task_id,source_input_id,navigation_caption,attachment_refs)=0)
    or (role='pma.writer-seal' and opening_writer_id is null and sealed_writer_id is not null and source_offset is not null
      and num_nonnulls(entry_id,document_id,conversation_id,commit_seq,ordinal,assistant_entry_id,tool_task_id,
        source_input_id,navigation_caption,attachment_refs)=0)
    or (role in ('pma.tool-catalog','pma.late-seal','pma.interrupted-text') and opening_writer_id is null and source_offset is not null and
      num_nonnulls(sealed_writer_id,entry_id,document_id,conversation_id,commit_seq,ordinal,assistant_entry_id,tool_task_id,
        source_input_id,navigation_caption,attachment_refs)=0)
    or (role='pma.delegation' and opening_writer_id is null and num_nonnulls(commit_seq,ordinal,conversation_id,tool_task_id,assistant_entry_id,source_offset)=6
      and num_nonnulls(sealed_writer_id,entry_id,document_id,source_input_id,navigation_caption)=0)
    or (role not in ('pma.model-retry','pma.compact-range','pma.compact-request','pma.writer-start','pma.writer-seal','pma.tool-catalog','pma.delegation','pma.late-seal','pma.interrupted-text') and opening_writer_id is null and sealed_writer_id is null and commit_seq is not null and ordinal is not null
      and conversation_id is not null and ((entry_id is not null and document_id is null) or
        (entry_id is null and document_id is not null and role='pi.agent' and source_input_id is null
          and navigation_caption is null and assistant_entry_id is null and tool_task_id is null)))));
create unique index if not exists catalog_selection_source on messages(source_topic,source_partition,source_offset) where role='pma.tool-catalog';
create index if not exists catalog_selection_for_turn on messages(run_id,source_offset desc) where role='pma.tool-catalog';
create unique index if not exists delegation_original_task on messages(run_id,tool_task_id) where role='pma.delegation';
create unique index if not exists writer_start_identity on messages(run_id,opening_writer_id) where opening_writer_id is not null;
create unique index if not exists writer_start_source on messages(source_topic,source_partition,source_offset) where opening_writer_id is not null;
create unique index if not exists compact_request_for_turn on messages(run_id,compact_request_id) where compact_request_id is not null;
create unique index if not exists compact_range_for_task on messages(run_id,compact_range_task_id) where compact_range_task_id is not null;

create unique index if not exists late_writer_seal on messages(run_id,((content::jsonb)->>'sealId')) where role='pma.late-seal';

create unique index if not exists interrupted_writer_text on messages(run_id,source_offset) where role='pma.interrupted-text';

create unique index if not exists model_retry_attempt on messages(run_id,retry_task_id,retry_attempt) where retry_task_id is not null;
