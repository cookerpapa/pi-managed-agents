alter table messages add column if not exists compact_task_id bigint;
alter table messages add column if not exists source_session_id uuid, add column if not exists source_generation bigint, add column if not exists source_writer_id uuid, add column if not exists source_first_offset bigint, add column if not exists display_through bigint, add column if not exists compact_request_id uuid, add column if not exists compact_range_task_id bigint, add column if not exists retry_task_id bigint, add column if not exists retry_attempt int;
alter table messages drop constraint if exists message_source_identity;
alter table messages add constraint message_source_identity check
  (num_nonnulls(source_session_id,source_generation,source_writer_id,source_first_offset) in (0,4)
   and (source_generation is null or (source_offset is not null and source_generation>0 and source_first_offset between 0 and source_offset)));
alter table messages add column if not exists native_max_id bigint, add column if not exists native_world_change bigint;
alter table messages drop constraint if exists message_record_shape,
  add constraint message_record_shape check (((compact_task_id is not null) = (role in ('pma.compact-task','pma.compact-submission'))) and (num_nonnulls(retry_task_id,retry_attempt)=case when role='pma.model-retry' then 2 else 0 end) and (compact_range_task_id is null) = (role<>'pma.compact-range') and (compact_request_id is null) = (role<>'pma.compact-request') and (
    (role='pi.native' and native_max_id>0 and ordinal=-1 and source_offset is not null and conversation_id=1 and commit_seq is not null
      and num_nonnulls(sealed_writer_id,entry_id,document_id,assistant_entry_id,tool_task_id,source_input_id)=0)
    or (role='pma.model-retry' and retry_task_id>0 and retry_attempt>0 and source_offset is not null
      and num_nonnulls(commit_seq,ordinal,conversation_id)=3 and num_nonnulls(sealed_writer_id,entry_id,document_id,
        assistant_entry_id,tool_task_id,source_input_id,navigation_caption,attachment_refs)=0)
    or (role in ('pma.compact-task','pma.compact-submission') and compact_task_id>0 and conversation_id is not null
      and num_nonnulls(source_offset,commit_seq,ordinal) in (0,3)
      and num_nonnulls(sealed_writer_id,entry_id,document_id,assistant_entry_id,tool_task_id,source_input_id,navigation_caption,attachment_refs)=0)
    or (role='pma.compact-range' and compact_range_task_id>0 and source_offset is not null
      and num_nonnulls(commit_seq,ordinal,conversation_id)=3
      and num_nonnulls(sealed_writer_id,entry_id,document_id,assistant_entry_id,tool_task_id,source_input_id,navigation_caption,attachment_refs)=0)
    or (role='pma.compact-request' and compact_request_id is not null and source_offset is not null
      and num_nonnulls(commit_seq,ordinal,conversation_id)=3
      and num_nonnulls(sealed_writer_id,entry_id,document_id,assistant_entry_id,tool_task_id,source_input_id,navigation_caption,attachment_refs)=0)
    or (role='pma.writer-seal' and sealed_writer_id is not null and source_offset is not null
      and num_nonnulls(entry_id,document_id,conversation_id,commit_seq,ordinal,assistant_entry_id,tool_task_id,
        source_input_id,navigation_caption,attachment_refs)=0)
    or (role in ('pma.tool-catalog','pma.late-seal','pma.interrupted-text') and source_offset is not null and
      num_nonnulls(sealed_writer_id,entry_id,document_id,conversation_id,commit_seq,ordinal,assistant_entry_id,tool_task_id,
        source_input_id,navigation_caption,attachment_refs)=0)
    or (role in ('pma.delegation','pma.tool-intent') and num_nonnulls(commit_seq,ordinal,conversation_id,tool_task_id,assistant_entry_id,source_offset)=6
      and num_nonnulls(sealed_writer_id,entry_id,document_id,source_input_id,navigation_caption)=0)
    or (role not in ('pi.native','pma.compact-task','pma.compact-submission','pma.model-retry','pma.compact-range','pma.compact-request','pma.writer-seal','pma.tool-catalog','pma.delegation','pma.tool-intent','pma.late-seal','pma.interrupted-text') and sealed_writer_id is null and commit_seq is not null and ordinal is not null
      and conversation_id is not null and ((entry_id is not null and document_id is null) or
        (entry_id is null and document_id is not null and role='pi.agent' and source_input_id is null
          and navigation_caption is null and assistant_entry_id is null and tool_task_id is null)))));
create unique index if not exists catalog_selection_source on messages(source_topic,source_partition,source_offset) where role='pma.tool-catalog';
create index if not exists catalog_selection_for_turn on messages(run_id,source_offset desc) where role='pma.tool-catalog';
create unique index if not exists admitted_host_task on messages(run_id,tool_task_id) where role='pma.tool-intent';
create unique index if not exists delegation_original_task on messages(run_id,tool_task_id) where role='pma.delegation';
create index if not exists latest_compact_receipt on messages(tenant_id,pi_session_id,commit_seq desc,ordinal desc)
  where compact_request_id is not null;
create index if not exists compact_transition_for_task on messages(run_id,compact_task_id,role,commit_seq desc nulls last,ordinal desc nulls last)
  where compact_task_id is not null;
create unique index if not exists compact_request_for_turn on messages(run_id,compact_request_id) where compact_request_id is not null;
create unique index if not exists compact_range_for_task on messages(run_id,compact_range_task_id) where compact_range_task_id is not null;

create unique index if not exists late_writer_seal on messages(run_id,((content::jsonb)->>'sealId')) where role='pma.late-seal';

create unique index if not exists interrupted_writer_text on messages(run_id,source_offset) where role='pma.interrupted-text';

create unique index if not exists model_retry_attempt on messages(run_id,retry_task_id,retry_attempt) where retry_task_id is not null;

-- Schedule receipts outlive the sending Turn. Retain them until Turn GC so
-- redelivery after a lost reply cannot repeat a revision-sensitive mutation.
create or replace function wake_segment_returns() returns trigger language plpgsql set search_path from current as $$
begin
  delete from subagent_deliveries where root_id=new.id and tool<>'schedule';
  return null;
end $$;
create or replace trigger independent_turn_return after update of state on turns for each row
  when(old.state is distinct from new.state and new.state in ('completed','cancelled','failed','timed_out'))
  execute function wake_segment_returns();

-- A fault handoff clears the settled lease; a subsequent claim requires its
-- ordered closure. A terminal Turn may retain its writer ID after settlement.
create or replace function flow_delivery_allows_gc(t uuid,physical uuid) returns boolean
language sql stable set search_path from current as $$
  select not exists (
    select from turns r join messages b on b.tenant_id=r.tenant_id and b.pi_session_id=r.session_id
      and b.run_id=r.id and b.sealed_writer_id=r.lease_id
    where r.tenant_id=t and r.session_id=physical and
      (r.state in ('completed','cancelled','failed','timed_out') and r.output_sealed_at is not null
       and r.output_seal_offset=b.source_offset and r.output_seal_id::text=b.content::jsonb->>'sealId') is not true)
$$;
