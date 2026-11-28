-- A transport boundary has no Pi Entry, Conversation, or commit coordinate.
-- Native coordinates stay unique and keep serving as the Fork configuration FK.
do $$
declare dependency name;
begin
  select c.conname into strict dependency from pg_constraint c
    where c.conrelid='flows'::regclass and c.confrelid='messages'::regclass
      and c.conindid=(select conindid from pg_constraint where conrelid='messages'::regclass and contype='p');
  execute format('alter table flows drop constraint %I',dependency);
end $$;
alter table messages drop constraint messages_pkey,
  alter column conversation_id drop not null,
  alter column commit_seq drop not null, alter column ordinal drop not null,
  add constraint messages_native_coordinate unique(tenant_id,pi_session_id,commit_seq,ordinal),
  add column source_topic text, add column source_partition integer, add column source_offset bigint,
  add column sealed_writer_id uuid,
  add constraint message_source_position check(num_nonnulls(source_topic,source_partition,source_offset) in (0,3)
    and source_partition>=0 and source_offset>=0),
  drop constraint message_record_shape,
  add constraint message_record_shape check (
    (role='pma.writer-seal' and sealed_writer_id is not null and source_offset is not null
      and num_nonnulls(entry_id,document_id,conversation_id,commit_seq,ordinal,assistant_entry_id,tool_task_id,
        source_input_id,navigation_caption,attachment_refs)=0)
    or (role<>'pma.writer-seal' and sealed_writer_id is null and commit_seq is not null and ordinal is not null
      and conversation_id is not null and ((entry_id is not null and document_id is null) or
        (entry_id is null and document_id is not null and role='pi.agent' and source_input_id is null
          and navigation_caption is null and assistant_entry_id is null and tool_task_id is null))));
alter table flows add foreign key(tenant_id,agent_base_stream,agent_base_seq,agent_base_ordinal)
  references messages(tenant_id,pi_session_id,commit_seq,ordinal);
create unique index one_seal_per_writer on messages(run_id,sealed_writer_id) where sealed_writer_id is not null;
create unique index one_seal_per_position on messages(source_topic,source_partition,source_offset) where sealed_writer_id is not null;
