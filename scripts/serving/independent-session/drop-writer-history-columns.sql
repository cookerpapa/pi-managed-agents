drop view message_entries restrict;
alter table messages alter column source_generation set not null,
  add constraint message_generation_positive check (source_generation>0),
  drop column source_writer_id restrict,
  drop column source_first_offset restrict,
  drop column sealed_writer_id restrict;

create view message_entries as select * from messages where entry_id is not null;
grant select on message_entries to pma_history_projector;

create unique index session_generation_seal
  on messages(tenant_id,(content::jsonb->>'sessionId'),source_generation) where role='pma.writer-seal';
create unique index one_seal_per_position
  on messages(source_topic,source_partition,source_offset) where role='pma.writer-seal';
create index flow_seal_position
  on messages(tenant_id,flow_id,source_partition,source_offset desc) where role='pma.writer-seal';
create index sealed_flow_display
  on messages(tenant_id,flow_id,display_through desc)
  where role='pma.writer-seal' and display_through is not null;
create index stop_projected_terminal
  on messages(tenant_id,flow_id,source_offset desc)
  where role in ('pma.writer-seal','pma.late-seal');
create index flow_session_stamp
  on messages(tenant_id,flow_id,source_session_id,source_generation,source_offset)
  where source_session_id is not null and source_offset is not null;

create unique index session_leases_fencing_generation
  on public.session_leases(tenant_id,pi_session_id,fencing_token);
