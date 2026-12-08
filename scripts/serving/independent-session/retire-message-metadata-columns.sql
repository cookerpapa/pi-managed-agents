drop trigger stamp_placed_input on messages;
drop trigger validate_message_attachments on messages;
drop function stamp_placed_input();
drop function validate_message_attachments();

alter table messages drop column navigation_caption restrict,
  drop column input_display restrict,drop column source_input_id restrict,
  drop column attachment_refs restrict;

create view message_entries as select * from messages where entry_id is not null;
grant select on message_entries to pma_history_projector;

create index flow_input_id on messages(tenant_id,flow_id,(message_history_metadata(content)->>'inputId'))
  where (message_history_metadata(content)->>'inputId') is not null;
create index observed_inputs_by_position on messages(source_topic,source_partition,source_offset)
  where (message_history_metadata(content)->>'inputId') is not null or compact_request_id is not null;
create index flow_input_openings on messages(tenant_id,flow_id,commit_seq desc,ordinal desc)
  where (message_history_metadata(content)->'inputDisplay') ? 'initial';
create index projected_agent_inputs on messages(tenant_id,flow_id,source_offset)
  where role='user' and message_history_metadata(content)#>>'{inputDisplay,source}'='agent';
create index message_input_navigation on messages(tenant_id,flow_id,entry_id)
  where (message_history_metadata(content)->'inputDisplay') is not null;
create index fork_attachment_refs on messages using gin ((message_history_metadata(content)->'attachments'))
  where (message_history_metadata(content)->'attachments') is not null;
