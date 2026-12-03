-- These views projected the retired column; recreate the history views on the
-- same table under the drained installer transaction.
drop view if exists chat_history_records;
drop view if exists chat_frozen_history;
drop view if exists flow_transcript_points;
drop view if exists message_entries;
drop view if exists settled_history_turns;
drop function if exists append_source_messages(uuid,uuid,uuid,bigint,text,text,int,bigint);
drop function if exists prefix_message(uuid,uuid,uuid,bigint,text,uuid);
drop function if exists project_ready(text,int,bigint,bigint,jsonb,boolean,boolean,boolean);
alter table messages drop column run_id restrict;
drop function if exists segment_display_seq(uuid,uuid,jsonb) restrict;
drop function if exists prefix_inbox(uuid,uuid,bigint,bigint,bigint,int,text,uuid,uuid) restrict;
alter table turns drop column projection_tools restrict,
  drop column projection_first restrict, drop column projection_partition restrict,
  drop column projection_pin restrict, drop column projection_state restrict, drop column cancel_positions restrict,
  drop column environment_snapshot restrict;

create view message_entries as select * from messages where entry_id is not null;
create index if not exists flow_source_range on messages(tenant_id,pi_session_id,source_topic,source_partition,source_offset);
create unique index if not exists flow_writer_seal on messages(tenant_id,pi_session_id,sealed_writer_id) where sealed_writer_id is not null;
create unique index if not exists session_generation_seal on messages(tenant_id,((content::jsonb)->>'sessionId'),(((content::jsonb)->>'fencingToken')::bigint)) where sealed_writer_id is not null;
create index if not exists flow_seal_position on messages(tenant_id,pi_session_id,source_partition,source_offset desc) where sealed_writer_id is not null;
create index if not exists flow_tool_result on messages(tenant_id,pi_session_id,conversation_id,tool_task_id) where role='toolResult';
create unique index if not exists flow_admitted_task on messages(tenant_id,pi_session_id,conversation_id,tool_task_id) where role in ('pma.delegation','pma.tool-intent');
create unique index if not exists flow_compact_request on messages(tenant_id,pi_session_id,compact_request_id) where compact_request_id is not null;
create index if not exists flow_compact_transition on messages(tenant_id,pi_session_id,compact_task_id,role,commit_seq desc,ordinal desc) where compact_task_id is not null;
create unique index if not exists flow_compact_range on messages(tenant_id,pi_session_id,compact_range_task_id) where compact_range_task_id is not null;
create unique index if not exists flow_retry_attempt on messages(tenant_id,pi_session_id,retry_task_id,retry_attempt) where retry_task_id is not null;
create unique index if not exists flow_late_seal on messages(tenant_id,pi_session_id,((content::jsonb)->>'sealId')) where role='pma.late-seal';
create unique index if not exists flow_interrupted_source on messages(tenant_id,pi_session_id,source_topic,source_partition,source_offset) where role='pma.interrupted-text';
create index if not exists flow_input_openings on messages(tenant_id,pi_session_id,commit_seq desc,ordinal desc) where input_display ? 'initial';
create index if not exists flow_catalog_source on messages(tenant_id,pi_session_id,source_partition,source_offset desc) where role='pma.tool-catalog';

-- Scheduling-side reads only. The lease/Turn owns its expected generation;
-- the matching seal survives changes of owner, including Session deletion.
create view settled_history_turns as
 select p.tenant_id,p.session_id,p.id,(b.content::jsonb->>'nativeSequence')::bigint as native_seq,
   (select case when h.role='user' then h.entry_id else (h.content::jsonb->>'taskId')::bigint end
      from messages h where h.tenant_id=p.tenant_id and h.pi_session_id=p.session_id and h.input_display ? 'initial'
        and h.source_topic=b.source_topic and h.source_partition=b.source_partition and h.source_offset>b.source_offset
      order by h.source_offset,h.ordinal limit 1) as next_open_id,p.mailbox_position,p.state
 from turns p join messages b on b.tenant_id=p.tenant_id and b.pi_session_id=p.session_id
   and b.sealed_writer_id is not null and b.source_offset=p.output_seal_offset
   and b.content::jsonb->>'sealId'=p.output_seal_id::text
 where p.state in ('completed','cancelled','failed','timed_out') and p.output_sealed_at is not null;

create or replace function segment_fault_cutoff(t uuid,r uuid) returns bigint language sql stable set search_path from current as $$
 select (b.content::jsonb->>'nativeSequence')::bigint from turns w join messages b on b.tenant_id=w.tenant_id and b.pi_session_id=w.session_id
 where w.tenant_id=t and w.id=r and b.sealed_writer_id is not null and b.content::jsonb->>'outcome'='worker_lost'
 and b.source_offset>coalesce((select prior.output_seal_offset from turns prior where prior.tenant_id=t and prior.session_id=w.session_id
   and prior.mailbox_position<w.mailbox_position and prior.output_seal_offset is not null order by mailbox_position desc limit 1),-1)
 and (w.output_seal_offset is null or b.source_offset<=w.output_seal_offset) order by b.source_offset desc limit 1
$$;
create or replace function flow_delivery_allows_gc(t uuid,physical uuid) returns boolean language sql stable set search_path from current as $$
 select not exists(select from turns w join messages b on b.tenant_id=w.tenant_id and b.pi_session_id=w.session_id
   and b.sealed_writer_id=w.lease_id where w.tenant_id=t and w.session_id=physical
   and (w.state in ('completed','cancelled','failed','timed_out') and w.output_sealed_at is not null
   and w.output_seal_offset=b.source_offset and w.output_seal_id::text=b.content::jsonb->>'sealId') is not true)
$$;

create or replace function segment_cache_version(t uuid, turn_key uuid, outcome text, seal uuid, pos bigint)
returns uuid language sql stable strict set search_path from current as $$
  select case when outcome='completed' then seal when outcome='cancelled' and exists(
    select from messages b where b.tenant_id=t and b.sealed_writer_id is not null and b.source_offset=pos
      and b.content::jsonb->>'sealId'=seal::text and b.content::jsonb->>'nativeTerminal'='turn.cancelled'
      and not exists(select from messages i where i.tenant_id=t and i.pi_session_id=b.pi_session_id
        and (i.source_topic,i.source_partition,i.source_offset)=(b.source_topic,b.source_partition,b.source_offset) and i.role='pma.interrupted-text')
  ) then seal end
$$;
