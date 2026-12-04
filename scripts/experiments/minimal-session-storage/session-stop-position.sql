-- Offsets belong to the writable Flow in the installation's Session topic.
-- A fault closes one writer only. A projected work terminal also closes the
-- browser window during the gap before synchronous control settlement.
drop index session_stop_request;
-- Settled v45 receipts can still be retried. Remove only the obsolete public
-- addressing; retain the original command identity, cutoff and ordered fact.
update turns set stop_request = ((stop_request - 'key' - 'scheduleId') #- '{receipt,turnId}')
  where stop_request is not null and (stop_request ? 'key' or stop_request->'receipt' ? 'turnId');
create index stop_completed_predecessor on turns(tenant_id,flow_id,mailbox_position desc)
  include(output_seal_offset) where output_seal_offset is not null and output_sealed_at is not null;
create index stop_projected_terminal on messages(tenant_id,flow_id,source_offset desc)
  where (sealed_writer_id is not null or role='pma.late-seal')
    and content::jsonb->>'outcome' in ('completed','cancelled','failed','timed_out');
create view session_stop_windows as
select t.tenant_id,t.flow_id,t.id,t.mailbox_position,t.state,t.started_at,
  previous.floor,coalesce(t.output_seal_offset,terminal.source_offset) as end_offset
from turns t
cross join lateral (select coalesce((select p.output_seal_offset from turns p
  where p.tenant_id=t.tenant_id and p.flow_id=t.flow_id and p.mailbox_position<t.mailbox_position
    and p.output_seal_offset is not null and p.output_sealed_at is not null
  order by p.mailbox_position desc limit 1),-1::bigint) as floor) previous
left join lateral (select m.source_offset from messages m
  where m.tenant_id=t.tenant_id and m.flow_id=t.flow_id and m.source_offset>previous.floor
    and t.output_seal_offset is null and t.started_at is not null
    and (m.sealed_writer_id is not null or m.role='pma.late-seal')
    and m.content::jsonb->>'outcome' in ('completed','cancelled','failed','timed_out')
  order by m.source_offset limit 1) terminal on true;

drop view session_work_status;
create view session_work_status as
select s.tenant_id,s.id as session_id,s.flow_id,
  coalesce(w.mailbox_position,0)::text as revision,
  greatest(coalesce(tail.source_offset,-1),coalesce(w.end_offset,w.floor,-1))::text as position,
  case when w.id is null then 'idle'
    when w.state in ('completed','cancelled','failed','timed_out') then 'closed'
    when w.end_offset is not null then 'settling'
    when w.started_at is null then 'waiting' else 'running' end as phase
from sessions s left join lateral(select * from session_stop_windows w
  where w.tenant_id=s.tenant_id and w.flow_id=s.flow_id order by w.mailbox_position desc limit 1) w on true
left join lateral(select m.source_topic,m.source_partition from messages m where m.tenant_id=s.tenant_id
  and m.flow_id=s.flow_id and m.source_topic is not null and m.source_partition is not null limit 1) lane on true
left join lateral(select m.source_offset from messages m where m.tenant_id=s.tenant_id and m.flow_id=s.flow_id
  and m.source_topic=lane.source_topic and m.source_partition=lane.source_partition
  and m.source_offset is not null order by m.source_offset desc limit 1) tail on true;
