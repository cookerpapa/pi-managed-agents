-- Boundary payloads already carry the accepted fencing generation.
alter table messages drop constraint message_source_identity;
update messages set source_generation=(content::jsonb->>'fencingToken')::bigint
where role in ('pma.writer-seal','pma.late-seal','pma.history-prune') and source_generation is null;

-- A first-output stamp describes the accepted source interval, including
-- durable records before the first stamped row. A seal closes that interval.
with openings as (
  select tenant_id,flow_id,source_topic,source_partition,source_generation,source_first_offset,
    lead(source_first_offset) over (
      partition by tenant_id,flow_id,source_topic,source_partition order by source_first_offset
    ) as next_opening
  from messages where source_first_offset is not null
), intervals as (
  select o.*, (select min(b.source_offset) from messages b
    where b.tenant_id=o.tenant_id and b.flow_id=o.flow_id and b.source_topic=o.source_topic
      and b.source_partition=o.source_partition and b.role='pma.writer-seal'
      and b.source_generation=o.source_generation and b.source_offset>=o.source_first_offset) as seal
  from openings o
)
update messages m set source_generation=i.source_generation from intervals i
where m.source_generation is null and m.tenant_id=i.tenant_id and m.flow_id=i.flow_id
  and m.source_topic=i.source_topic and m.source_partition=i.source_partition
  and m.source_offset>=i.source_first_offset and (i.next_opening is null or m.source_offset<i.next_opening)
  and (i.seal is null or m.source_offset<=i.seal);

-- Interrupted text and its seal have the same source position, even when
-- the writer's first output was a stream fragment with no durable row.
update messages m set source_generation=b.source_generation from messages b
where m.role='pma.interrupted-text' and m.source_generation is null and b.role='pma.writer-seal'
  and (m.tenant_id,m.flow_id,m.source_topic,m.source_partition,m.source_offset)
    =(b.tenant_id,b.flow_id,b.source_topic,b.source_partition,b.source_offset);

do $$
declare shape text;
begin
  if exists(select from messages where source_generation is null or source_generation<=0) then
    raise exception 'Cannot recover fencing generation for retained message history';
  end if;
  select pg_get_expr(conbin,conrelid) into strict shape from pg_constraint
    where conrelid='messages'::regclass and conname='message_record_shape';
  shape:=replace(replace(shape,' AND (sealed_writer_id IS NOT NULL)',''),' AND (sealed_writer_id IS NULL)','');
  shape:=replace(replace(replace(replace(shape,'num_nonnulls(sealed_writer_id, ','num_nonnulls('),
    ', sealed_writer_id',''),'source_writer_id, ',''),', source_writer_id','');
  alter table messages drop constraint message_record_shape;
  execute format('alter table messages add constraint message_record_shape check (%s)',shape);
end $$;
