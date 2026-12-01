-- The effective seal is the key advertised by a Worker. A Stop that was
-- converted by control, or whose only remaining text was frozen by the
-- Projector, cannot validate the Worker's copy. No per-message cache metadata.
create or replace function segment_cache_version(t uuid, turn_key uuid, outcome text, seal uuid, pos bigint)
returns uuid language sql stable strict set search_path from current as $$
  select case when outcome='completed' then seal
    when outcome='cancelled' and exists (
      select from messages b where b.tenant_id=t and b.run_id=turn_key and b.sealed_writer_id is not null
        and b.source_offset=pos and b.content::jsonb->>'sealId'=seal::text
        and b.content::jsonb->>'outcome'='cancelled' and b.content::jsonb->>'nativeTerminal'='turn.cancelled'
        and not exists (select from messages i where i.run_id=b.run_id and i.tenant_id=t
          and i.source_topic=b.source_topic and i.source_partition=b.source_partition
          and i.source_offset=b.source_offset and i.role='pma.interrupted-text')
    ) then seal end
$$;
