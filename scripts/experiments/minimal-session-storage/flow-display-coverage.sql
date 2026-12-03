-- The execution owner can request the display position at a sealed cut or at
-- the current end of its Flow. Both come from retained presentation facts.
create or replace function flow_display_through(t uuid,physical uuid,cut bigint)
returns bigint language plpgsql stable set search_path from current as $$
begin
  return coalesce((select m.display_through from messages m
    where m.tenant_id=t and m.pi_session_id=physical and m.display_through is not null
      and (cut is null or m.source_offset<=cut)
    order by m.display_through desc limit 1),0);
end $$;
