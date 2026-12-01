-- Numeric allocations are local to a Flow. Both maxima have bounded index lookups.
create index if not exists native_object_number on messages
 (tenant_id,pi_session_id,native_max_id desc)
 include(commit_seq) where role='pi.native';
create index if not exists native_world_address on messages
 (tenant_id,pi_session_id,commit_seq desc) where native_world_change is not null;

create or replace function segment_next_native_id(t uuid,physical uuid,through bigint)
returns bigint language sql stable strict set search_path from current as $$
 select greatest(f.native_id_floor,
   case when f.native_inbox_created<=through then f.native_inbox_id+1 end,
   (select m.entry_id+1 from messages m where m.tenant_id=t and m.pi_session_id=physical
     and m.entry_id is not null and m.commit_seq<=through order by m.entry_id desc limit 1),
   (select m.native_max_id+1 from messages m where m.tenant_id=t
     and m.pi_session_id=physical and m.role='pi.native' and m.commit_seq<=through
     order by m.native_max_id desc limit 1))
 from flows f where f.tenant_id=t and f.flow_id=physical
$$;
