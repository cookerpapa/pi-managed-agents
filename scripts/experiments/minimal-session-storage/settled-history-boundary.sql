create or replace view settled_history_turns as
 select p.tenant_id,p.session_id,p.id,(b.content::jsonb->>'nativeSequence')::bigint as native_seq,
   (select case when h.role='user' then h.entry_id else (h.content::jsonb->>'taskId')::bigint end
      from turns successor join messages h on h.run_id=successor.id and h.tenant_id=p.tenant_id and h.pi_session_id=p.session_id
      where successor.tenant_id=p.tenant_id and successor.session_id=p.session_id and successor.mailbox_position=p.mailbox_position+1
        and h.input_display ? 'initial' and h.commit_seq>(b.content::jsonb->>'nativeSequence')::bigint
        and ((h.role='user' and h.source_input_id is not null) or h.compact_request_id is not null)) as next_open_id,p.mailbox_position,p.state
 from turns p join messages b on b.tenant_id=p.tenant_id and b.pi_session_id=p.session_id and b.run_id=p.id
   and b.sealed_writer_id is not null and b.source_offset=p.output_seal_offset
   and b.content::jsonb->>'sealId'=p.output_seal_id::text and b.content::jsonb->>'outcome'=p.state and b.content::jsonb->>'nativeTerminal' is not null
 left join session_leases l on l.tenant_id=p.tenant_id and l.lease_id=b.sealed_writer_id
 where p.state in ('completed','cancelled','failed','timed_out') and p.output_sealed_at is not null
   and (p.lease_id is null or p.lease_id=b.sealed_writer_id)
   and ((l.released_at is not null and l.writer_seal_offset=b.source_offset)
     or (l.lease_id is null and (p.lease_id is null or not exists(
       select from sessions owner where owner.tenant_id=p.tenant_id and owner.flow_id=p.session_id))));
-- Deleting the original window also retires its live lease registry. Its
-- retained Turn and immutable matching seal continue to identify a shared cut.

-- A zero-entry predecessor has a real native cutoff. Only its visible
-- compaction/reset marker can clip the local root entries on cold takeover.
create or replace function segment_previous_cut(t uuid,physical uuid,slot bigint)
returns table(native_seq bigint,entry_floor bigint)
language sql stable set search_path from current as $$
  select p.native_seq,coalesce((select m.context_head from messages m
    where m.tenant_id=t and m.pi_session_id=physical and m.conversation_id=1
      and m.context_head is not null and m.commit_seq<=p.native_seq
    order by m.entry_id desc limit 1),1::bigint)
  from settled_history_turns p where p.tenant_id=t and p.session_id=physical and p.mailbox_position=slot-1
$$;
