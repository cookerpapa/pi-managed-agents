-- Both clean installation and drained upgrade reconstruct Pi's empty document.
create or replace view inboxes as
 select f.tenant_id,f.flow_id as pi_session_id,1::bigint as conversation_id,
   f.native_inbox_id as doc_id,f.native_inbox_seq as commit_seq,f.native_inbox_ordinal as ordinal,
   '[]'::jsonb as items,f.native_inbox_created as created_seq
 from flows f where f.native_inbox_id is not null;

create or replace function retire_segment_inbox() returns trigger language plpgsql set search_path from current as $$
begin
  update flows set native_inbox_id=null,native_inbox_created=null,native_inbox_seq=null,native_inbox_ordinal=null
    where tenant_id=old.tenant_id and flow_id=old.pi_session_id;
  return old;
end $$;
create or replace trigger retire_segment_inbox instead of delete on inboxes for each row execute function retire_segment_inbox();
