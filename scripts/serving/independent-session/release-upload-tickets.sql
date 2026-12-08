-- Keep the ticket identity for idempotence. Posted mail and retained history
-- carry the original metadata after the ticket releases its object.
create or replace function release_mail_uploads() returns trigger language plpgsql set search_path from current as $$
begin
  with released as (
    delete from public.session_upload_pins p
    where (p.tenant_id,p.session_id,p.input_id)=(new.tenant_id,new.session_id,new.id)
    returning p.upload_id
  ), ticket_state as (
    select u.id, (new.state='placed' or u.accepted_at is not null) as consumed,
      exists(select from public.session_upload_pins p where p.upload_id=u.id and p.input_id<>new.id) as other_pin
    from released r join public.session_uploads u on u.id=r.upload_id
  )
  update public.session_uploads u
  set accepted_at=case when s.consumed then coalesce(u.accepted_at,clock_timestamp()) end,
    attachment_id=case when s.consumed and not s.other_pin then null else u.attachment_id end,
    source_reference=case when s.consumed and not s.other_pin then null else u.source_reference end,
    expires_at=case when s.consumed then u.expires_at
      else greatest(u.expires_at,clock_timestamp()+interval '24 hours') end
  from ticket_state s where u.id=s.id;
  return null;
end $$;

update public.session_uploads u set attachment_id=null,source_reference=null
where u.accepted_at is not null and u.attachment_id is not null
  and exists(select from sessions s where s.tenant_id=u.tenant_id and s.id=u.session_id)
  and not exists(select from public.session_upload_pins p where p.upload_id=u.id);
