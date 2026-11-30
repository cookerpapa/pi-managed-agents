-- Installed in the isolated segmented schema on a database with the regular
-- Worker registry, pi_sessions and session_leases in its search path.
alter table runs add column if not exists fencing_token bigint,
  add column if not exists stop_on_resume boolean not null default false,
  add column if not exists seal_offer_after timestamptz,
  add column if not exists recovery_requested_at timestamptz,
  add column if not exists output_seal_offset bigint;
create index segmented_expired_owner on runs(lease_id) where lease_id is not null and state in ('running','cancel_requested');
create function guard_segment_owner() returns trigger language plpgsql set search_path from current as $$
begin
  if new.state in ('running','cancel_requested') and (tg_op='INSERT' or old.lease_id is distinct from new.lease_id or old.state='queued' or old.fencing_token is distinct from new.fencing_token) then
    if not exists(select from sessions s join session_leases l on l.tenant_id=s.tenant_id and l.pi_session_id=s.id::text
      where s.tenant_id=new.tenant_id and s.flow_id=new.session_id and l.lease_id=new.lease_id
        and l.fencing_token=new.fencing_token and l.released_at is null and l.writer_sealed_at is null
        and l.writer_failed_at is null and l.valid_until>clock_timestamp()) then
      raise exception 'Turn requires the active lease of its own Session';
    end if;
  end if;
  if tg_op='UPDATE' and old.lease_id is not null and new.lease_id is distinct from old.lease_id and not exists(
    select from session_leases where lease_id=old.lease_id and writer_seal_offset is not null and released_at is not null) then
    raise exception 'Prior writer has no projected seal';
  end if;
  return new;
end $$;
create trigger independent_turn_owner before insert or update of state,lease_id,fencing_token on runs
  for each row execute function guard_segment_owner();
