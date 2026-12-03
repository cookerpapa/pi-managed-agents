-- An independent child has its own Turn and immutable workspace grant.
drop view if exists public.workspace_execution_compute_grants restrict;
create view public.workspace_execution_compute_grants as
 select t.tenant_id,t.id as run_id,s.id as session_id,t.turn_id,
        (t.workspace_grant->>'computeSessionId')::uuid as compute_session_id,
        (t.workspace_grant->>'environmentVersionId')::uuid as environment_version_id
 from pma_segments.turns t join pma_segments.sessions s
   on s.tenant_id=t.tenant_id and s.flow_id=t.session_id
 where t.workspace_grant->>'environmentVersionId' is not null;

-- A mailbox input may be queued through a project image change. Freeze the
-- version at the first successful claim. A fault reclaims the same started Turn.
create or replace function pma_segments.freeze_claim_environment_version() returns trigger
language plpgsql as $$
declare version_id uuid;
begin
  select e.id into version_id from public.workspaces w
    join public.environment_versions e on e.tenant_id=w.tenant_id and e.project_id=w.project_id
    where w.tenant_id=new.tenant_id and w.id=(new.workspace_grant->>'workspaceId')::uuid and w.deleted_at is null
      and case new.workspace_grant->>'executionMode'
        when 'elastic' then e.active
        when 'development_environment' then exists (
          select from public.development_environments d where d.tenant_id=w.tenant_id and d.workspace_id=w.id
            and d.id=(new.workspace_grant->>'developmentEnvironmentId')::uuid and d.environment_version_id=e.id)
        else false end;
  new.workspace_grant:=new.workspace_grant||jsonb_build_object('environmentVersionId',version_id);
  return new;
end $$;
create or replace trigger freeze_claim_environment_version before update of started_at on pma_segments.turns
  for each row when (old.started_at is null and new.started_at is not null and new.workspace_grant is not null)
  execute function pma_segments.freeze_claim_environment_version();
