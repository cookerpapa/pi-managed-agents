-- An independent child has its own Turn and immutable workspace grant.
drop view if exists public.workspace_execution_compute_grants restrict;
create view public.workspace_execution_compute_grants as
 select t.tenant_id,s.id as session_id,t.id as turn_id,
        (t.workspace_grant->>'computeSessionId')::uuid as compute_session_id,
        (t.workspace_grant->>'environmentVersionId')::uuid as environment_version_id
 from pma_segments.turns t join pma_segments.sessions s
   on s.tenant_id=t.tenant_id and s.flow_id=t.session_id
 where t.workspace_grant->>'environmentVersionId' is not null;
