export async function installReviewedWorkspaceTargets(c) {
  await c.query(`create or replace view public.session_workspace_targets as
    select p.id,p.tenant_id,(s.desired_workspace->>'workspaceId')::uuid as workspace_id,
      s.desired_workspace->>'cwd' as working_directory,
      s.desired_workspace->>'executionMode' as execution_mode,
      (s.desired_workspace->>'developmentEnvironmentId')::uuid as development_environment_id,
      (s.desired_workspace->>'computeSessionId')::uuid as compute_session_id,
      p.created_by_user_id,p.session_kind,p.pruned_at,p.pi_session_id,p.last_active_at
    from public.sessions p join pma_segments.sessions s using(tenant_id,id)
    where s.desired_workspace->>'workspaceId' is not null;
    create index session_effective_workspace on pma_segments.sessions
      (tenant_id,((desired_workspace->>'workspaceId')::uuid))
      where desired_workspace->>'workspaceId' is not null`);
}
