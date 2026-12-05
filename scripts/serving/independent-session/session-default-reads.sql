update pma_segments.sessions s set desired_workspace=s.desired_workspace||jsonb_build_object('sandboxProfileKey',
  coalesce((select d.profile_key from public.development_environments d where d.tenant_id=s.tenant_id and d.id=(s.desired_workspace->>'developmentEnvironmentId')::uuid),p.sandbox_profile_key))
  from public.sessions p where s.id=p.id and s.tenant_id=p.tenant_id and s.desired_workspace is not null and not s.desired_workspace?'sandboxProfileKey';

-- Drained queued work can still be claimed after upgrade. Preserve its frozen
-- workspace, even if the Session has since selected a different next model.
alter table pma_segments.turns disable trigger freeze_turn_settings;
update pma_segments.turns t set workspace_grant=t.workspace_grant||jsonb_build_object('sandboxProfileKey',
  coalesce((select d.profile_key from public.development_environments d where d.tenant_id=t.tenant_id and d.id=(t.workspace_grant->>'developmentEnvironmentId')::uuid),p.sandbox_profile_key))
  from pma_segments.sessions s join public.sessions p using(tenant_id,id)
  where t.tenant_id=s.tenant_id and t.flow_id=s.flow_id and t.state='queued' and t.workspace_grant is not null and not t.workspace_grant?'sandboxProfileKey';
alter table pma_segments.turns enable trigger freeze_turn_settings;

-- Columns and order match the existing read contract. A child without a
-- workspace grant can still be displayed under its original product project.
create or replace view pma_session_reads.sessions as
select p.id,p.tenant_id,coalesce(w.project_id,p.project_id) as project_id,
  coalesce((s.desired_workspace->>'workspaceId')::uuid,p.workspace_id) as workspace_id,
  (s.desired_model->>'profileId')::uuid as desired_model_profile_id,
  p.state,p.next_event_seq,p.row_version,p.created_at,p.updated_at,p.last_active_at,
  p.next_mailbox_position,p.pruned_at,p.title,
  coalesce(s.desired_workspace->>'executionMode',p.execution_mode) as execution_mode,
  p.conversation_parent_session_id,p.conversation_fork_turn_id,p.conversation_fork_entry_id,
  coalesce(s.desired_workspace->'tools','[]'::jsonb) as tool_capabilities,p.session_kind,
  coalesce(s.desired_workspace->>'cwd',p.working_directory) as working_directory,
  coalesce(s.desired_workspace->>'sandboxProfileKey',d.profile_key,p.sandbox_profile_key) as sandbox_profile_key,d.id as development_environment_id,
  p.agent_revision_id,p.created_by_user_id,s.desired_model->>'thinkingLevel' as desired_thinking_level,
  s.desired_model->>'serviceTier' as desired_service_tier,p.pi_session_id,
  (s.desired_workspace->>'computeSessionId')::uuid as compute_session_id,p.pi_conversation_id,
  (p.workspace_directory_missing and w.id=p.workspace_id and s.desired_workspace->>'cwd'=p.working_directory) is true as workspace_directory_missing,
  p.conversation_fork_position
from public.sessions p join pma_segments.sessions s using(tenant_id,id)
left join public.workspaces w on w.tenant_id=s.tenant_id and w.id=(s.desired_workspace->>'workspaceId')::uuid
left join public.development_environments d on d.tenant_id=s.tenant_id and d.workspace_id=w.id
  and d.id=(s.desired_workspace->>'developmentEnvironmentId')::uuid;
