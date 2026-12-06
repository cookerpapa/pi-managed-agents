-- Resource management uses this view at binding creation/retirement. Both the
-- logical Session and the physical history Flow must match the claimed Turn.
drop view public.active_execution_scopes restrict;
create view public.active_execution_scopes as
 select s.id as session_id,l.lease_id,l.worker_id,l.fencing_token,l.tenant_id,coalesce(mount.project_id,root.project_id) as project_id,
   (t.workspace_grant->>'workspaceId')::uuid as workspace_id,t.id as turn_id,
   pma_segments.flow_display_through(t.tenant_id,t.flow_id,t.output_seal_offset) as last_event_seq,l.valid_until,l.acquired_at,l.renewed_at,l.pi_session_id,
   l.lease_id as writer_id,
   (t.state='running' and t.output_seal_id is null and l.tool_bindings_closed_at is null
    and l.writer_failed_at is null and l.writer_sealed_at is null) as accepting_effects
 from public.session_leases l join pma_segments.sessions s on s.tenant_id=l.tenant_id and s.id::text=l.pi_session_id
 join pma_segments.turns t on t.tenant_id=s.tenant_id and t.flow_id=s.flow_id
   and t.lease_id=l.lease_id and t.fencing_token=l.fencing_token
 join public.sessions root on root.tenant_id=s.tenant_id and root.id=s.family_id
 left join public.workspaces mount on mount.tenant_id=t.tenant_id and mount.id=(t.workspace_grant->>'workspaceId')::uuid
 where l.released_at is null;
