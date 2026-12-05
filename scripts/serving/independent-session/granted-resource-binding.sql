-- The matched management listener admits only authenticated execution grants.
-- Physical ownership, the tenant's workspace and the frozen tools remain the
-- resource manager's responsibility after the publishing Worker retires.
create or replace function pma_segments.register_turn_binding() returns trigger language plpgsql as $$
declare allocation uuid := (new.snapshot->>'physicalActivationId')::uuid;
  window_id uuid := (new.snapshot#>>'{assignment,sessionId}')::uuid;
  target jsonb;
begin
  if allocation is null or window_id is null then raise exception 'Missing physical binding identity'; end if;
  select t.workspace_grant into target from pma_segments.turns t
    join pma_segments.sessions sender on sender.tenant_id=t.tenant_id and sender.id=window_id
    join public.sessions s on s.tenant_id=t.tenant_id and s.id=window_id and s.pruned_at is null
    join public.workspaces w on w.tenant_id=t.tenant_id and w.id=(t.workspace_grant->>'workspaceId')::uuid and w.deleted_at is null
    where t.id=new.run_id and t.tenant_id=new.tenant_id and s.id=window_id
      and t.workspace_grant->>'workspaceId'=new.snapshot#>>'{assignment,workspaceId}'
      and (sender.flow_id=t.flow_id or exists(select from pma_segments.messages m
        where m.tenant_id=t.tenant_id and m.flow_id=t.flow_id and m.source_session_id=window_id and m.source_writer_id=new.writer_id))
      and (t.workspace_grant->'tools') @> (new.snapshot->'allowedTools')
    for share of w;
  if not found then
    raise exception 'Turn cannot admit this physical workspace allocation';
  end if;
  new.pi_session_id:=window_id::text;
  new.revision:=nextval('public.session_control_change_version');
  new.snapshot:=new.snapshot-'toolDrivenRetention';
  if target->>'executionMode'='elastic' and exists(select from public.workspace_runtimes r where r.tenant_id=new.tenant_id and r.workspace_runtime_id=allocation
    and r.workspace_id=(target->>'workspaceId')::uuid
    and r.compute_session_id is not distinct from (target->>'computeSessionId')::uuid
    and r.sandbox_domain_id=new.sandbox_domain_id and not r.allocation_closed) then
    null; -- The control observer schedules elastic retirement at effective settlement.
  elsif target->>'executionMode' is distinct from 'development_environment' or not exists(
    select from public.development_environments e where e.tenant_id=new.tenant_id and e.allocation_id=allocation
      and e.id=(target->>'developmentEnvironmentId')::uuid and e.workspace_id=(target->>'workspaceId')::uuid
      and e.environment_version_id=(target->>'environmentVersionId')::uuid
      and not e.allocation_closed and not e.allocation_absent) then
    raise exception 'Physical allocation does not belong to the selected Turn environment';
  end if;
  return new;
end $$;

-- Only UPDATE/DELETE use this trigger on the independent installation.
create or replace function public.pi_cloud_binding_change() returns trigger language plpgsql
set search_path=public,pg_catalog as $$
begin
  if tg_op='DELETE' then
    if exists(select from tenants where id=old.tenant_id) then
      perform pi_cloud_control_change(old.tenant_id,old.pi_session_id,'sandbox_binding',
        old.binding_id,nextval('session_control_change_version'),jsonb_build_object('closed',true,'runId',old.run_id));
    end if;
    return old;
  end if;
  if tg_op<>'UPDATE' or new.binding_id<>old.binding_id or new.tenant_id<>old.tenant_id
    or new.run_id<>old.run_id or new.writer_id<>old.writer_id or new.pi_session_id<>old.pi_session_id
    or new.descriptor<>old.descriptor or (old.dispatch_closed and not new.dispatch_closed)
    or (old.cancel_outstanding and not new.cancel_outstanding) then
    raise exception 'Binding identity or closure cannot be changed';
  end if;
  if new is not distinct from old then return new; end if;
  new.revision:=nextval('session_control_change_version');
  perform pi_cloud_control_change(new.tenant_id,new.pi_session_id,'sandbox_binding',new.binding_id,new.revision,
    jsonb_build_object('closed',new.dispatch_closed,'runId',new.run_id) ||
    case when new.cancel_outstanding then jsonb_build_object('cancelTarget',(new.descriptor->'target') ||
      jsonb_build_object('writerId',new.writer_id)) else '{}'::jsonb end);
  return new;
end $$;
