-- Executed only on the drained independent Session installation. Resource
-- registration and the historical Turn identity succeed or roll back together.
alter table pma_segments.turns add column workspace_allocation_id uuid;

create function pma_segments.freeze_turn_allocation() returns trigger language plpgsql as $$
begin
  if tg_op='INSERT' then
    if new.workspace_allocation_id is not null then raise exception 'A new Turn cannot claim a physical allocation'; end if;
  elsif old.workspace_allocation_id is not null and old.workspace_allocation_id is distinct from new.workspace_allocation_id then
    raise exception 'A confirmed Turn allocation is immutable';
  end if;
  return new;
end $$;
create trigger freeze_turn_allocation before insert or update of workspace_allocation_id on pma_segments.turns
  for each row execute function pma_segments.freeze_turn_allocation();

create function pma_segments.register_turn_binding() returns trigger language plpgsql as $$
declare allocation uuid := (new.snapshot->>'physicalActivationId')::uuid;
  window_id uuid := (new.snapshot#>>'{assignment,sessionId}')::uuid;
  pinned uuid;
  target jsonb;
begin
  if allocation is null or window_id is null then raise exception 'Missing physical binding identity'; end if;
  select t.workspace_allocation_id,t.workspace_grant into pinned,target from pma_segments.turns t
    join pma_segments.sessions s on s.tenant_id=t.tenant_id and s.flow_id=t.session_id
    where t.id=new.run_id and t.tenant_id=new.tenant_id and s.id=window_id
      and t.lease_id=new.writer_id and t.state='running' and t.output_seal_id is null
      and t.workspace_grant->>'workspaceId'=new.snapshot#>>'{assignment,workspaceId}'
    for no key update of t;
  if not found or (pinned is not null and pinned<>allocation) then
    raise exception 'Turn cannot admit this physical workspace allocation';
  end if;
  if pinned is null then update pma_segments.turns set workspace_allocation_id=allocation where id=new.run_id; end if;
  new.pi_session_id:=window_id::text;
  new.revision:=nextval('public.session_control_change_version');
  new.snapshot:=new.snapshot-'toolDrivenRetention';
  if exists(select from public.workspace_runtimes r where r.tenant_id=new.tenant_id and r.workspace_runtime_id=allocation
    and r.workspace_id=(target->>'workspaceId')::uuid and r.sandbox_domain_id=new.sandbox_domain_id and not r.allocation_closed) then
    new.snapshot:=new.snapshot||'{"toolDrivenRetention":true}'::jsonb;
  elsif target->>'executionMode' is distinct from 'development_environment' or not exists(
    select from public.development_environments e where e.tenant_id=new.tenant_id and e.allocation_id=allocation
      and e.id=(target->>'developmentEnvironmentId')::uuid and e.workspace_id=(target->>'workspaceId')::uuid
      and not e.allocation_closed and not e.allocation_absent) then
    raise exception 'Physical allocation does not belong to the selected Turn environment';
  end if;
  return new;
end $$;
drop trigger sandbox_binding_control_change on public.sandbox_tool_bindings;
create trigger sandbox_binding_registered before insert on public.sandbox_tool_bindings
  for each row execute function pma_segments.register_turn_binding();
-- Retain the existing resource revocation and physical cleanup boundaries.
create trigger sandbox_binding_control_change before update or delete on public.sandbox_tool_bindings
  for each row execute function public.pi_cloud_binding_change();
