-- The resource service owns image revisions. Preserve the actual environment of
-- live allocations, including old reservations which have not reached the provider.
create table resource_environment_versions (
  id uuid primary key default gen_random_uuid(),
  domain_id text not null references public.sandbox_domains(id),
  image_revision text not null, version_number integer not null check(version_number>0),
  unique(domain_id,image_revision), unique(domain_id,version_number), unique(domain_id,id)
);
create table resource_environment_defaults (
  domain_id text primary key, release_id uuid not null,
  foreign key(domain_id,release_id) references resource_environment_versions(domain_id,id)
);
create function publish_managed_environment(domain_name text,image text) returns void language plpgsql set search_path from current as $$
declare release uuid;
begin
  -- Publication is a management operation; serialize only this resource domain.
  perform from public.sandbox_domains where id=domain_name for no key update;
  if not found then raise exception 'Unknown sandbox domain'; end if;
  select id into release from resource_environment_versions where domain_id=domain_name and image_revision=image;
  if release is null then
    insert into resource_environment_versions(domain_id,image_revision,version_number)
      select domain_name,image,coalesce(max(version_number),0)+1 from resource_environment_versions where domain_id=domain_name
      returning id into release;
  end if;
  insert into resource_environment_defaults values(domain_name,release)
    on conflict(domain_id) do update set release_id=excluded.release_id
    where resource_environment_defaults.release_id<>excluded.release_id;
end $$;
alter table public.workspace_runtimes add column if not exists resource_environment jsonb;
update public.workspace_runtimes r set resource_environment = coalesce(r.creation_spec->'environment',(
  select jsonb_build_object('environmentVersionId',e.id,'versionNumber',e.version_number,'profileKey',e.profile_key,
    'profileVersion',e.profile_version,'imageRevision',e.image_revision,'specSha256',e.spec_sha256,
    'recipe',e.recipe,'recipeSha256',e.recipe_sha256)
  from turns t join public.environment_versions e on e.tenant_id=t.tenant_id and e.id=(t.workspace_grant->>'environmentVersionId')::uuid
  where t.id=r.turn_id and t.tenant_id=r.tenant_id))
where r.resource_environment is null and not r.allocation_closed
  and r.state in ('reserved','materializing','allocated','cleaning','unknown');
do $$begin
  if exists(select from public.workspace_runtimes where not allocation_closed and state in ('reserved','materializing','allocated','cleaning','unknown')
      and (resource_environment->>'environmentVersionId') is null) then
    raise exception 'Cannot identify the environment of a live allocation';
  end if;
end$$;
alter table turns disable trigger freeze_turn_settings;
update turns t set workspace_grant=t.workspace_grant||jsonb_build_object('sandboxDomainId',w.sandbox_domain_id)
 from public.workspaces w where t.workspace_grant is not null and not t.workspace_grant?'sandboxDomainId'
   and t.tenant_id=w.tenant_id and (t.workspace_grant->>'workspaceId')::uuid=w.id;
update sessions s set desired_workspace=s.desired_workspace||jsonb_build_object('sandboxDomainId',w.sandbox_domain_id)
 from public.workspaces w where s.desired_workspace is not null and not s.desired_workspace?'sandboxDomainId'
   and s.tenant_id=w.tenant_id and (s.desired_workspace->>'workspaceId')::uuid=w.id;
update turns set workspace_grant=workspace_grant-'environmentVersionId' where workspace_grant?'environmentVersionId';
alter table turns enable trigger freeze_turn_settings;
update sessions set desired_workspace=desired_workspace-'environmentVersionId' where desired_workspace?'environmentVersionId';

create or replace view public.workspace_execution_compute_grants as
 select t.tenant_id,s.id as session_id,t.id as turn_id,(t.workspace_grant->>'computeSessionId')::uuid as compute_session_id,
    coalesce((r.resource_environment->>'environmentVersionId')::uuid,d.environment_version_id) as environment_version_id
 from pma_segments.turns t join pma_segments.sessions s on s.tenant_id=t.tenant_id and s.flow_id=t.flow_id
 left join pma_segments.elastic_turn_uses u on u.tenant_id=t.tenant_id and u.turn_id=t.id
 left join public.workspace_runtimes r on r.tenant_id=t.tenant_id and r.workspace_runtime_id=u.allocation_id
 left join public.development_environments d on d.tenant_id=t.tenant_id and d.id=(t.workspace_grant->>'developmentEnvironmentId')::uuid
 where t.workspace_grant is not null;
create or replace function freeze_turn_settings() returns trigger language plpgsql set search_path from current as $$
begin
  if tg_op='INSERT' then
    select desired_model,desired_workspace-'environmentVersionId' into strict new.model_snapshot,new.workspace_grant
      from sessions where tenant_id=new.tenant_id and flow_id=new.flow_id for no key update;
    if new.model_snapshot is null then raise exception 'Session has no model selection'; end if;
  elsif (old.model_snapshot,old.workspace_grant) is distinct from (new.model_snapshot,new.workspace_grant) then
    raise exception 'Admitted Turn settings are immutable';
  end if;
  return new;
end $$;

create or replace function elastic_compute_held(t uuid,ws uuid,compute uuid,physical uuid) returns boolean
language sql stable set search_path from current as $$
 select exists(select from elastic_turn_uses u where u.tenant_id=t and u.workspace_id=ws and u.compute_session_id=compute
    and (u.allocation_id=physical or u.allocation_id is null) and (u.due_at is null or u.due_at>statement_timestamp()))
 or exists(select from turns a where a.tenant_id=t and a.workspace_grant->>'workspaceId'=ws::text
    and a.workspace_grant->>'computeSessionId'=compute::text and a.workspace_grant->>'executionMode'='elastic'
    and a.output_sealed_at is null and a.state not in ('completed','cancelled','failed','timed_out')
    and has_workspace_intent(t,a.flow_id,a.mailbox_position,(select topic from installation),
      (select m.source_partition from messages m where m.tenant_id=t and m.flow_id=a.flow_id
        and m.source_topic=(select topic from installation) and m.source_partition is not null limit 1),
      9223372036854775807))
$$;

create function protect_reserved_environment() returns trigger language plpgsql as $$
begin
 raise exception 'The environment of a reserved physical allocation is immutable';
end $$;
create trigger protect_reserved_environment before update of resource_environment on public.workspace_runtimes
 for each row when (new.resource_environment is distinct from old.resource_environment)
 execute function protect_reserved_environment();
