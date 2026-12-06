alter table public.skill_installations drop constraint skill_installations_scope_kind_check,
  add check(scope_kind in ('session','personal','tenant','project')),
  add column target_session uuid generated always as (case when scope_kind='session' then scope_id end) stored,
  add foreign key(tenant_id,target_session) references public.sessions(tenant_id,id) on delete cascade;
alter table public.directory_revisions drop constraint directory_revisions_scope_kind_check,
  add check(scope_kind in ('session','personal','tenant','project'));
create table session_directory_snapshots(
 tenant_id uuid not null references public.tenants(id) on delete cascade, digest text not null, contents jsonb not null, revision bigint not null default nextval('public.skill_installation_revision'), primary key(tenant_id,digest));
alter table sessions add column inherited_directory text,
 add foreign key (tenant_id,inherited_directory) references session_directory_snapshots(tenant_id,digest);

-- Existing project overrides keep their effect on current Sessions through cutover.
insert into public.skill_installations(tenant_id,package_id,version_id,scope_kind,scope_id,enabled)
 select s.tenant_id,i.package_id,i.version_id,'session',s.id,i.enabled from sessions s
 join public.sessions p using(tenant_id,id) left join public.workspaces w on w.tenant_id=s.tenant_id and w.id=(s.desired_workspace->>'workspaceId')::uuid
 join public.skill_installations i on i.tenant_id=s.tenant_id and i.scope_kind='project' and i.scope_id=coalesce(w.project_id,p.project_id)
 on conflict do nothing;
drop function public.session_selected_skills(uuid,uuid,uuid);
create function pma_segments.clear_session_directory() returns trigger language plpgsql as $$
begin
  delete from public.directory_revisions where tenant_id=old.tenant_id and scope_kind='session' and scope_id=old.id;
  return old;
end $$;
create trigger clear_session_directory after delete on public.sessions for each row execute function pma_segments.clear_session_directory();
create or replace function public.skill_directory_changed() returns trigger language plpgsql set search_path=public,pg_catalog as $$
begin
  if tg_op='DELETE' then
    if old.scope_kind<>'session' or exists(select from sessions where tenant_id=old.tenant_id and id=old.scope_id) then
      perform advance_directory(old.tenant_id,'skill',old.scope_kind,old.scope_id);
    end if;
  else perform advance_directory(new.tenant_id,'skill',new.scope_kind,new.scope_id);end if;
  return null;
end $$;
create function public.user_skill_defaults(t uuid,actor uuid)
returns table(package_id uuid,version_id uuid,revision bigint,enabled boolean) language sql stable as $$
  select distinct on(i.package_id) i.package_id,i.version_id,i.revision,i.enabled from public.skill_installations i
  where i.tenant_id=t and ((i.scope_kind='personal' and i.scope_id=actor) or (i.scope_kind='tenant' and i.scope_id=t))
  order by i.package_id,(i.scope_kind='personal') desc
$$;
create function public.effective_session_skills(t uuid,sid uuid)
returns table(package_id uuid,version_id uuid,revision bigint,local_installation boolean)
language sql stable as $$
 with owner as (select s.id,p.created_by_user_id as actor,s.inherited_directory as digest,d.contents,d.revision
   from pma_segments.sessions s join public.sessions p using(tenant_id,id)
   left join pma_segments.session_directory_snapshots d on d.tenant_id=s.tenant_id and d.digest=s.inherited_directory
   where s.tenant_id=t and s.id=sid), defaults as (
   select u.* from owner o cross join lateral public.user_skill_defaults(t,o.actor) u), choices as (
   select i.package_id,i.version_id,i.revision,i.enabled,0 as priority from owner o join public.skill_installations i
     on i.tenant_id=t and i.scope_kind='session' and i.scope_id=o.id
   union all select v.package_id,v.id,o.revision,true,1 from owner o
     cross join lateral jsonb_array_elements_text(o.contents->'skills') x
     join public.skill_versions v on v.tenant_id=t and v.id=x.value::uuid
     left join defaults u on u.package_id=v.package_id
     where u.revision::text is not distinct from (o.contents->'defaults'->>v.package_id::text)
   union all select u.package_id,u.version_id,u.revision,u.enabled,2 from owner o cross join defaults u
     where o.digest is null or u.revision::text is distinct from (o.contents->'defaults'->>u.package_id::text))
 select package_id,version_id,revision,priority=0 from
   (select distinct on(package_id) * from choices order by package_id,priority) chosen where enabled
$$;

-- A snapshot can refer to a grant. Its issuer, user visibility and delegation
-- permission are checked against the live connection each time it is used.
create function public.session_mcp_rights(t uuid,sid uuid)
returns table(connection_id uuid,grantor uuid) language sql stable as $$
 select c.id,case when direct.delegate then sid else inherited.session_id end
 from pma_segments.sessions s join public.sessions p using(tenant_id,id)
 join public.mcp_connections c on c.tenant_id=s.tenant_id and (c.owner_user_id=p.created_by_user_id or c.visibility='organization')
 left join public.mcp_session_grants direct on direct.tenant_id=t and direct.connection_id=c.id and direct.session_id=sid
 left join pma_segments.session_directory_snapshots d on d.tenant_id=t and d.digest=s.inherited_directory
 left join lateral (select g.session_id from jsonb_to_recordset(d.contents->'mcp') x(id uuid,grantor uuid)
    join public.mcp_session_grants g on g.tenant_id=t and g.connection_id=x.id and g.session_id=x.grantor and g.delegate
    where x.id=c.id and c.restrict_sessions limit 1) inherited on true
 where s.tenant_id=t and s.id=sid and p.pruned_at is null and p.created_by_user_id is not null
   and ((not c.restrict_sessions and s.parent_session_id is null) or direct.session_id is not null or inherited.session_id is not null)
$$;
