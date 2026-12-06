export const publicProjection = `
select s.id, s.tenant_id,
  (select w.project_id from public.workspaces w where w.tenant_id=s.tenant_id and w.id=pma_segments.session_display_workspace(s)) as project_id,
  pma_segments.session_display_workspace(s) as workspace_id,
  (s.desired_model->>'profileId')::uuid as desired_model_profile_id,
  s.state,s.row_version,s.created_at,s.updated_at,s.last_active_at,s.pruned_at,s.title,
  coalesce(s.desired_workspace->>'executionMode','elastic') as execution_mode,
  coalesce(s.desired_workspace->'tools','[]'::jsonb) as tool_capabilities,
  case when s.parent_session_id is null then 'conversation' else 'subagent' end as session_kind,
  coalesce(s.desired_workspace->>'cwd','/workspace') as working_directory,
  coalesce(s.desired_workspace->>'sandboxProfileKey','standard') as sandbox_profile_key,
  (s.desired_workspace->>'developmentEnvironmentId')::uuid as development_environment_id,
  s.owner_user_id as created_by_user_id,
  s.desired_model->>'thinkingLevel' as desired_thinking_level,
  s.desired_model->>'serviceTier' as desired_service_tier,
  s.id::text as pi_session_id,
  (s.desired_workspace->>'computeSessionId')::uuid as compute_session_id,
  s.workspace_directory_missing
from pma_segments.sessions s`;

export function workspaceSessionTargets(visibility = "s.pruned_at") {
  return `select s.id,s.tenant_id,(s.desired_workspace->>'workspaceId')::uuid as workspace_id,
    s.desired_workspace->>'cwd' as working_directory,
    s.desired_workspace->>'executionMode' as execution_mode,
    (s.desired_workspace->>'developmentEnvironmentId')::uuid as development_environment_id,
    (s.desired_workspace->>'computeSessionId')::uuid as compute_session_id,
    s.owner_user_id as created_by_user_id,
    case when s.parent_session_id is null then 'conversation' else 'subagent' end as session_kind,
    ${visibility} as pruned_at,s.id::text as pi_session_id,s.last_active_at
  from pma_segments.sessions s where s.desired_workspace->>'workspaceId' is not null`;
}

const quoted = (name) => '"' + name.replaceAll('"', '""') + '"';
const relation = (ns, name) => quoted(ns) + "." + quoted(name);

/** Move the product fields onto the existing logical Session identity. The
 * read projection retains computed API fields and never owns a Session row. */
export async function mergeSessions(c) {
  await c.query(`lock table public.sessions, pma_segments.sessions in access exclusive mode;
    do $$ begin
      if exists(select from public.sessions p where not exists(
        select from pma_segments.sessions s where s.tenant_id=p.tenant_id and s.id=p.id
      )) then raise exception 'Register the retained product Sessions before joining their storage'; end if;
      if exists(select from public.sessions p join pma_segments.sessions s using(tenant_id,id)
        where p.created_by_user_id is not null and s.owner_user_id is not null and p.created_by_user_id<>s.owner_user_id)
      then raise exception 'Resolve conflicting Session owners before joining their storage'; end if;
    end $$;
    alter table pma_segments.sessions
      add column title text not null default '新对话',
      add column state text not null default 'cold',
      add column row_version bigint not null default 1,
      add column created_at timestamptz not null default now(),
      add column updated_at timestamptz not null default now(),
      add column last_active_at timestamptz not null default now(),
      add column pruned_at timestamptz,
      add column workspace_directory_missing boolean not null default false,
      add unique(id);
    update pma_segments.sessions s set title=p.title,state=p.state,row_version=p.row_version,
      created_at=p.created_at,updated_at=p.updated_at,last_active_at=p.last_active_at,
      pruned_at=p.pruned_at,workspace_directory_missing=(p.workspace_directory_missing
        and s.desired_workspace->>'workspaceId'=p.workspace_id::text
        and s.desired_workspace->>'cwd'=p.working_directory) is true,
      owner_user_id=coalesce(s.owner_user_id,p.created_by_user_id)
    from public.sessions p where p.tenant_id=s.tenant_id and p.id=s.id;
    alter table pma_segments.sessions add foreign key(tenant_id,owner_user_id)
      references public.users(tenant_id,id);
    create index sessions_visible_activity_page on pma_segments.sessions(tenant_id,last_active_at desc,id desc)
     where parent_session_id is null and pruned_at is null;
    -- Mailbox and child changes now travel over the independent Session
    -- stream. These writers produced only the old family control Outbox.
    drop trigger input_queue_session_change on public.sessions;
    drop trigger subagent_session_deleted on public.sessions;
    drop function public.pi_cloud_input_queue_session_change() restrict;
    drop function public.pi_cloud_subagent_session_deleted() restrict;
    create schema pma_session_merge;
    alter table public.sessions set schema pma_session_merge;
    create function pma_segments.session_display_workspace(s pma_segments.sessions) returns uuid
    language sql stable set search_path=pg_catalog,public as $$
      select coalesce((s.desired_workspace->>'workspaceId')::uuid,
        (with recursive ancestors as (
          select p.id,p.parent_session_id,p.desired_workspace,array[s.id,p.id] visited
            from pma_segments.sessions p where p.tenant_id=s.tenant_id and p.id=s.parent_session_id
          union all
          select p.id,p.parent_session_id,p.desired_workspace,a.visited||p.id
            from ancestors a join pma_segments.sessions p
              on p.tenant_id=s.tenant_id and p.id=a.parent_session_id
            where a.desired_workspace->>'workspaceId' is null and not p.id=any(a.visited)
        ) select (a.desired_workspace->>'workspaceId')::uuid from ancestors a
          where a.desired_workspace->>'workspaceId' is not null))
    $$;
    create view public.sessions as ${publicProjection};
  `);
  // The old metadata row had product FKs into it. Rebind every FK to the
  // same tenant and Session IDs on the sole base table before removing it.
  const { rows: constraints } =
    await c.query(`select n.nspname ns,r.relname tab,k.conname name,pg_get_constraintdef(k.oid) ddl
    from pg_constraint k join pg_class r on r.oid=k.conrelid join pg_namespace n on n.oid=r.relnamespace
    where k.contype='f' and k.confrelid='pma_session_merge.sessions'::regclass order by n.nspname,r.relname,k.conname`);
  for (const { ns, tab, name, ddl } of constraints) {
    const table = relation(ns, tab);
    await c.query(`alter table ${table} drop constraint ${quoted(name)},
      add constraint ${quoted(name)} ${ddl.replace("REFERENCES pma_session_merge.sessions", "REFERENCES pma_segments.sessions")}`);
  }
  const { rows: views } =
    await c.query(`select distinct n.nspname ns,r.relname name,pg_get_viewdef(r.oid,true) ddl
    from pg_depend d join pg_rewrite rw on rw.oid=d.objid and d.classid='pg_rewrite'::regclass
    join pg_class r on r.oid=rw.ev_class join pg_namespace n on n.oid=r.relnamespace
    where d.refobjid='pma_session_merge.sessions'::regclass order by n.nspname,r.relname`);
  for (const { ns, name, ddl } of views) {
    await c.query(
      `create or replace view ${relation(ns, name)} as ${ddl.replaceAll("pma_session_merge.sessions", "public.sessions")}`,
    );
  }
  await c.query(
    `create or replace view public.session_workspace_targets as ${workspaceSessionTargets()}`,
  );
  const { rows: triggers } = await c.query(`select pg_get_triggerdef(oid) ddl from pg_trigger
     where tgrelid='pma_session_merge.sessions'::regclass and not tgisinternal order by tgname`);
  for (const { ddl } of triggers)
    await c.query(ddl.replace(" ON pma_session_merge.sessions ", " ON pma_segments.sessions "));
  await c.query(
    "drop table pma_session_merge.sessions restrict; drop schema pma_session_merge restrict",
  );
}
