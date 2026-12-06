const quote = (name) => '"' + name.replaceAll('"', '""') + '"';
const tableName = ({ ns, tab }) => quote(ns) + "." + quote(tab);

/** Workspace IDs already own bytes and execution placement. Convert the
 * former Project references to that identity after native allocations drain. */
export async function retireProjects(c) {
  await c.query(`lock table public.projects,public.workspaces,public.environment_versions,
    public.workspace_runtimes,public.development_environments,public.workspace_terminal_sessions
    in access exclusive mode;
    do $$ begin
      if exists(select from public.workspace_runtimes where state<>'released')
        or exists(select from public.workspace_terminal_sessions where state<>'released')
        or exists(select from public.development_environments
          where state<>'released' and not (allocation_closed and allocation_absent))
      then raise exception 'Confirm native allocation retirement before changing Workspace wire identity'; end if;
      if exists(select from public.workspaces group by tenant_id,project_id having count(*)<>1)
        or exists(select from public.projects p where not exists(
          select from public.workspaces w where w.tenant_id=p.tenant_id and w.project_id=p.id))
      then raise exception 'Resolve the old Project to one Workspace before removing Project identity'; end if;
    end $$;
    create temporary table workspace_project_map on commit drop as
      select tenant_id,project_id,id workspace_id from public.workspaces;
    create unique index workspace_project_map_key on workspace_project_map(tenant_id,project_id);
  `);
  const { rows: dependencies } = await c.query(`select n.nspname ns,r.relname tab,k.conname name,
     pg_get_constraintdef(k.oid) ddl,k.confrelid='public.projects'::regclass project
    from pg_constraint k join pg_class r on r.oid=k.conrelid join pg_namespace n on n.oid=r.relnamespace
    where k.contype='f' and (k.confrelid='public.projects'::regclass or
      (k.confrelid='public.environment_versions'::regclass and pg_get_constraintdef(k.oid) like '%project_id%'))
    order by n.nspname,r.relname,k.conname`);
  for (const dep of dependencies)
    await c.query(`alter table ${tableName(dep)} drop constraint ${quote(dep.name)}`);
  for (const table of new Set(dependencies.map(tableName))) {
    if (table === '"public"."workspaces"') continue;
    await c.query(`update ${table} r set project_id=m.workspace_id from workspace_project_map m
       where m.tenant_id=r.tenant_id and m.project_id=r.project_id`);
  }
  for (const dep of dependencies) {
    if (dep.tab === "workspaces") continue;
    const constraint = dep.project
      ? dep.ddl.replace(/REFERENCES (?:public\.)?projects\(/, "REFERENCES public.workspaces(")
      : dep.ddl;
    await c.query(`alter table ${tableName(dep)} add constraint ${quote(dep.name)} ${constraint}`);
  }
  const { rows: columns } = await c.query(`select attname name from pg_attribute
    where attrelid='public.environment_versions'::regclass and attnum>0 and not attisdropped
    order by attnum`);
  const fields = columns.map(({ name }) =>
    name === "project_id" ? "workspace_id as project_id" : quote(name),
  );
  await c.query(`alter table public.environment_versions rename column project_id to workspace_id;
    alter table public.environment_versions rename to workspace_environment_versions;
    create view public.environment_versions as select ${fields.join(",")} from public.workspace_environment_versions;`);
  for (const view of ["public.sessions", "public.active_execution_scopes"]) {
    const {
      rows: [{ ddl }],
    } = await c.query("select pg_get_viewdef($1::regclass,true) ddl", [view]);
    const body = ddl.replaceAll("w.project_id", "w.id").replaceAll("mount.project_id", "mount.id");
    await c.query(`create or replace view ${view} as ${body}`);
  }
  await c.query(
    "create or replace view pma_session_reads.sessions as select * from public.sessions",
  );
  // All current lookups can use Workspace identity. Historical migration
  // bodies still mention the prior column and are never called by this schema.
  const { rows: functions } = await c.query(`select pg_get_functiondef(p.oid) ddl
     from pg_proc p join pg_namespace n on n.oid=p.pronamespace
     where n.nspname='pma_segments' and p.prokind='f' and p.prosrc like '%w.project_id%'`);
  for (const { ddl } of functions) await c.query(ddl.replaceAll("w.project_id", "w.id"));
  await c.query(`alter table public.workspaces drop column project_id restrict;
    drop table public.projects restrict;
    create unique index workspace_live_name on public.workspaces(tenant_id,name) where deleted_at is null;`);
}
