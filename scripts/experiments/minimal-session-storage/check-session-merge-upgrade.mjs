import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { ControlPlaneStore } from "../../../packages/control-plane/src/control-plane-store.ts";
import { insertHistoricalProject } from "../../../packages/database/test/fixtures/historical-project.ts";

export async function checkSessionMergeUpgrade({ c, db, identity, owner, migrate }) {
  const { tenantId, ownerUserId } = identity;
  const store = new ControlPlaneStore({ database: db, ...identity });
  const source = await insertHistoricalProject(db, { tenantId, name: "Original location" });
  const target = await insertHistoricalProject(db, { tenantId, name: "Current location" });
  const { sessionId, modelProfileId, createdAt } = await store.createSession(
    source.projectId,
    source.workspaceId,
    "Retained title",
    "elastic",
    { ownerUserId },
  );
  const flow = randomUUID();
  await c.query("insert into flows(tenant_id,flow_id) values($1,$2)", [tenantId, flow]);
  await c.query(
    `insert into sessions(tenant_id,id,flow_id,family_id,agent_name,owner_user_id,desired_model,desired_workspace)
     values($1,$2,$3,$2,'root',$4,jsonb_build_object('profileId',$5::text,'thinkingLevel','low'),
       jsonb_build_object('workspaceId',$6::text,'cwd','/workspace/src','tools','[]'::jsonb))`,
    [tenantId, sessionId, flow, ownerUserId, modelProfileId, target.workspaceId],
  );
  await c.query("update public.sessions set workspace_directory_missing=true where id=$1", [
    sessionId,
  ]);
  await c.query(
    `update public.supervisor_connections set expires_at=clock_timestamp()+interval '2 minutes'
     where worker_id=$1 and state='active'`,
    [owner],
  );
  assert.notEqual(migrate("undrained-v58"), "0");
  assert.equal((await c.query("select version from installation")).rows[0].version, 58);
  assert.equal(
    (
      await c.query(`select from pg_attribute where attrelid='public.workspaces'::regclass
    and attname='name' and not attisdropped`)
    ).rowCount,
    0,
    "A refused upgrade kept the old Workspace writer contract",
  );
  await c.query(
    `update public.supervisor_connections set state='expired',close_reason='heartbeat_timeout',closed_at=clock_timestamp()
     where worker_id=$1 and state='active'`,
    [owner],
  );
  assert.equal(migrate("drained-v58"), "0");

  const {
    rows: [schema],
  } = await c.query(`select
    (select relkind from pg_class where oid='pma_segments.sessions'::regclass) as base,
    (select relkind from pg_class where oid='public.sessions'::regclass) as projection,
    (select count(*)::int from pg_attribute where attrelid='pma_segments.sessions'::regclass
       and attnum>0 and not attisdropped) as session_columns,
    to_regclass('public.projects') as projects,
    exists(select from pg_attribute where attrelid='public.workspaces'::regclass
      and attname='project_id' and not attisdropped) as workspace_project_column`);
  assert.deepEqual(schema, {
    base: "r",
    projection: "v",
    session_columns: 28,
    projects: null,
    workspace_project_column: false,
  });
  const {
    rows: [header],
  } = await c.query(
    `select h.id,s.flow_id,s.owner_user_id,h.workspace_id,
    h.working_directory,h.title,h.created_at,h.desired_thinking_level,h.workspace_directory_missing
    from public.sessions h join pma_segments.sessions s using(tenant_id,id) where h.id=$1`,
    [sessionId],
  );
  assert.deepEqual(
    { ...header, created_at: header.created_at.toISOString() },
    {
      id: sessionId,
      flow_id: flow,
      owner_user_id: ownerUserId,
      workspace_id: target.workspaceId,
      working_directory: "/workspace/src",
      title: "Retained title",
      created_at: createdAt,
      desired_thinking_level: "low",
      workspace_directory_missing: false,
    },
  );
  const {
    rows: [workspace],
  } = await c.query(
    `select w.name,e.workspace_id,e.id
    from public.workspaces w join public.workspace_environment_versions e
      on e.tenant_id=w.tenant_id and e.workspace_id=w.id where w.id=$1`,
    [target.workspaceId],
  );
  assert.deepEqual(workspace, {
    name: target.name,
    workspace_id: target.workspaceId,
    id: target.environment.environmentVersionId,
  });
  console.log(
    JSON.stringify({
      sessionMergeUpgrade: {
        before: 58,
        after: 60,
        ...schema,
        preservedWorkspace: true,
        preservedFlow: true,
      },
    }),
  );
}
