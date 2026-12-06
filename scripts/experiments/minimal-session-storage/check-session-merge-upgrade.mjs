import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { ControlPlaneStore } from "../../../packages/control-plane/src/control-plane-store.ts";
import { insertHistoricalProject } from "../../../packages/database/test/fixtures/historical-project.ts";
import { installationVersion } from "../../serving/independent-session/config.mjs";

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
    session_columns: 23,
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
        after: installationVersion,
        ...schema,
        preservedWorkspace: true,
        preservedFlow: true,
      },
    }),
  );
}

export async function checkSessionStateUpgrade({ c, identity, owner, migrate }) {
  const { tenantId, ownerUserId } = identity;
  const hidden = randomUUID(),
    fork = randomUUID();
  await c.query("insert into flows(tenant_id,flow_id) select $1,unnest($2::uuid[])", [
    tenantId,
    [hidden, fork],
  ]);
  await c.query(
    `insert into sessions(tenant_id,id,flow_id,family_id,agent_name,owner_user_id,title,pruned_at,state)
    values($1,$2,$2,$2,'root',$4,'Hidden original',now(),'cold'),
          ($1,$3,$3,$3,'root',$4,'Retained fork',null,'failed')`,
    [tenantId, hidden, fork, ownerUserId],
  );
  await c.query("insert into public.pi_sessions(tenant_id,id) select $1,unnest($2::text[])", [
    tenantId,
    [hidden, fork],
  ]);
  await c.query(
    `insert into messages(tenant_id,flow_id,conversation_id,entry_id,role,commit_seq,ordinal,content,
      source_topic,source_partition,source_offset) values($1,$2,1,1,'assistant',1,0,'{}','retained-source',0,16)`,
    [tenantId, hidden],
  );
  await c.query(
    `insert into flow_segments(tenant_id,destination_flow,segment_no,source_flow,conversation_id,first_entry,
    through_seq,through_position,through_ordinal,cut_topic,cut_partition,cut_offset)
    values($1,$2,1,$3,1,1,1,1,0,'retained-source',0,16)`,
    [tenantId, fork, hidden],
  );
  await c.query(
    "create role session_state_reader; grant select(title,row_version) on pma_session_reads.sessions to session_state_reader",
  );
  await c.query(
    "update public.supervisor_connections set expires_at=clock_timestamp()+interval '2 minutes' where worker_id=$1 and state='active'",
    [owner],
  );
  assert.notEqual(migrate("undrained-v60"), "0");
  assert.equal((await c.query("select version from installation")).rows[0].version, 60);
  await c.query(
    "update public.supervisor_connections set state='expired',close_reason='heartbeat_timeout',closed_at=clock_timestamp() where worker_id=$1 and state='active'",
    [owner],
  );
  assert.equal(migrate("drained-v60"), "0");
  assert.equal(
    (await c.query("select version from installation")).rows[0].version,
    installationVersion,
  );

  const {
    rows: [schema],
  } = await c.query(`select
    (select count(*)::int from pg_attribute where attrelid='pma_segments.sessions'::regclass and attnum>0 and not attisdropped) as stored,
    exists(select from pg_attribute where attrelid='pma_segments.sessions'::regclass
      and attname in ('state','updated_at','row_version','pruned_at') and not attisdropped) as retired_present,
    has_column_privilege('session_state_reader','pma_session_reads.sessions','title','select') as read_title`);
  assert.deepEqual(schema, { stored: 23, retired_present: false, read_title: true });
  const { rows } = await c.query(
    "select s.id,s.title,s.state,s.updated_at=s.last_active_at as activity from public.sessions s where tenant_id=$1",
    [tenantId],
  );
  assert.deepEqual(rows, [{ id: fork, title: "Retained fork", state: "cold", activity: true }]);
  assert.equal(
    (
      await c.query("select from public.pi_sessions where tenant_id=$1 and id=$2", [
        tenantId,
        hidden,
      ])
    ).rowCount,
    0,
  );
  assert.equal(
    (
      await c.query(
        `select from flow_segments g join messages m on m.tenant_id=g.tenant_id and m.flow_id=g.source_flow
           and (m.source_offset,m.ordinal)<=(g.cut_offset,g.through_ordinal)
         where g.tenant_id=$1 and g.destination_flow=$2 and g.source_flow=$3`,
        [tenantId, fork, hidden],
      )
    ).rowCount,
    1,
  );
  assert.equal(
    (await c.query("select from fork_gc where tenant_id=$1 and flow_id=$2", [tenantId, hidden]))
      .rowCount,
    1,
  );
  console.log(
    "v60 upgrade removed four stored columns, retired hidden registration and preserved the Fork pin and reader grant.",
  );
}

export async function checkParentCallIdUpgrade({ c, identity, owner, migrate }) {
  const { tenantId, ownerUserId } = identity;
  const parent = randomUUID(),
    child = randomUUID(),
    callId = "call_founding_delegation";
  await c.query("insert into flows(tenant_id,flow_id) select $1,unnest($2::uuid[])", [
    tenantId,
    [parent, child],
  ]);
  await c.query(
    `insert into sessions(tenant_id,id,flow_id,family_id,agent_name,owner_user_id)
    values($1,$2,$2,$2,'root',$3)`,
    [tenantId, parent, ownerUserId],
  );
  const body = {
    model: [{ role: "assistant", content: [{ type: "toolCall", name: "subagent", id: callId }] }],
  };
  await c.query(
    `insert into messages(tenant_id,flow_id,conversation_id,entry_id,role,commit_seq,ordinal,content,
    source_topic,source_partition,source_offset) values($1,$2,1,12,'assistant',5,0,$3,'retained-source',0,16)`,
    [tenantId, parent, JSON.stringify(body)],
  );
  await c.query(
    `insert into sessions(tenant_id,id,flow_id,family_id,parent_session_id,agent_name,owner_user_id,
    parent_call_flow_id,parent_call_entry,parent_call_seq,parent_call_block,parent_call_id,context_mode)
    values($1,$2,$2,$3,$3,'child',$4,$3,12,5,1,$5,'fresh')`,
    [tenantId, child, parent, ownerUserId, callId],
  );
  await c.query(
    "create role delegation_position_reader; grant select(parent_call_block,parent_call_id) on flow_session_tips to delegation_position_reader",
  );
  await c.query(
    "update public.supervisor_connections set expires_at=clock_timestamp()+interval '2 minutes' where worker_id=$1 and state='active'",
    [owner],
  );
  assert.notEqual(migrate("undrained-v61"), "0");
  assert.equal((await c.query("select version from installation")).rows[0].version, 61);
  await c.query(
    "update public.supervisor_connections set state='expired',close_reason='heartbeat_timeout',closed_at=clock_timestamp() where worker_id=$1 and state='active'",
    [owner],
  );
  assert.equal(migrate("drained-v61"), "0");
  assert.equal(
    (await c.query("select version from installation")).rows[0].version,
    installationVersion,
  );
  const {
    rows: [position],
  } = await c.query(
    `select s.parent_call_flow_id flow,s.parent_call_entry entry,
    s.parent_call_seq seq,s.parent_call_block block,
    m.content::jsonb#>>array['model','0','content',(s.parent_call_block-1)::text,'id'] call_id
    from sessions s join messages m on m.tenant_id=s.tenant_id and m.flow_id=s.parent_call_flow_id
      and m.conversation_id=1 and m.entry_id=s.parent_call_entry where s.tenant_id=$1 and s.id=$2`,
    [tenantId, child],
  );
  assert.deepEqual(position, { flow: parent, entry: "12", seq: "5", block: "1", call_id: callId });
  const {
    rows: [schema],
  } =
    await c.query(`select count(*) filter(where attrelid='pma_segments.sessions'::regclass)::int stored,
    count(*) filter(where attname='parent_call_id')::int retired,
    has_column_privilege('delegation_position_reader','pma_segments.flow_session_tips','parent_call_block','select') position_readable
    from pg_attribute where attrelid in ('pma_segments.sessions'::regclass,'pma_segments.flow_session_tips'::regclass)
      and attnum>0 and not attisdropped`);
  assert.deepEqual(schema, { stored: 23, retired: 0, position_readable: true });
  console.log(
    "v61 upgrade preserved the exact founding call and column grant with 23 stored Session columns.",
  );
}
