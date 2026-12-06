import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { ControlPlaneStore } from "../../../packages/control-plane/src/control-plane-store.ts";
import { insertHistoricalProject } from "../../../packages/database/test/fixtures/historical-project.ts";
import { installationVersion } from "../../serving/independent-session/config.mjs";
import {
  decodeFlowPosition,
  encodeFlowPosition,
  interruptedHistorySlot,
} from "@pi-cloud/runtime-core/flow-history-position";

export async function checkReviewedHistoryUpgrade({ client: c, db, identity, owner, migrate }) {
  const tenant = identity.tenantId,
    product = new ControlPlaneStore({ database: db, ...identity });
  const project = await insertHistoricalProject(db, {
    tenantId: identity.tenantId,
    name: "Field retirement",
  });
  const root = (
    await product.createSession(
      project.projectId,
      project.workspaceId,
      "Display title",
      "elastic",
      { ownerUserId: identity.ownerUserId },
    )
  ).sessionId;
  const fork = (
    await product.createSession(project.projectId, project.workspaceId, "Independent", "elastic", {
      ownerUserId: identity.ownerUserId,
    })
  ).sessionId;
  const child = randomUUID(),
    turn = randomUUID(),
    call = randomUUID(),
    mail = randomUUID();
  await c.query("insert into flows(tenant_id,flow_id) select $1,unnest($2::uuid[])", [
    tenant,
    [root, fork, child],
  ]);
  await c.query(
    `insert into sessions(tenant_id,id,flow_id,family_id,agent_name,title,desired_model)
   select $1,u,u,u,'root','shadow title','{"modelId":"fixture"}'::jsonb from unnest($2::uuid[]) u`,
    [tenant, [root, fork]],
  );
  await c.query(
    "insert into turns(id,tenant_id,flow_id,mailbox_position,state,settled_at) values($1,$2,$3,1,'completed',now())",
    [turn, tenant, root],
  );
  await c.query(
    `insert into sessions(tenant_id,id,flow_id,family_id,parent_session_id,agent_name,parent_turn_id,parent_call_entry,
   parent_call_seq,parent_call_block,parent_call_id,parent_input_entry,context_mode)
   values($1,$2,$2,$3,$3,'child',$4,7,11,2,$5,6,'branch')`,
    [tenant, child, root, turn, call],
  );
  const model = {
    model: [
      {
        role: "assistant",
        content: [
          { type: "text", text: "Dispatching" },
          { type: "toolCall", id: call, name: "subagent", arguments: { name: "child" } },
        ],
      },
    ],
  };
  await c.query(
    `insert into messages(tenant_id,flow_id,conversation_id,entry_id,role,commit_seq,ordinal,content,source_topic,source_partition,source_offset)
   values($1,$2,1,6,'user',10,0,'{}','old-source',0,100),
         ($1,$2,1,7,'assistant',11,0,$3,'old-source',0,101),
         ($1,$2,1,8,'user',11,1,'{}','old-source',0,101)`,
    [tenant, root, JSON.stringify(model)],
  );
  await c.query(
    `insert into flow_segments(tenant_id,destination_flow,segment_no,source_flow,conversation_id,first_entry,last_entry,through_seq,through_position)
   values($1,$2,1,$3,1,1,7,12,1)`,
    [tenant, fork, root],
  );
  const token = Buffer.from(
    JSON.stringify({
      version: 3,
      session: root,
      window: root,
      source: root,
      kind: "message",
      seq: "11",
      ordinal: 0,
    }),
  ).toString("base64url");
  await c.query(
    "update public.sessions set conversation_parent_session_id=$1,conversation_fork_position=$2 where id=$3",
    [root, token, fork],
  );
  await c.query(
    "insert into user_or_agent_messages(tenant_id,session_id,id,sender_id,source,mode,request_key,body,fingerprint) values($1,$2,$3,$2,'agent','follow_up','message','sample','sample')",
    [tenant, child, mail],
  );
  const receiptKey = randomUUID();
  await c.query(
    "insert into public.conversation_fork_operations(tenant_id,source_session_id,idempotency_key,request_sha256,child_session_id,source_turn_id,source_entry_id) values($1,$2,$3,repeat('a',64),$4,$5,'7')",
    [tenant, root, receiptKey, fork, turn],
  );
  await c.query(
    "insert into public.conversation_prune_operations(tenant_id,session_id,idempotency_key,request_sha256,anchor_turn_id,anchor_entry_id,pruned_turn_count,pruned_session_count) values($1,$2,$3,repeat('b',64),$4,'7',1,0)",
    [tenant, root, receiptKey, turn],
  );
  // The previous API has durably accepted a prune but its observer has not switched the window.
  await c.query(
    `update messages set input_display='{"initial":true,"position":1}' where tenant_id=$1 and flow_id=$2 and entry_id=6`,
    [tenant, root],
  );
  await c.query(
    `insert into messages(tenant_id,flow_id,conversation_id,entry_id,role,commit_seq,ordinal,content,source_topic,source_partition,source_offset)
    values($1,$2,1,9,'assistant',12,0,'{"model":[{"role":"assistant","stopReason":"stop"}]}','old-source',0,102)`,
    [tenant, root],
  );
  await c.query(
    "insert into messages(tenant_id,flow_id,role,content,sealed_writer_id,source_topic,source_partition,source_offset) values($1,$2,'pma.writer-seal',$3,$4,'old-source',0,103)",
    [
      tenant,
      root,
      JSON.stringify({
        sessionId: root,
        sealId: randomUUID(),
        nativeSequence: 12,
        fencingToken: 1,
        outcome: "completed",
      }),
      randomUUID(),
    ],
  );
  await c.query(
    "insert into public.pi_sessions(tenant_id,id,lease_epoch) values($1,$2,1) on conflict(tenant_id,id) do update set lease_epoch=1",
    [tenant, root],
  );
  const pointV3 = {
    version: 3,
    session: root,
    window: root,
    source: root,
    kind: "message",
    seq: "12",
    ordinal: 0,
  };
  const pendingKey = randomUUID(),
    anchorV3 = Buffer.from(JSON.stringify(pointV3)).toString("base64url");
  const {
    rows: [reserved],
  } = await c.query("select * from reserve_history_prune($1,$2,$3,repeat('c',64),$4,$5)", [
    tenant,
    root,
    pendingKey,
    anchorV3,
    JSON.stringify(pointV3),
  ]);
  await c.query("update history_prune_requests set published_at=now() where operation_id=$1", [
    reserved.operation_id,
  ]);
  await c.query(
    "insert into messages(tenant_id,flow_id,role,content,source_topic,source_partition,source_offset) values($1,$2,'pma.history-prune',$3,'old-source',0,104)",
    [
      tenant,
      reserved.new_flow,
      JSON.stringify({
        sessionId: root,
        operationId: reserved.operation_id,
        sourceId: "legacy-log",
        oldFlow: root,
        newFlow: reserved.new_flow,
        fencingToken: Number(reserved.generation),
        keepThrough: anchorV3,
      }),
    ],
  );
  const previousMail = (
    await c.query("select position from user_or_agent_messages where id=$1", [mail])
  ).rows[0].position;
  await c.query(
    "update public.supervisor_connections set expires_at=clock_timestamp()+interval '2 minutes' where worker_id=$1 and state='active'",
    [owner],
  );
  assert.notEqual(await migrate("undrained-v51"), "0");
  assert.equal((await c.query("select version from installation")).rows[0].version, 51);
  await c.query(
    "update public.supervisor_connections set state='expired',close_reason='heartbeat_timeout',closed_at=clock_timestamp() where worker_id=$1 and state='active'",
    [owner],
  );
  await c.query("update sessions set parent_call_id='wrong' where id=$1", [child]);
  assert.notEqual(await migrate("ambiguous-v51"), "0");
  assert.equal((await c.query("select version from installation")).rows[0].version, 51);
  await c.query("update sessions set parent_call_id=$1 where id=$2", [call, child]);
  assert.equal(await migrate("drained-v51"), "0");
  const columns = [
    [
      "public.sessions",
      [
        "conversation_parent_session_id",
        "conversation_fork_position",
        "conversation_fork_turn_id",
        "conversation_fork_entry_id",
      ],
    ],
    ["public.conversation_fork_operations", ["source_turn_id", "source_entry_id"]],
    ["public.conversation_prune_operations", ["anchor_turn_id", "anchor_entry_id"]],
    ["pma_segments.sessions", ["parent_turn_id", "title"]],
    ["flow_segments", ["last_entry"]],
    ["history_prune_requests", ["address"]],
    ["user_or_agent_messages", ["arrival_position"]],
  ];
  for (const [table, names] of columns)
    assert.deepEqual(
      (
        await c.query(
          "select attname from pg_attribute where attrelid=$1::regclass and attname=any($2::text[]) and attnum>0 and not attisdropped",
          [table, names],
        )
      ).rows,
      [],
    );
  assert.equal(
    (await c.query("select title from public.sessions where id=$1", [root])).rows[0].title,
    "Display title",
  );
  assert.equal(
    (await c.query("select parent_call_flow_id from sessions where id=$1", [child])).rows[0]
      .parent_call_flow_id,
    root,
  );
  assert.equal(
    (await c.query("select position from user_or_agent_messages where id=$1", [mail])).rows[0]
      .position,
    previousMail,
  );
  const {
    rows: [range],
  } = await c.query(
    "select entry_hi,cut_topic,cut_partition,cut_offset,through_ordinal from flow_segment_ranges where destination_flow=$1",
    [fork],
  );
  assert.deepEqual(range, {
    entry_hi: "7",
    cut_topic: "old-source",
    cut_partition: 0,
    cut_offset: "101",
    through_ordinal: 0,
  });
  async function point(slot) {
    const pos = encodeFlowPosition({
      version: 4,
      session: fork,
      window: fork,
      source: root,
      topic: "old-source",
      partition: 0,
      offset: "101",
      slot,
    });
    return (
      await c.query("select entry from visible_history_point($1,$2,$3)", [
        tenant,
        fork,
        JSON.stringify(decodeFlowPosition(pos, fork)),
      ])
    ).rows.map((r) => r.entry);
  }
  assert.deepEqual(await point(0), ["7"]);
  assert.deepEqual(await point(1), []);
  assert.deepEqual(await point(interruptedHistorySlot), []);
  const {
    rows: [receipts],
  } = await c.query(
    "select f.source_position,p.anchor_position,p.pruned_turn_count from public.conversation_fork_operations f join public.conversation_prune_operations p on p.tenant_id=f.tenant_id and p.session_id=f.source_session_id and p.idempotency_key=f.idempotency_key where f.tenant_id=$1 and f.idempotency_key=$2",
    [tenant, receiptKey],
  );
  assert.equal(receipts.source_position, receipts.anchor_position);
  assert.equal(decodeFlowPosition(receipts.source_position, root).offset, "101");
  assert.equal(receipts.pruned_turn_count, 1);
  await c.query("select observe_history_prune($1,$2,'legacy-log',0,104)", [
    tenant,
    reserved.operation_id,
  ]);
  assert.equal(
    (await c.query("select flow_id from sessions where tenant_id=$1 and id=$2", [tenant, root]))
      .rows[0].flow_id,
    reserved.new_flow,
  );
  assert.equal(
    (
      await c.query(
        "select count(*)::int n from public.conversation_prune_operations where tenant_id=$1 and session_id=$2 and idempotency_key=$3",
        [tenant, root, pendingKey],
      )
    ).rows[0].n,
    1,
  );
  // Drop the last window retaining the later slot. The manual peer still
  // pins slot 0. Both entries have exactly the same Kafka offset.
  await c.query("begin");
  try {
    await c.query("select * from detach_message_window($1,$2,null,null,1,null,'web',null)", [
      tenant,
      root,
    ]);
    await c.query("update fork_gc set not_before=now() where tenant_id=$1", [tenant]);
    await c.query("select set_config('pma.gc_floors',$1,true)", [
      JSON.stringify({ "legacy-log": { 0: "105" } }),
    ]);
    while ((await c.query("select collect_flow_batch($1) as more", [tenant])).rows[0].more) {}
    const { rows: kept } = await c.query(
      "select entry_id::int as id from messages where tenant_id=$1 and flow_id=$2 and source_topic='old-source' and source_offset=101 order by ordinal",
      [tenant, root],
    );
    assert.deepEqual(kept, [{ id: 7 }]);
    await c.query("commit");
  } catch (e) {
    await c.query("rollback");
    throw e;
  }
  console.log(
    "v51 upgrade: 13 columns retired; original source and within-record cutoff preserved",
  );
}

export async function checkPublicCounterUpgrade({ c, db, identity, owner, migrate }) {
  const product = new ControlPlaneStore({ database: db, ...identity });
  const project = await insertHistoricalProject(db, {
    tenantId: identity.tenantId,
    name: "Counters",
  });
  const { sessionId } = await product.createSession(
    project.projectId,
    project.workspaceId,
    "Before upgrade",
    "elastic",
    { ownerUserId: identity.ownerUserId },
  );
  await c.query("insert into flows(tenant_id,flow_id) values($1,$2)", [
    identity.tenantId,
    sessionId,
  ]);
  await c.query(
    "insert into sessions(tenant_id,id,flow_id,family_id,agent_name) values($1,$2,$2,$2,'root')",
    [identity.tenantId, sessionId],
  );
  await c.query(
    "update public.sessions set next_event_seq=100000,next_mailbox_position=777 where id=$1",
    [sessionId],
  );
  await c.query(
    "create role counter_upgrade_reader; grant select(title,next_event_seq) on pma_session_reads.sessions to counter_upgrade_reader",
  );
  await c.query(
    "update public.supervisor_connections set expires_at=clock_timestamp()+interval '2 minutes' where worker_id=$1 and state='active'",
    [owner],
  );
  assert.notEqual(await migrate("undrained-v52"), "0");
  assert.equal((await c.query("select version from installation")).rows[0].version, 52);
  await c.query(
    "update public.supervisor_connections set state='expired',close_reason='heartbeat_timeout',closed_at=clock_timestamp() where worker_id=$1 and state='active'",
    [owner],
  );
  assert.equal(await migrate("drained-v52"), "0");
  assert.deepEqual(
    (
      await c.query(
        `select title,has_column_privilege('counter_upgrade_reader','pma_session_reads.sessions','title','select') as readable,
    has_column_privilege('counter_upgrade_reader','pma_session_reads.sessions','state','select') as broader from public.sessions where id=$1`,
        [sessionId],
      )
    ).rows,
    [{ title: "Before upgrade", readable: true, broader: false }],
  );
}

export async function checkBindingTimeUpgrade({ c, db, identity, owner, migrate }) {
  const tenant = identity.tenantId;
  const product = new ControlPlaneStore({ database: db, ...identity });
  const { projectId, workspaceId } = await insertHistoricalProject(db, {
    tenantId: identity.tenantId,
    name: "Binding-time upgrade",
  });
  const { sessionId } = await product.createSession(
    projectId,
    workspaceId,
    "Retained opener",
    "elastic",
    { ownerUserId: identity.ownerUserId },
  );
  const turn = randomUUID(),
    pack = randomUUID(),
    version = randomUUID();
  await c.query("insert into flows(tenant_id,flow_id) values($1,$2)", [tenant, sessionId]);
  await c.query(
    `insert into sessions(tenant_id,id,flow_id,family_id,agent_name,desired_model,desired_workspace)
    values($1,$2,$2,$2,'root','{}',jsonb_build_object('workspaceId',$3::text,'executionMode','elastic','cwd','/workspace','computeSessionId',$3::text))`,
    [tenant, sessionId, workspaceId],
  );
  await c.query(
    "insert into turns(id,tenant_id,flow_id,mailbox_position,state) values($1,$2,$3,1,'queued')",
    [turn, tenant, sessionId],
  );
  assert(
    (
      await c.query("select workspace_grant->>'environmentVersionId' as v from turns where id=$1", [
        turn,
      ])
    ).rows[0].v,
  );
  await c.query(
    "insert into public.skill_packages(id,tenant_id,owner_user_id,name) values($1,$2,$3,'upgrade-skill')",
    [pack, tenant, identity.ownerUserId],
  );
  await c.query(
    `insert into public.skill_versions(id,tenant_id,package_id,digest,object_key,byte_length,label,description,compatibility,requirements,source)
    values($1,$2,$3,repeat('e',64),'fixture',10,'v1','Upgrade','','{}','{}')`,
    [version, tenant, pack],
  );
  await c.query(
    "insert into public.skill_installations(tenant_id,scope_kind,scope_id,package_id,version_id,enabled) values($1,'project',$2,$3,$4,true)",
    [tenant, projectId, pack, version],
  );
  await c.query(
    "update public.supervisor_connections set expires_at=clock_timestamp()+interval '2 minutes' where worker_id=$1 and state='active'",
    [owner],
  );
  assert.notEqual(await migrate("undrained-v53"), "0");
  assert.equal((await c.query("select version from installation")).rows[0].version, 53);
  await c.query(
    "update public.supervisor_connections set state='expired',close_reason='heartbeat_timeout',closed_at=clock_timestamp() where worker_id=$1 and state='active'",
    [owner],
  );
  assert.equal(await migrate("drained-v53"), "0");
  assert.deepEqual(
    (
      await c.query(
        "select workspace_grant->>'workspaceId' as workspace, workspace_grant?'environmentVersionId' as pinned from turns where id=$1",
        [turn],
      )
    ).rows,
    [{ workspace: workspaceId, pinned: false }],
  );
  assert.equal(
    (
      await c.query("select version_id from public.effective_session_skills($1,$2)", [
        tenant,
        sessionId,
      ])
    ).rows[0].version_id,
    version,
  );
  await c.query("update turns set state='cancelled',settled_at=now() where id=$1", [turn]);
}

export async function checkSessionIdentityColumnUpgrade({
  c,
  db,
  identity,
  owner,
  migrate,
  fromVersion,
}) {
  const column = fromVersion === 55 ? "agent_revision_id" : "pi_conversation_id";
  const product = new ControlPlaneStore({ database: db, ...identity });
  const { projectId, workspaceId } = await insertHistoricalProject(db, {
    tenantId: identity.tenantId,
    name: "Session identity column retirement",
  });
  const { sessionId } = await product.createSession(
    projectId,
    workspaceId,
    "Retained Session",
    "elastic",
    {
      ownerUserId: identity.ownerUserId,
    },
  );
  const { tenantId } = identity;
  const flowId = randomUUID();
  await c.query("insert into flows(tenant_id,flow_id) values($1,$2)", [tenantId, flowId]);
  await c.query(
    "insert into sessions(tenant_id,id,flow_id,family_id,agent_name) values($1,$2,$3,$2,'root')",
    [tenantId, sessionId, flowId],
  );

  const old = await c.query(`select ${column}::text as value from public.sessions where id=$1`, [
    sessionId,
  ]);
  if (fromVersion === 55) assert.match(old.rows[0].value, /^[0-9a-f-]{36}$/);
  else assert.equal(old.rows[0].value, "1");
  await c.query(
    `create role session_identity_reader; grant select(title,${column}) on pma_session_reads.sessions to session_identity_reader`,
  );
  await c.query(
    "update public.supervisor_connections set expires_at=clock_timestamp()+interval '2 minutes' where worker_id=$1 and state='active'",
    [owner],
  );
  assert.notEqual(await migrate(`undrained-v${fromVersion}`), "0");
  assert.equal((await c.query("select version from installation")).rows[0].version, fromVersion);
  await c.query(
    "update public.supervisor_connections set state='expired',close_reason='heartbeat_timeout',closed_at=clock_timestamp() where worker_id=$1 and state='active'",
    [owner],
  );
  assert.equal(await migrate(`drained-v${fromVersion}`), "0");

  const retained = await c.query(
    `select p.title, s.flow_id,
      has_column_privilege('session_identity_reader','pma_session_reads.sessions','title','select') as title_readable,
      has_column_privilege('session_identity_reader','pma_session_reads.sessions','state','select') as state_readable
     from public.sessions p join pma_segments.sessions s using(tenant_id,id) where p.tenant_id=$1 and p.id=$2`,
    [tenantId, sessionId],
  );
  assert.deepEqual(retained.rows, [
    { title: "Retained Session", flow_id: flowId, title_readable: true, state_readable: false },
  ]);
  console.log(
    `v${fromVersion} upgrade retired ${column} and preserved the Session, Flow and surviving view grants.`,
  );
}

export async function checkDedicatedIdentityUpgrade({ c, db, identity, owner, migrate }) {
  const { projectId, workspaceId } = await insertHistoricalProject(db, {
    tenantId: identity.tenantId,
    name: "Dedicated identity retirement",
  });
  const machine = randomUUID(),
    allocation = randomUUID();
  await c.query(
    `insert into public.development_environments(
      id, tenant_id, owner_user_id, project_id, workspace_id, sandbox_domain_id, allocation_id,
      generation, state, idempotency_key, request_sha256, profile_key, cpu_count, memory_mib, system_disk_gib
     ) select $1, w.tenant_id, $2, $3, w.id, w.sandbox_domain_id, $4, 2, 'requested', $1::uuid::text, repeat('d',64), 'starter', 1, 2048, 8
     from public.workspaces w where w.id=$5`,
    [machine, identity.ownerUserId, projectId, allocation, workspaceId],
  );
  await c.query(
    "update public.supervisor_connections set state='expired',close_reason='heartbeat_timeout',closed_at=clock_timestamp() where worker_id=$1 and state='active'",
    [owner],
  );
  assert.notEqual(await migrate("old-dedicated-generation-retained"), "0");
  assert.equal((await c.query("select version from installation")).rows[0].version, 57);
  assert.equal(
    (
      await c.query("select generation::int from public.development_environments where id=$1", [
        machine,
      ])
    ).rows[0].generation,
    2,
  );
  await c.query(
    `update public.development_environments set state='released',desired_state='released',intent_revision=intent_revision+1,
       allocation_closed=true,allocation_absent=true,released_at=now() where id=$1`,
    [machine],
  );
  assert.equal(await migrate("dedicated-generation-retired"), "0");
  assert.equal(
    (await c.query("select version from installation")).rows[0].version,
    installationVersion,
  );
  assert.equal(
    (
      await c.query("select allocation_id from public.development_environments where id=$1", [
        machine,
      ])
    ).rows[0].allocation_id,
    allocation,
  );
  await assert.rejects(
    c.query("select generation from public.development_environments"),
    /generation/,
  );
  await assert.rejects(
    c.query("update public.development_environments set allocation_id=$2 where id=$1", [
      machine,
      randomUUID(),
    ]),
    /Dedicated machine allocation identity cannot change/,
  );
  console.log("v57 upgrade preserved the released dedicated allocation and retired its generation");
}
