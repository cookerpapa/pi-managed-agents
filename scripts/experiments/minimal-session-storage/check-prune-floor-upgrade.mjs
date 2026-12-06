import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { ControlPlaneStore } from "../../../packages/control-plane/src/control-plane-store.ts";
import { insertHistoricalProject } from "../../../packages/database/test/fixtures/historical-project.ts";

// Seed the two physical v50 states left by the collector on a drained installation.
export async function checkPruneFloorUpgrade({ client: c, db, identity, owner, migrate }) {
  const t = identity.tenantId,
    product = new ControlPlaneStore({ database: db, ...identity });
  const project = await insertHistoricalProject(db, {
    tenantId: identity.tenantId,
    name: "Prune upgrade",
  });
  const samples = [];
  for (const retained of [true, false]) {
    const { sessionId: s } = await product.createSession(
      project.projectId,
      project.workspaceId,
      "Before upgrade",
      "elastic",
      { ownerUserId: identity.ownerUserId },
    );
    const dest = randomUUID(),
      op = randomUUID(),
      key = randomUUID();
    await c.query("insert into flows(tenant_id,flow_id) values($1,$2),($1,$3)", [t, s, dest]);
    await c.query(
      "insert into sessions(tenant_id,id,flow_id,family_id,agent_name,retired_flow_fence) values($1,$2,$3,$2,'root',8)",
      [t, s, dest],
    );
    const point = Buffer.from(
      JSON.stringify({
        version: 3,
        session: s,
        window: s,
        source: s,
        kind: "message",
        seq: "4",
        ordinal: 0,
      }),
    ).toString("base64url");
    await c.query(
      `insert into session_history_edits(tenant_id,requested_session_id,operation_key,session_id,old_flow_id,kind,new_flow_id,anchor_flow_id,anchor_lane,anchor_entry_id,through_seq)
      values($1,$2,$3,$2,$2,'prune',$4,$2,1,4,4)`,
      [t, s, key, dest],
    );
    await c.query(
      `insert into public.conversation_prune_operations(tenant_id,session_id,idempotency_key,request_sha256,anchor_position,pruned_turn_count,pruned_session_count)
      values($1,$2,$3,repeat('a',64),$4,0,0)`,
      [t, s, key, point],
    );
    if (retained)
      await c.query(
        `insert into messages(tenant_id,flow_id,role,content,source_topic,source_partition,source_offset)
      values($1,$2,'pma.history-prune',$3,'legacy-source',0,101)`,
        [
          t,
          s,
          JSON.stringify({
            operationId: op,
            sessionId: s,
            newFlow: dest,
            fencingToken: 8,
            sourceId: "legacy-log",
          }),
        ],
      );
    samples.push({ retained, s, dest, op, point });
  }
  // An already projected cut can also be between the two transactions at upgrade.
  const { sessionId: pending } = await product.createSession(
    project.projectId,
    project.workspaceId,
    "Pending cut",
    "elastic",
    { ownerUserId: identity.ownerUserId },
  );
  const address = {
    version: 3,
    session: pending,
    window: pending,
    source: pending,
    kind: "message",
    seq: "4",
    ordinal: 0,
  };
  const token = Buffer.from(JSON.stringify(address)).toString("base64url");
  await c.query("insert into flows(tenant_id,flow_id) values($1,$2)", [t, pending]);
  await c.query(
    `insert into sessions(tenant_id,id,flow_id,family_id,agent_name,desired_model) values($1,$2,$2,$2,'root','{"modelId":"upgrade"}')`,
    [t, pending],
  );
  await c.query(
    "insert into turns(id,tenant_id,flow_id,mailbox_position,state,settled_at) values($1,$2,$3,1,'completed',now())",
    [randomUUID(), t, pending],
  );
  await c.query(
    `insert into messages(tenant_id,flow_id,role,entry_id,conversation_id,commit_seq,ordinal,content,input_display,source_topic,source_partition,source_offset)
    values($1,$2,'user',3,1,3,0,'{}','{"initial":true,"position":1}','legacy-pending',0,3),
          ($1,$2,'assistant',4,1,4,0,'{"model":[{"stopReason":"stop"}]}',null,'legacy-pending',0,4)`,
    [t, pending],
  );
  await c.query(
    `insert into messages(tenant_id,flow_id,role,content,sealed_writer_id,source_topic,source_partition,source_offset)
    values($1,$2,'pma.writer-seal',$3,$4,'legacy-pending',0,5)`,
    [
      t,
      pending,
      JSON.stringify({
        sessionId: pending,
        fencingToken: 1,
        outcome: "completed",
        sealId: randomUUID(),
      }),
      randomUUID(),
    ],
  );
  await c.query(
    "insert into public.pi_sessions(tenant_id,id,lease_epoch) values($1,$2,1) on conflict(tenant_id,id) do update set lease_epoch=1",
    [t, pending],
  );
  const {
    rows: [ticket],
  } = await c.query("select * from reserve_history_prune($1,$2,$3,repeat('a',64),$4,$5)", [
    t,
    pending,
    randomUUID(),
    token,
    JSON.stringify(address),
  ]);
  await c.query(
    `insert into messages(tenant_id,flow_id,role,content,source_topic,source_partition,source_offset)
    values($1,$2,'pma.history-prune',$3,'legacy-pending',0,6)`,
    [
      t,
      pending,
      JSON.stringify({
        sessionId: pending,
        fencingToken: 2,
        newFlow: ticket.new_flow,
        sourceId: "legacy-log",
        operationId: ticket.operation_id,
      }),
    ],
  );
  await c.query("update history_prune_requests set published_at=now() where operation_id=$1", [
    ticket.operation_id,
  ]);
  await c.query(
    "update public.supervisor_connections set expires_at=clock_timestamp()+interval '2 minutes' where worker_id=$1 and state='active'",
    [owner],
  );
  assert.notEqual(await migrate("undrained-v50"), "0");
  await c.query("select retired_flow_fence from sessions limit 0");
  await c.query(
    "update public.supervisor_connections set state='expired',close_reason='heartbeat_timeout',closed_at=clock_timestamp() where worker_id=$1 and state='active'",
    [owner],
  );
  assert.equal(await migrate("drained-v50"), "0");
  assert.equal(
    (
      await c.query(
        "select from pg_attribute where attrelid='sessions'::regclass and attname='retired_flow_fence' and not attisdropped",
      )
    ).rowCount,
    0,
  );
  for (const { retained, s, dest, op, point } of samples) {
    const { rows } = await c.query(
      `select flow_id,source_offset,content::jsonb as fact,flow_prune_floor(tenant_id,$2,flow_id) as cutoff
      from messages where tenant_id=$1 and role='pma.history-prune' and content::jsonb->>'sessionId'=$2::uuid::text`,
      [t, s],
    );
    assert.equal(rows.length, 1);
    const [row] = rows;
    assert.equal(row.flow_id, dest);
    assert.equal(row.cutoff, "8");
    assert.equal(row.source_offset, retained ? "101" : null);
    if (retained) {
      assert.equal(row.fact.keepThrough, point);
      assert.equal(row.fact.operationId, op);
      assert.equal(row.fact.oldFlow, s);
    } else {
      assert.equal(row.fact.origin, "import");
      assert.equal(row.fact.operationId, undefined);
    }
  }
  const {
    rows: [moved],
  } = await c.query(
    "select flow_id,source_offset from messages where tenant_id=$1 and content::jsonb->>'operationId'=$2",
    [t, ticket.operation_id],
  );
  assert.equal(moved.flow_id, ticket.new_flow);
  assert.equal(moved.source_offset, "6");
  assert.equal(
    (await c.query("select flow_id from sessions where tenant_id=$1 and id=$2", [t, pending]))
      .rows[0].flow_id,
    pending,
  );
  await c.query("select observe_history_prune($1,$2,'legacy-log',0,6)", [t, ticket.operation_id]);
  assert.equal(
    (await c.query("select flow_id from sessions where tenant_id=$1 and id=$2", [t, pending]))
      .rows[0].flow_id,
    ticket.new_flow,
  );
  console.log("v50 projected cut kept its old position and completed once on the prepared Flow");
  console.log("v50 prune upgrade preserved surviving and collected fences on their writable Flows");
}
