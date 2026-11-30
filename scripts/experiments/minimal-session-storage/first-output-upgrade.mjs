import assert from "node:assert/strict";
export async function verifyFirstOutputUpgrade({
  c,
  role,
  docker,
  owner,
  logical,
  first,
  tenant,
  oldTopic,
  hadStartRows,
}) {
  await c.query("insert into flows(tenant_id,flow_id) values($1,$2)", [tenant, logical]);
  await c.query(
    "insert into sessions(tenant_id,id,flow_id,family_id,agent_name,desired_model) values($1,$2,$2,$2,'root','{}')",
    [tenant, logical],
  );
  await c.query(
    "insert into turns(id,tenant_id,session_id,mailbox_position,idempotency_key,initial_input,state) values($1,$2,$3,1,$1,'upgrade','completed')",
    [first, tenant, logical],
  );
  if (hadStartRows)
    await c.query(
      `insert into messages(tenant_id,pi_session_id,run_id,role,content,opening_writer_id,source_topic,source_partition,source_offset)
    values($1,$2,$3,'pma.writer-start',$4,$5,$6,0,10)`,
      [
        tenant,
        logical,
        first,
        JSON.stringify({ sessionId: logical, fencingToken: 1 }),
        owner,
        oldTopic,
      ],
    );
  await c.query(
    `insert into messages(tenant_id,pi_session_id,run_id,conversation_id,commit_seq,ordinal,entry_id,role,content,source_topic,source_partition,source_offset)
    values($1,$2,$3,1,1,0,1,'assistant','{"sample":"original"}',$4,0,11)`,
    [tenant, logical, first, oldTopic],
  );
  if (!hadStartRows)
    await c.query(
      "update messages set source_session_id=$1,source_generation=1,source_writer_id=$2,source_first_offset=11 where run_id=$3",
      [logical, owner, first],
    );
  await c.query(
    `insert into messages(tenant_id,pi_session_id,run_id,role,content,sealed_writer_id,source_topic,source_partition,source_offset)
    values($1,$2,$3,'pma.writer-seal',$4,$5,$6,0,12)`,
    [
      tenant,
      logical,
      first,
      JSON.stringify({ sessionId: logical, fencingToken: 1, outcome: "completed" }),
      owner,
      oldTopic,
    ],
  );
  const deny = role("old-source-guard", "migrate", { PI_CLOUD_SEGMENT_TOPIC: oldTopic }, []);
  assert.notEqual(docker(["wait", deny]).trim(), "0");
  await c.query(
    "update public.supervisor_connections set expires_at=clock_timestamp()+interval '2 minutes' where worker_id=$1 and state='active'",
    [owner],
  );
  const active = role("active-source-guard", "migrate", {}, []);
  assert.notEqual(docker(["wait", active]).trim(), "0");
  await c.query(
    "update public.supervisor_connections set state='expired',close_reason='heartbeat_timeout',closed_at=clock_timestamp() where worker_id=$1",
    [owner],
  );
  const target = role("first-output-upgrade", "migrate", {}, []);
  assert.equal(docker(["wait", target]).trim(), "0");
  const sample = (
    await c.query(
      "select role,source_offset,source_generation,source_writer_id from messages where run_id=$1 order by source_offset",
      [first],
    )
  ).rows;
  assert.deepEqual(sample, [
    { role: "assistant", source_offset: "11", source_generation: "1", source_writer_id: owner },
    {
      role: "pma.writer-seal",
      source_offset: "12",
      source_generation: null,
      source_writer_id: null,
    },
  ]);
  // Collecting a physical Flow may touch history from both topics in one
  // DELETE. Its retained source evidence belongs to the installed source.
  await c.query("begin");
  try {
    const {
      rows: [{ topic }],
    } = await c.query("select topic from installation");
    await c.query(
      `insert into session_history_edits(tenant_id,requested_session_id,operation_key,session_id,old_flow_id,kind)
      values($1,$2,'gc-proof',$2,$2,'delete')`,
      [tenant, logical],
    );
    await c.query(
      `insert into messages(tenant_id,pi_session_id,run_id,conversation_id,commit_seq,ordinal,entry_id,role,content,source_topic,source_partition,source_offset)
      values($1,$2,$3,1,2,0,2,'assistant','{}',$4,0,4)`,
      [tenant, logical, first, topic],
    );
    await c.query("delete from messages where run_id=$1", [first]);
    assert.deepEqual(
      (
        await c.query(
          "select removed_topic,removed_through from session_history_edits where operation_key='gc-proof'",
        )
      ).rows,
      [{ removed_topic: topic, removed_through: "4" }],
    );
  } finally {
    await c.query("rollback");
  }
  console.log(JSON.stringify({ event: "session.first_output_upgrade", retained: sample.length }));
}
