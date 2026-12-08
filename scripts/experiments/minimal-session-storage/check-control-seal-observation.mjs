import { browserPosition } from "./check-stop-position.mjs";
import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";

// The lock belongs to this disposable installation. Block only control progress;
// keep the actual Worker, Projector, scheduler, API and Kafka source running.
export async function checkControlSealObservation({
  pool,
  startWorker,
  claimedInput,
  session,
  api,
  fake,
  until,
  pgFix,
  readBounds,
  partition,
}) {
  pool.on("error", () => {}); // The fixture deliberately terminates all PG sockets.
  const probe = await pool.connect();
  let failure;
  probe.on("error", (error) => {
    failure = error;
  });
  const old = await readBounds();
  await pool.query(`create function pma_segments.check_seal_durability() returns trigger language plpgsql as $$
    begin
      if (tg_table_name='messages' and current_setting('synchronous_commit')<>'off')
      or (tg_table_name='session_observation_positions' and current_setting('synchronous_commit')<>'on') then
        raise exception 'wrong durability on %',tg_table_name; end if;
      return new;
    end $$;
    create trigger verify_async_seal before insert on pma_segments.messages for each row when (new.role='pma.writer-seal' or new.role in ('assistant','toolResult','pi.native'))
    execute function pma_segments.check_seal_durability();
    create trigger verify_sync_control before insert or update on pma_segments.session_observation_positions for each row execute function pma_segments.check_seal_durability()`);
  await startWorker(0);
  const inspect = async (id) =>
    (
      await pool.query(
        `select t.state,t.stop_request is not null as stopped,t.lease_id as writer,
    b.content::jsonb->>'sealId' as seal,b.source_offset,l.released_at is not null as released,c.source_offset as through_offset
    from pma_segments.turns t join pma_segments.messages b on b.flow_id=t.flow_id and b.tenant_id=t.tenant_id and b.role='pma.writer-seal' and b.source_generation=t.fencing_token
    join public.session_leases l on l.tenant_id=b.tenant_id and l.pi_session_id=b.content::jsonb->>'sessionId' and l.fencing_token=b.source_generation
    join pma_segments.installation i on i.topic=b.source_topic
    left join pma_segments.session_observation_positions c on c.source_id=i.observer_cutover->>'sourceId'
      and c.partition=b.source_partition and c.tenant_id=b.tenant_id and c.session_id=l.pi_session_id::uuid where t.id=$1`,
        [id],
      )
    ).rows[0];
  let first;
  try {
    await probe.query("begin");
    await probe.query("lock table pma_segments.session_observer_partitions in exclusive mode");
    first = await claimedInput(session, fake.prompt("observe_control"), randomUUID());
    // Do not read the locked observer table on the history connection.
    await until(
      "logical seal while old lease remains open",
      async () =>
        (
          await pool.query(
            `select 1 from pma_segments.turns t
      join pma_segments.messages b on b.flow_id=t.flow_id and b.tenant_id=t.tenant_id and b.role='pma.writer-seal' and b.source_generation=t.fencing_token
      join public.session_leases l on l.lease_id=t.lease_id where t.id=$1 and t.state='running' and l.released_at is null`,
            [first.turnId],
          )
        ).rowCount,
    );
    const evidence = await pool.query(
      `select u.state,m.entry_id from pma_segments.user_or_agent_messages u
      join pma_segments.messages m on m.tenant_id=u.tenant_id and (pma_segments.message_history_metadata(m.content)->>'inputId')=u.id::text
      where u.turn_id=$1 and u.id=$2`,
      [first.turnId, first.inputId],
    );
    assert.equal(
      evidence.rows[0]?.state,
      "sending",
      "Projection advertised a speculative read receipt",
    );
    assert.notEqual((await api.getInputQueue(session)).latestRead?.inputId, first.inputId);
    await assert.rejects(api.stopSession(session, await browserPosition(api, session)));
    assert.equal(
      (
        await pool.query(
          "select stop_request is null as untouched from pma_segments.turns where id=$1",
          [first.turnId],
        )
      ).rows[0].untouched,
      true,
    );
    await until(
      "owner certifies the last seal",
      async () =>
        (await readBounds()).partitions.find((b) => b.partition === partition)?.throughSealOffset !=
        null,
    );
    await pgFix.crash();
    await pgFix.restart();
  } finally {
    if (!failure) await probe.query("rollback").catch(() => {});
    probe.release(failure);
  }
  const final = await until(
    "replay and independent settlement after PG restart",
    async () => {
      const row = await inspect(first.turnId);
      return (
        row?.state === "completed" &&
        row.released &&
        row.source_offset === row.through_offset &&
        row
      );
    },
    90000,
  );
  assert.equal((await api.getInputQueue(session)).latestRead?.inputId, first.inputId);
  const bounds = await readBounds();
  assert.notEqual(bounds.databaseStart, old.databaseStart);
  assert.equal(final.stopped, false);
  assert.equal(fake.metrics().completed, 1);
  // The synchronous settlement also makes the referenced Kafka projection
  // durable on this WAL history. A second crash must preserve both.
  await pgFix.crash();
  await pgFix.restart();
  assert.deepEqual(await inspect(first.turnId), final);
  console.log(
    JSON.stringify({
      event: "control.seal_observation",
      heldTurn: "running",
      lateStop: "refused",
      state: final.state,
      offset: final.source_offset,
      primaryRestarts: 2,
      modelRequests: 1,
    }),
  );
}

// Hold the real sealing INSERT on its own connection. Confirm input.placed
// arrives at the public API while that Turn is still running.
export async function checkLiveReadReceipt({
  pool,
  api,
  session,
  startWorker,
  claimedInput,
  fake,
  until,
}) {
  await startWorker(0);
  const live = new AbortController();
  let connected = false,
    streamError;
  const receipts = [];
  const subscribed = api
    .streamSession({
      sessionId: session,
      signal: live.signal,
      onStatus() {},
      onEvent() {},
      onSnapshot() {
        connected = true;
      },
      onObservedInput(p) {
        receipts.push(p.inputId);
      },
    })
    .catch((e) => {
      if (!live.signal.aborted) streamError = e;
    });
  const hold = await pool.connect();
  try {
    await hold.query(`create function pma_segments.hold_receipt_test_seal() returns trigger language plpgsql as $$
      begin perform pg_advisory_xact_lock(53204, 1); return new; end $$;
      create trigger hold_receipt_test_seal before insert on pma_segments.messages for each row
        when (new.role='pma.writer-seal') execute function pma_segments.hold_receipt_test_seal()`);
    await hold.query("select pg_advisory_lock(53204, 1)");
    await until("subscribed to idle Session", () => {
      if (streamError) throw streamError;
      return connected;
    });
    const input = await claimedInput(session, fake.prompt("live_receipt"), randomUUID());
    await until("input.placed arrives before the seal", () => {
      if (streamError) throw streamError;
      return receipts.includes(input.inputId);
    });
    assert.equal((await api.getInputQueue(session)).latestRead?.inputId, input.inputId);
    assert.equal(
      (
        await pool.query(
          "select from pma_segments.messages m join pma_segments.turns t on t.tenant_id=m.tenant_id and t.flow_id=m.flow_id and m.role='pma.writer-seal' and m.source_generation=t.fencing_token where t.id=$1",
          [input.turnId],
        )
      ).rowCount,
      0,
    );
    await hold.query("select pg_advisory_unlock(53204, 1)");
    await until(
      "control settles after unblocking the seal",
      async () =>
        (
          await pool.query("select from pma_segments.turns where id=$1 and state='completed'", [
            input.turnId,
          ])
        ).rowCount,
    );
    console.log(
      JSON.stringify({
        event: "session.input_read_before_seal",
        placements: receipts.filter((id) => id === input.inputId).length,
        modelRequests: fake.metrics().completed,
      }),
    );
  } finally {
    await hold.query("select pg_advisory_unlock_all()").finally(() => hold.release());
    live.abort();
    await subscribed;
  }
}

// A v33 cursor covered seals only. Upgrade two adopted inputs at the same
// position, keeping a reservation without native placement pending for recovery.
export async function checkReadReceiptUpgrade({ c, tenant, actor, topic, logical, turn, migrate }) {
  const source = topic + ".prior-receipts";
  const inputs = [randomUUID(), randomUUID(), randomUUID()];
  await c.query("insert into flows(tenant_id,flow_id) values($1,$2)", [tenant, logical]);
  await c.query(
    "insert into sessions(tenant_id,id,flow_id,family_id,agent_name,desired_model) values($1,$2,$2,$2,'root','{}')",
    [tenant, logical],
  );
  await c.query(
    "insert into turns(tenant_id,session_id,id,mailbox_position,idempotency_key,initial_input,state) values($1,$2,$3,1,$3,'upgrade','completed')",
    [tenant, logical, turn],
  );
  await c.query(
    `insert into user_or_agent_messages(tenant_id,session_id,turn_id,id,sender_id,source,mode,body,fingerprint,request_key,state)
    select $1,$2,$3,id,$4,'user','follow_up','upgrade','fixture',id::text,'sending' from unnest($5::uuid[]) as id`,
    [tenant, logical, turn, actor, inputs],
  );
  const accepted = inputs.slice(0, 2);
  for (const [i, id] of accepted.entries()) {
    await c.query(
      `insert into messages(tenant_id,pi_session_id,run_id,conversation_id,commit_seq,ordinal,entry_id,
      source_input_id,role,content,source_topic,source_partition,source_offset) values($1,$2,$3,1,7,$4,$5,$6,'user',$7,$8,0,12)`,
      [
        tenant,
        logical,
        turn,
        i,
        10 + i,
        id,
        JSON.stringify({
          id: 10 + i,
          kind: "pi.user",
          model: [{ role: "user", content: "upgrade" }],
        }),
        source,
      ],
    );
  }
  const writes = accepted.map((id, i) => ({
    ordinal: i,
    write: {
      type: "submission",
      value: { status: "placed", type: "input", requestId: id, id: 20 + i, entry: 10 + i },
    },
  }));
  await c.query(
    `insert into messages(tenant_id,pi_session_id,run_id,commit_seq,ordinal,role,content,source_topic,source_partition,source_offset)
    values($1,$2,$3,7,-1,'pi.native',$4,$5,0,12)`,
    [tenant, logical, turn, JSON.stringify({ writes }), source],
  );
  await c.query("insert into control_seal_positions values($1,0,15)", [source]);
  await migrate();
  const { rows } = await c.query(
    "select state,native_id::int from user_or_agent_messages where turn_id=$1 order by position",
    [turn],
  );
  assert.deepEqual(rows, [
    { state: "placed", native_id: 20 },
    { state: "placed", native_id: 21 },
    { state: "sending", native_id: null },
  ]);
  assert.equal(
    (await c.query("select through_offset from control_seal_positions where topic=$1", [source]))
      .rows[0].through_offset,
    "15",
  );
  console.log(JSON.stringify({ event: "session.receipt_upgrade", adopted: 2, stillReserved: 1 }));
}
