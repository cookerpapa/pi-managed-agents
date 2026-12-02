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
      or (tg_table_name='control_seal_positions' and current_setting('synchronous_commit')<>'on') then
        raise exception 'wrong durability on %',tg_table_name; end if;
      return new;
    end $$;
    create trigger verify_async_seal before insert on pma_segments.messages for each row when (new.sealed_writer_id is not null or new.role in ('assistant','toolResult','pi.native'))
    execute function pma_segments.check_seal_durability();
    create trigger verify_sync_control before insert or update on pma_segments.control_seal_positions for each row execute function pma_segments.check_seal_durability()`);
  await startWorker(0);
  const inspect = async (id) =>
    (
      await pool.query(
        `select t.state,t.stop_request is not null as stopped,b.sealed_writer_id as writer,
    b.content::jsonb->>'sealId' as seal,b.source_offset,l.released_at is not null as released,c.through_offset
    from pma_segments.turns t join pma_segments.messages b on b.run_id=t.id and b.sealed_writer_id is not null
    join public.session_leases l on l.lease_id=b.sealed_writer_id
    left join pma_segments.control_seal_positions c on c.topic=b.source_topic and c.partition=b.source_partition where t.id=$1`,
        [id],
      )
    ).rows[0];
  let first;
  try {
    await probe.query("begin");
    await probe.query("lock table pma_segments.control_seal_positions in access exclusive mode");
    first = await claimedInput(session, fake.prompt("observe_control"), randomUUID());
    // Do not read the locked observer table on the history connection.
    await until(
      "logical seal while old lease remains open",
      async () =>
        (
          await pool.query(
            `select 1 from pma_segments.turns t
      join pma_segments.messages b on b.run_id=t.id and b.sealed_writer_id=t.lease_id
      join public.session_leases l on l.lease_id=t.lease_id where t.id=$1 and t.state='running' and l.released_at is null`,
            [first.turnId],
          )
        ).rowCount,
    );
    const evidence = await pool.query(
      `select u.state,m.entry_id from pma_segments.user_or_agent_messages u
      join pma_segments.messages m on m.run_id=u.turn_id and m.source_input_id=u.id::text
      where u.turn_id=$1 and u.id=$2`,
      [first.turnId, first.inputId],
    );
    assert.equal(
      evidence.rows[0]?.state,
      "sending",
      "Projection advertised a speculative read receipt",
    );
    assert.notEqual((await api.getInputQueue(session)).latestRead?.inputId, first.inputId);
    await assert.rejects(api.cancelTurn(session, first.turnId, randomUUID()));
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
