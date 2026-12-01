import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";

export async function checkFinishedTakeover({
  api,
  pool,
  fake,
  session,
  startWorker,
  claimedInput,
  until,
  docker,
  action,
  afterFailure,
  afterEmptyCompact,
}) {
  const first = await startWorker(0);
  let previous;
  if (afterEmptyCompact) {
    const command = await api.compactConversation(
      session,
      "Keep the acceptance criteria",
      "empty:" + randomUUID(),
    );
    const prior = await until(
      "empty native maintenance Turn settled",
      async () =>
        (
          await pool.query(
            `select t.id,(select count(*)::int from pma_segments.messages m where m.run_id=t.id and m.entry_id is not null) entries,
        (select (b.content::jsonb->>'nativeSequence')::int from pma_segments.messages b where b.run_id=t.id and b.sealed_writer_id is not null) cutoff
       from pma_segments.turns t where t.idempotency_key=$1 and t.state='completed'`,
            [command.commandId],
          )
        ).rows[0],
      30000,
    );
    previous = prior.id;
    assert.equal(prior.entries, 0);
    assert(prior.cutoff > 0);
    assert.equal(fake.metrics().completed, 0);
  }
  if (afterFailure) {
    const rejected = await claimedInput(
      session,
      fake.prompt("prior_rejection"),
      "turn:" + randomUUID(),
    );
    previous = rejected.turnId;
    await until(
      "prior failed Turn settled",
      async () =>
        (await pool.query("select state from pma_segments.turns where id=$1", [rejected.turnId]))
          .rows[0]?.state === "failed",
      30000,
    );
  }
  const { turnId } = await claimedInput(
    session,
    fake.prompt("finish_takeover"),
    "turn:" + randomUUID(),
  );
  const terminal = await until(
    "A reached the normal finish after committing its answer",
    () => {
      const contents = docker([
        "exec",
        first,
        "sh",
        "-c",
        "if test -s /tmp/held-terminal.json; then cat /tmp/held-terminal.json; fi",
      ]);
      return contents && JSON.parse(contents);
    },
    30000,
  );
  assert.equal(terminal.turn, turnId);
  assert.equal(terminal.terminal, "turn.completed");
  assert.equal(fake.metrics().completed, 1);
  assert.equal(
    (
      await pool.query(
        "select from pg_attribute where attrelid='pma_segments.turns'::regclass and attname='history_head' and not attisdropped",
      )
    ).rowCount,
    0,
  );
  docker(["kill", first]);
  await pool.query(
    "update public.session_leases set valid_until=clock_timestamp() where lease_id=$1",
    [terminal.writer],
  );
  const seals = async () =>
    (
      await pool.query(
        `select content::jsonb as seal,source_offset from pma_segments.messages where run_id=$1 and sealed_writer_id is not null order by source_offset`,
        [turnId],
      )
    ).rows;
  await until(
    "A fault seal committed",
    async () => (await seals())[0]?.seal.outcome === "worker_lost",
  );
  assert.equal((await seals())[0].seal.nativeSequence, terminal.sequence);
  let followUp;
  if (action === "stop") await api.cancelTurn(session, turnId, "stop:" + randomUUID());
  if (action === "follow-up")
    followUp = await api.acceptTurn(
      session,
      fake.prompt("after_finish_takeover"),
      "mail:" + randomUUID(),
      undefined,
      undefined,
      "follow_up",
    );
  await startWorker(1);
  await until(
    "B published the terminal for the same Turn",
    async () => (await seals()).length === 2,
    30000,
  );
  const both = await seals();
  assert.deepEqual(
    both.map((r) => r.seal.outcome),
    ["worker_lost", action === "stop" ? "cancelled" : "completed"],
  );
  assert.equal(both[1].seal.fencingToken, both[0].seal.fencingToken + 1);
  await until(
    "control observer settled the effective terminal",
    async () =>
      (
        await pool.query(
          "select 1 from pma_segments.turns where id=$1 and output_sealed_at is not null and output_seal_id=$2",
          [turnId, both[1].seal.sealId],
        )
      ).rowCount === 1,
  );
  const {
    rows: [cache],
  } = await pool.query(
    `select pma_segments.segment_cache_version(t.tenant_id,t.id,t.state::text,t.output_seal_id,t.output_seal_offset) as version
    from pma_segments.turns t where t.id=$1`,
    [turnId],
  );
  assert.notEqual(
    cache.version,
    terminal.seal,
    "The lost Worker's finish cannot validate its cache",
  );
  assert.equal(cache.version, both[1].seal.sealId);
  const requests = action === "follow-up" ? 2 : 1;
  assert.equal(fake.metrics().completed, requests);
  if (followUp) {
    const {
      rows: [mail],
    } = await pool.query(
      "select state,turn_id from pma_segments.user_or_agent_messages where id=$1",
      [followUp.inputId],
    );
    assert.deepEqual(mail, { state: "placed", turn_id: turnId });
  }
  const {
    rows: [result],
  } = await pool.query(
    `select t.state,
    (select count(*)::int from pma_segments.messages where run_id=t.id and role='assistant') as answers,
    (select count(*)::int from pma_segments.session_terminal_events where run_id=t.id) as terminals
    from pma_segments.turns t where id=$1`,
    [turnId],
  );
  assert.deepEqual(result, {
    state: action === "stop" ? "cancelled" : "completed",
    answers: requests,
    terminals: 1,
  });
  const view = await api.getConversation(session);
  assert.equal(view.turns.filter((t) => t.turnId === turnId).length, 1);
  console.log(
    JSON.stringify({
      event: "finished_turn_takeover",
      action,
      afterFailure,
      ...(previous
        ? {
            emptyPredecessor: !!afterEmptyCompact,
            withoutPriorHead: true,
          }
        : {}),
      modelRequests: fake.metrics().completed,
      previousNativeSequence: terminal.sequence,
      finalNativeSequence: both[1].seal.nativeSequence,
      ...result,
    }),
  );
}
