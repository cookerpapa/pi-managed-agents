import { browserPosition } from "./check-stop-position.mjs";
import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";

// This fixture follows one Flow on the current Session log. Bound the evidence
// by the preceding Turn's seal and by this Turn's seal once it settles.
const withinTurn = `m.tenant_id=t.tenant_id and m.flow_id=t.flow_id
  and m.source_topic=(select topic from pma_segments.installation)
  and m.source_offset>coalesce((select max(p.output_seal_offset) from pma_segments.turns p
    where p.tenant_id=t.tenant_id and p.flow_id=t.flow_id and p.mailbox_position<t.mailbox_position),-1)
  and (t.output_seal_offset is null or m.source_offset<=t.output_seal_offset)`;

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
            `select t.id,(select count(*)::int from pma_segments.messages m where ${withinTurn} and m.entry_id is not null) entries,
        (select (m.content::jsonb->>'nativeSequence')::int from pma_segments.messages m
          where ${withinTurn} and m.role='pma.writer-seal' and m.content::jsonb->>'sealId'=t.output_seal_id::text) cutoff
       from pma_segments.turns t where exists(select from pma_segments.user_or_agent_messages opener where opener.turn_id=t.id and opener.starts_turn and opener.id=$1) and t.state='completed'`,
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
  const { turnId, inputId } = await claimedInput(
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
        `select m.content::jsonb as seal,m.source_offset from pma_segments.turns t
          join pma_segments.messages m on ${withinTurn}
          where t.id=$1 and m.role='pma.writer-seal' order by m.source_offset`,
        [turnId],
      )
    ).rows;
  await until(
    "A fault seal committed",
    async () => (await seals())[0]?.seal.outcome === "worker_lost",
  );
  assert.equal((await seals())[0].seal.nativeSequence, terminal.sequence);
  let followUp;
  if (action === "stop") await api.stopSession(session, await browserPosition(api, session));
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
  if (followUp) {
    const late = await until(
      "late mail opens and finishes the next Turn",
      async () =>
        (
          await pool.query(
            "select m.turn_id from pma_segments.user_or_agent_messages m join pma_segments.turns t on t.id=m.turn_id where m.id=$1 and m.state='placed' and m.starts_turn and t.state='completed'",
            [followUp.inputId],
          )
        ).rows[0],
    );
    assert.notEqual(late.turn_id, turnId);
  }
  assert.equal(fake.metrics().completed, followUp ? 2 : 1);
  const {
    rows: [result],
  } = await pool.query(
    `select t.state,
    (select count(*)::int from pma_segments.messages m where ${withinTurn} and m.role='assistant') as answers,
    (select count(*)::int from pma_segments.messages m where ${withinTurn}
      and m.role='pma.writer-seal' and m.content::jsonb->>'sealId'=t.output_seal_id::text) as terminals
    from pma_segments.turns t where id=$1`,
    [turnId],
  );
  assert.deepEqual(result, {
    state: action === "stop" ? "cancelled" : "completed",
    answers: 1,
    terminals: 1,
  });
  const view = await api.getConversation(session);
  assert.equal(view.turns.filter((t) => t.openingInputId === inputId).length, 1);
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

export async function checkFollowupCut({
  api,
  pool,
  fake,
  session,
  startWorker,
  claimedInput,
  until,
  docker,
  cut,
}) {
  const first = await startWorker(0);
  const { turnId } = await claimedInput(
    session,
    fake.prompt("finish_takeover"),
    "turn:" + randomUUID(),
  );
  await until(
    "A at onYield",
    () =>
      docker([
        "exec",
        first,
        "sh",
        "-c",
        "test ! -s /tmp/before-yield || cat /tmp/before-yield",
      ]).trim() === turnId,
  );
  const msg = await api.acceptTurn(
    session,
    fake.prompt("after_finish_takeover"),
    "mail:" + randomUUID(),
    undefined,
    undefined,
    "follow_up",
  );
  docker(["exec", first, "touch", "/tmp/allow-yield"]);
  const at = await until("A stopped at the selected follow-up cut", () => {
    const data = docker([
      "exec",
      first,
      "sh",
      "-c",
      "test ! -s /tmp/followup-cut.json || cat /tmp/followup-cut.json",
    ]);
    return data && JSON.parse(data);
  });
  assert.equal(at.turn, turnId);
  assert.equal(at.input, msg.inputId);
  docker(["kill", first]);
  await pool.query(
    "update public.session_leases set valid_until=clock_timestamp() where lease_id=$1",
    [at.writer],
  );
  const prior = await until(
    "observer settled loss of A",
    async () =>
      (
        await pool.query(
          "select m.state,m.boundary_task from pma_segments.turns t join pma_segments.user_or_agent_messages m on m.turn_id=t.id where t.id=$1 and t.state='queued' and m.id=$2",
          [turnId, msg.inputId],
        )
      ).rows[0],
  );
  assert(prior.boundary_task);
  assert.equal(prior.state, cut === "after-placement" ? "placed" : "sending");
  await startWorker(1);
  await until(
    "original Turn settled on B",
    async () =>
      (
        await pool.query("select 1 from pma_segments.turns where id=$1 and state='completed'", [
          turnId,
        ])
      ).rowCount,
    60000,
  );
  const {
    rows: [result],
  } = await pool.query(
    `select
    (select count(*)::int from pma_segments.messages m where ${withinTurn} and (pma_segments.message_history_metadata(m.content)->>'inputId')=$2::text) as entries,
    (select count(*)::int from pma_segments.turns where tenant_id=t.tenant_id and flow_id=t.flow_id) as turns,
    (select state from pma_segments.user_or_agent_messages where id=$2::uuid) as mail from pma_segments.turns t where t.id=$1`,
    [turnId, msg.inputId],
  );
  assert.deepEqual(result, { entries: 1, turns: 1, mail: "placed" });
  console.log(
    JSON.stringify({
      event: "follow_up.takeover",
      cut,
      prior: prior.state,
      modelRequests: fake.metrics().completed,
      ...result,
    }),
  );
}
