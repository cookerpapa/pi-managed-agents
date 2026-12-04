import { positionOf } from "./check-stop-position.mjs";
import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { readyTextUpload } from "./check-serving-turn-references.mjs";

export async function checkImmutableOpener({
  api,
  session,
  identity,
  pool,
  fake,
  startWorker,
  until,
  docker,
}) {
  const columns = await pool.query(
    `select attname from pg_attribute where attrelid='pma_segments.turns'::regclass
    and not attisdropped and attname=any($1::text[])`,
    [
      [
        "idempotency_key",
        "ready_at",
        "initial_input",
        "input_text",
        "input_uploads",
        "root_human_inputs",
        "root_input_receipts",
        "root_input_seq",
      ],
    ],
  );
  assert.deepEqual(columns.rows, []);
  const retired = await pool.query(
    `select proname from pg_proc where pronamespace='pma_segments'::regnamespace
    and proname=any($1::text[])`,
    [
      [
        "turn_can_head",
        "set_turn_ready",
        "promote_ready_turn",
        "signal_mail_head",
        "notify_session_mail_head",
        "freeze_claim_environment_version",
      ],
    ],
  );
  assert.deepEqual(retired.rows, []);
  assert.equal(
    (
      await pool.query(
        "select indisunique from pg_index where indexrelid='pma_segments.turns_unsettled_by_session'::regclass",
      )
    ).rows[0].indisunique,
    true,
  );
  const mutate = async (id, action) =>
    api.mutateQueuedInput(
      session,
      id,
      {
        ...action,
        revision: (await api.getInputQueue(session)).revision,
      },
      "change:" + randomUUID(),
    );
  const { upload } = await readyTextUpload(pool, identity.tenantId, session);
  const key = "turn:" + randomUUID();
  const send = () =>
    api.acceptTurn(session, "opening attachment", key, undefined, [upload], "steer");
  const opener = await send();
  assert.equal(opener.delivery, "input");
  assert(opener.turnId);
  const state = async (id) =>
    (
      await pool.query(
        "select model_snapshot,workspace_grant,state,lease_id,started_at from pma_segments.turns where id=$1",
        [id],
      )
    ).rows[0];
  const frozen = await state(opener.turnId);
  assert.equal(frozen.state, "queued");
  assert.equal(frozen.started_at, null);
  assert.equal(frozen.lease_id, null);
  const v1 = frozen.workspace_grant.environmentVersionId,
    v2 = randomUUID();
  assert(v1);
  // Switch the isolated project's active image before starting any Worker.
  const env = await pool.connect();
  try {
    await env.query("begin");
    assert.equal(
      (
        await env.query(
          "update public.environment_versions set active=false where id=$1 and tenant_id=$2 and active",
          [v1, identity.tenantId],
        )
      ).rowCount,
      1,
    );
    await env.query(
      `insert into public.environment_versions(id,tenant_id,project_id,version_number,profile_key,profile_version,image_revision,spec_sha256,recipe,recipe_sha256,state,active,validated_at)
      select $2,tenant_id,project_id,version_number+1,profile_key,profile_version,image_revision,spec_sha256,recipe,recipe_sha256,state,true,validated_at from public.environment_versions where id=$1`,
      [v1, v2],
    );
    await env.query("commit");
  } catch (e) {
    await env.query("rollback");
    throw e;
  } finally {
    env.release();
  }

  const follow = await api.acceptTurn(
    session,
    "later message",
    "turn:" + randomUUID(),
    undefined,
    undefined,
    "follow_up",
  );
  assert.equal(follow.delivery, "follow_up");
  assert.equal((await send()).delivery, "input");
  for (const [id, action] of [
    [opener.inputId, { action: "cancel" }],
    [opener.inputId, { action: "steer" }],
    [opener.inputId, { action: "move", direction: "down" }],
    [follow.inputId, { action: "move", direction: "up" }],
  ])
    await assert.rejects(mutate(id, action), (error) => error.status === 409);
  assert.equal((await api.getReturnedInputs(session)).items.length, 0);
  await mutate(follow.inputId, { action: "cancel" });
  const returned = await api.getReturnedInputs(session);
  assert.equal(returned.items[0].inputId, follow.inputId);
  await api.acknowledgeReturnedInputs(session, returned.requestId);

  const subscribers = new AbortController(),
    streams = [];
  function view() {
    const seen = {};
    const stream = api.streamSession({
      sessionId: session,
      signal: subscribers.signal,
      onSnapshot(s) {
        seen.snapshot = s.work;
        seen.current = s.work;
      },
      onWork(w) {
        seen.current = w;
      },
      onEvent() {},
      onStatus() {},
    });
    streams.push(stream);
    return seen;
  }
  try {
    const original = view();
    await until("waiting Turn in initial snapshot", () => original.snapshot?.phase === "waiting");
    const first = await startWorker(0);
    const heldTurn = (inputId) =>
      until("Worker before Pi adopts opener", async () => {
        const marker = docker([
          "exec",
          first,
          "sh",
          "-c",
          "if test -s /tmp/held-before-input.json; then cat /tmp/held-before-input.json; fi",
        ]);
        if (!marker) return;
        const { turn } = JSON.parse(marker);
        return (
          await pool.query(
            "select id from pma_segments.turns t where id=$1 and exists(select from pma_segments.user_or_agent_messages opener where opener.turn_id=t.id and opener.starts_turn and opener.id=$2) and state='running'",
            [turn, inputId],
          )
        ).rows[0]?.id;
      });
    const turn = await heldTurn(opener.inputId);
    assert.equal(turn, opener.turnId);
    assert.deepEqual((await state(turn)).workspace_grant, frozen.workspace_grant);
    assert.deepEqual((await state(turn)).model_snapshot, frozen.model_snapshot);
    await assert.rejects(
      mutate(opener.inputId, { action: "cancel" }),
      (error) => error.status === 409,
    );
    await until("claim delivered before Pi adoption", () => original.current?.phase === "running");
    const refreshed = view();
    await until(
      "refresh identified running work before any native input",
      () => refreshed.snapshot?.phase === "running" && !("turnId" in refreshed.snapshot),
    );
    const firstPosition = positionOf(refreshed.snapshot);
    const clicks = await Promise.all(
      [original.current, refreshed.snapshot].map((status) =>
        api.stopSession(session, positionOf(status)),
      ),
    );
    assert.equal(clicks[0].controlRequestId, clicks[1].controlRequestId);
    assert(!("targetRunId" in clicks[0]) && !("turnId" in clicks[0]));
    await until("both tabs observed Stop while local execution is held", () =>
      [original, refreshed].every((v) => v.current?.phase === "closed"),
    );
    docker(["exec", first, "touch", "/tmp/release-before-input"]);
    const stopped = await until("Stop returns the unread opener", async () => {
      const receipt = await api.getReturnedInputs(session);
      return receipt.items[0]?.inputId === opener.inputId && receipt;
    });
    assert.equal(stopped.items[0].text, "opening attachment");
    assert.deepEqual(
      stopped.items[0].uploads.map((u) => u.id),
      [upload],
    );
    await api.acknowledgeReturnedInputs(session, stopped.requestId);
    docker(["exec", first, "rm", "/tmp/release-before-input"]);
    const next = await api.acceptTurn(
      session,
      fake.prompt("resume_opener"),
      "turn:" + randomUUID(),
      undefined,
      undefined,
      "follow_up",
    );
    assert.equal(next.delivery, "input");
    const resumed = await heldTurn(next.inputId);
    assert.equal(next.turnId, resumed);
    const nextView = await api.getSessionWorkStatus(session);
    assert.equal(nextView.phase, "running");
    assert(BigInt(nextView.position) > BigInt(firstPosition.offset));
    const lateClick = await api.stopSession(session, firstPosition);
    assert.equal(lateClick.controlRequestId, clicks[0].controlRequestId);
    assert.equal((await state(resumed)).state, "running");
    assert.equal((await state(resumed)).workspace_grant.environmentVersionId, v2);
    docker(["kill", first]);
    await startWorker(1);
    await until(
      "replacement completes the same Turn",
      async () =>
        (
          await pool.query("select 1 from pma_segments.turns where id=$1 and state='completed'", [
            resumed,
          ])
        ).rowCount,
    );
    const adoption = await pool.query(
      `select m.turn_id,m.state,
    (select count(*)::int from pma_segments.messages p where p.tenant_id=m.tenant_id and p.source_input_id=m.id::text and p.input_display is not null) as entries
    from pma_segments.user_or_agent_messages m where m.id=$1`,
      [next.inputId],
    );
    assert.deepEqual(adoption.rows, [{ turn_id: resumed, state: "placed", entries: 1 }]);
    assert.equal((await state(resumed)).workspace_grant.environmentVersionId, v2);
    // A normal finish with no preceding Stop. A fresh click from that old
    // page cannot create an intent on the following work. The normal seal
    // itself, however, is already a valid position to stop its successor.
    const normalSeal = await api.getSessionWorkStatus(session);
    assert.equal(normalSeal.phase, "closed");
    assert(BigInt(normalSeal.position) > BigInt(nextView.position));
    const third = await api.acceptTurn(
      session,
      fake.prompt("stop_successor", { firstByteMs: 15000 }),
      randomUUID(),
    );
    await until(
      "successor running",
      async () => (await api.getSessionWorkStatus(session)).phase === "running",
    );
    await assert.rejects(
      api.stopSession(session, positionOf(nextView)),
      (error) => error.status === 409,
    );
    await assert.rejects(
      api.stopSession(session, { historyFlow: randomUUID(), offset: normalSeal.position }),
      (error) => error.status === 409,
    );
    await assert.rejects(
      api.stopSession(session, {
        historyFlow: normalSeal.historyFlow,
        offset: "9223372036854775807",
      }),
      (error) => error.status === 409,
    );
    assert.equal((await state(third.turnId)).state, "running");
    await api.stopSession(session, positionOf(normalSeal));
    await until(
      "preceding seal stops its successor",
      async () => (await state(third.turnId)).state === "cancelled",
    );
    const anchor = (await api.getConversation(session)).turns
      .flatMap((g) => g.transcript?.items ?? [])
      .findLast((item) => item.kind === "text" && !item.interrupted && item.historyCursor);
    assert(anchor, "completed answer of the second work remains available");
    await api.pruneAtPosition(session, anchor.historyCursor, "prune:" + randomUUID());
    const pruned = await api.getSessionWorkStatus(session);
    assert.notEqual(pruned.historyFlow, normalSeal.historyFlow);
    const fourth = await api.acceptTurn(
      session,
      fake.prompt("after_prune", { firstByteMs: 15000 }),
      randomUUID(),
    );
    await until(
      "new writable Flow is running",
      async () => (await api.getSessionWorkStatus(session)).phase === "running",
    );
    await assert.rejects(
      api.stopSession(session, positionOf(normalSeal)),
      (error) => error.status === 409,
    );
    assert.equal((await state(fourth.turnId)).state, "running");
    await api.stopSession(session, positionOf(pruned));
    await until(
      "new Flow stops from its own initial position",
      async () => (await state(fourth.turnId)).state === "cancelled",
    );
    console.log(
      "immutable_opener_passed freeze_on_admission before_first_claim idle_browser_input queue_mutations stop_returns_attachment replacement_adopts_same_input_once stale_click_rejected predecessor_seal_stops_next pruned_flow_refused",
    );
  } finally {
    subscribers.abort();
    await Promise.allSettled(streams);
  }
}
