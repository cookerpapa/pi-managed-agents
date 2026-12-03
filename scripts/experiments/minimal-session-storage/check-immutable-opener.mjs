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
  assert.equal(opener.turnId, null);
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
          "select id from pma_segments.turns where id=$1 and idempotency_key=$2 and state='running'",
          [turn, inputId],
        )
      ).rows[0]?.id;
    });
  const turn = await heldTurn(opener.inputId);
  await assert.rejects(
    mutate(opener.inputId, { action: "cancel" }),
    (error) => error.status === 409,
  );
  await api.cancelTurn(session, turn, "stop:" + randomUUID());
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
  console.log(
    "immutable_opener_passed idle_browser_input queue_mutations stop_returns_attachment replacement_adopts_same_input_once",
  );
}
