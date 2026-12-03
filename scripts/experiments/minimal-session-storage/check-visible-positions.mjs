import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";

export async function checkVisiblePositions({
  api,
  pool,
  identity,
  session,
  startWorker,
  claimedInput,
  fake,
  until,
  browser,
}) {
  await startWorker(0);
  const send = async (id, label) => {
    const accepted = await claimedInput(id, fake.prompt(label), randomUUID());
    await until(
      "Turn settled for " + label,
      async () =>
        (
          await pool.query(
            "select from pma_segments.turns where id=$1 and state='completed' and output_sealed_at is not null",
            [accepted.turnId],
          )
        ).rowCount,
    );
    return accepted;
  };
  assert.deepEqual((await api.getConversation(session)).turns, []);
  const first = await send(session, "position_one");
  const second = await send(session, "position_two");
  const view = await api.getConversation(session);
  const text = (page, label) =>
    page.turns
      .flatMap((t) => t.transcript?.items ?? [])
      .find((i) => i.kind === "text" && i.text.includes("PMA_DONE " + label));
  const a = text(view, "position_one").historyCursor,
    b = text(view, "position_two").historyCursor;
  const nav = await api.getConversationTree(session, "focus", { aroundPosition: b });
  const mark = nav.branches[0].entries.find((e) => e.text.includes("position_two"));
  assert(mark.position);
  const jump = await api.getConversation(session, { at: mark.position });
  assert(jump.turns.some((t) => t.prompt.includes("position_two")));
  assert(!text(jump, "position_two"));
  assert(text(await api.getConversation(session, { after: mark.position }), "position_two"));
  if (browser) await browser(session);
  const peer = (await api.forkAtPosition(session, b, "Peer", randomUUID())).session.sessionId;
  await assert.rejects(() => api.getConversation(peer, { at: a }));
  const before = await api.getConversation(peer);
  assert(text(before, "position_two"));
  const copiedA = text(before, "position_one").historyCursor;
  const key = randomUUID();
  assert.equal((await api.pruneAtPosition(session, a, key)).replayed, false);
  assert.equal((await api.pruneAtPosition(session, a, key)).replayed, true);
  await assert.rejects(() => api.getConversation(session, { at: b }));
  await assert.rejects(() => api.forkAtPosition(session, b, undefined, randomUUID()));
  assert(!text(await api.getConversation(session), "position_two"));
  const next = await send(session, "after_prune");
  const {
    rows: [ids],
  } = await pool.query(
    `select s.id,s.flow_id,m.session_id as recipient,t.flow_id as written
    from pma_segments.sessions s join pma_segments.user_or_agent_messages m on m.tenant_id=s.tenant_id and m.session_id=s.id
    join pma_segments.turns t on t.tenant_id=s.tenant_id and t.id=m.turn_id where s.id=$1 and m.id=$2`,
    [session, next.inputId],
  );
  assert.equal(ids.recipient, session);
  assert.equal(ids.written, ids.flow_id);
  assert.notEqual(ids.written, session);
  await api.deleteConversation(session);
  await pool.query("update pma_segments.fork_gc set not_before=now() where tenant_id=$1", [
    identity.tenantId,
  ]);
  while (
    (await pool.query("select pma_segments.collect_flow_batch($1) more", [identity.tenantId]))
      .rows[0].more
  ) {}
  assert(text(await api.getConversation(peer, { at: copiedA }), "position_one"));
  assert(text(await api.getConversation(peer), "position_two"));
  assert(!text(await api.getConversation(peer), "after_prune"));
  assert.notEqual(first.turnId, second.turnId);
  console.log(
    JSON.stringify({
      event: "session.history.positions",
      navigation: true,
      pruneReplay: true,
      changedWritableFlow: true,
      peerRetained: true,
    }),
  );
}
