import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
export async function checkCompactMail(options) {
  const { api, session, until } = options;
  const viewer = new AbortController();
  const observed = [];
  let connected = false;
  const stream = api.streamSession({
    sessionId: session,
    signal: viewer.signal,
    onSnapshot(snapshot) {
      if (!connected) assert.equal(snapshot.compact, null);
      if (snapshot.compact) observed.push(snapshot.compact);
      connected = true;
    },
    onCompact(command) {
      observed.push(command);
    },
    onEvent() {},
    onStatus() {},
  });
  try {
    await until("web viewer observed initial compact snapshot", () => connected, 30000);
    await exerciseCompactMail(options, observed);
  } finally {
    viewer.abort();
    await stream;
  }
}

async function exerciseCompactMail(
  { api, pool, session, fake, startWorker, until, docker },
  observed,
) {
  const key = "compact:" + randomUUID(),
    instructions = "Keep the validation criteria.";
  const send = () => api.compactConversation(session, instructions, key);
  const contended = await Promise.allSettled(
    ["one", "two"].map((n) => api.compactConversation(session, n, "compact:" + randomUUID())),
  );
  const winner = contended.find((v) => v.status === "fulfilled").value;
  assert.equal(
    contended.filter((v) => v.status === "rejected" && v.reason.status === 409).length,
    1,
  );
  await until(
    "watching tab received queued command",
    () =>
      observed.some(
        (c) =>
          c.commandId === winner.commandId && c.state === "queued" && c.turnId === winner.turnId,
      ),
    15000,
  );
  const cancelled = await api.withdrawUnclaimedCompact(session, winner.commandId);
  assert.equal(cancelled.state, "cancelled");
  await until(
    "watching tab received withdrawal with no Worker",
    () => observed.some((c) => c.commandId === winner.commandId && c.state === "cancelled"),
    15000,
  );
  assert(winner.turnId);
  assert.equal(cancelled.turnId, winner.turnId);
  assert.deepEqual(await api.withdrawUnclaimedCompact(session, winner.commandId), cancelled);
  const [first, duplicate] = await Promise.all([send(), send()]);
  assert.equal(first.commandId, duplicate.commandId);
  assert.notEqual(first.replayed, duplicate.replayed);
  assert(first.turnId && first.turnId !== winner.turnId);
  assert.equal(duplicate.turnId, first.turnId);
  assert.equal(first.state, "queued");
  assert.equal(first.initialOperation, true);
  const before = await api.getCompaction(session, first.commandId);
  assert.deepEqual(before, { ...first, replayed: false });
  assert.deepEqual(
    (
      await pool.query("select state,lease_id,started_at from pma_segments.turns where id=$1", [
        first.turnId,
      ])
    ).rows,
    [{ state: "queued", lease_id: null, started_at: null }],
  );
  await assert.rejects(api.compactConversation(session, "Different instructions", key));
  const requests = fake.metrics().completed;
  const oldWorker = await startWorker(0);
  const handoff = process.argv.includes("--compact-mail-handoff");
  if (handoff) {
    const terminal = await until("old Worker has completed the maintenance task", () => {
      const body = docker([
        "exec",
        oldWorker,
        "sh",
        "-c",
        "if test -s /tmp/held-terminal.json; then cat /tmp/held-terminal.json; fi",
      ]);
      return body && JSON.parse(body);
    });
    assert.equal(terminal.terminal, "turn.completed");
    docker(["kill", oldWorker]);
    await pool.query(
      "update public.session_leases set valid_until=clock_timestamp() where lease_id=$1",
      [terminal.writer],
    );
    await until(
      "fault seal for maintenance Turn",
      async () =>
        (
          await pool.query(
            `select from pma_segments.messages m join pma_segments.turns t on t.tenant_id=m.tenant_id and t.flow_id=m.flow_id where t.id=$1 and m.role='pma.writer-seal' and exists(select from public.session_leases l where l.lease_id=$2 and l.tenant_id=m.tenant_id
              and l.pi_session_id=m.content::jsonb->>'sessionId' and l.fencing_token=m.source_generation)`,
            [terminal.turn, terminal.writer],
          )
        ).rowCount,
    );
    await startWorker(1);
  }
  const settled = await until(
    "claimed maintenance Turn completed",
    async () => {
      const receipt = await api.getCompaction(session, first.commandId);
      if (receipt?.state !== "no_op" || !receipt.turnId) return;
      const row = (
        await pool.query(
          "select state,operation_kind,stop_reason from pma_segments.turns where id=$1",
          [receipt.turnId],
        )
      ).rows[0];
      if (row?.state === "completed") {
        assert.equal(row.operation_kind, "compact");
        assert.equal(row.stop_reason, "compact_no_op");
        return receipt;
      }
    },
    45000,
  );
  await until(
    "web observed no-op without a status request",
    () => observed.some((c) => c.commandId === first.commandId && c.state === "no_op"),
    15000,
  );
  const turnMessages = `(select m.* from pma_segments.turns t join pma_segments.messages m on m.tenant_id=t.tenant_id and m.flow_id=t.flow_id
    and m.source_offset<=t.output_seal_offset and m.source_offset>coalesce((select max(p.output_seal_offset) from pma_segments.turns p
     where p.tenant_id=t.tenant_id and p.flow_id=t.flow_id and p.mailbox_position<t.mailbox_position),-1) where t.id=$1)`;
  const {
    rows: [head],
  } = await pool.query(
    `select pma_segments.segment_next_native_id(t.tenant_id,t.flow_id,b.native_seq)::int as next_id,b.native_seq::int as native_seq,
  (select max(m.entry_id)::int from ${turnMessages} m) as last_entry,
  (select max((m.content::jsonb->>'documentId')::int) from ${turnMessages} m where m.role='pi.agent') as last_document,
  (select (m.content::jsonb->>'taskId')::int from ${turnMessages} m where m.compact_request_id=$2) as summary_task,
  (select f.native_inbox_id::int from pma_segments.flows f where f.tenant_id=t.tenant_id and f.flow_id=t.flow_id) as inbox_id
  from pma_segments.turns t join pma_segments.settled_history_turns b on b.id=t.id where t.id=$1`,
    [settled.turnId, first.commandId],
  );
  assert(head.next_id > head.summary_task);
  const transitions = (
    await pool.query(
      `select entry_id,commit_seq,ordinal,source_offset,content from ${turnMessages} h
    where role='pma.compact-task' order by commit_seq,ordinal`,
      [settled.turnId],
    )
  ).rows;
  assert.deepEqual(
    transitions.map((r) => JSON.parse(r.content).record.state.status),
    ["pending", "running", "terminal"],
  );
  assert(
    transitions.every(
      (r) =>
        r.entry_id === null &&
        r.source_offset !== null &&
        JSON.parse(r.content).nextId === head.next_id,
    ),
  );
  assert.equal(Number(transitions.at(-1).commit_seq), head.native_seq);
  assert.equal(
    (
      await pool.query(
        "select from pg_attribute where attrelid='pma_segments.turns'::regclass and attname='root_compacts' and not attisdropped",
      )
    ).rowCount,
    0,
  );

  assert(settled.initialOperation && settled.turnId === first.turnId);
  assert.equal(
    fake.metrics().completed,
    requests,
    "A maintenance Turn on empty history requested a chat answer",
  );
  assert.equal(
    (
      await pool.query(`select from ${turnMessages} h where role in ('user','assistant')`, [
        settled.turnId,
      ])
    ).rowCount,
    0,
  );
  assert.equal(
    (
      await pool.query(
        "select from pma_segments.user_or_agent_messages where id=$1 and state='placed' and body='' and mode='compact'",
        [first.commandId],
      )
    ).rowCount,
    1,
  );
  assert.equal((await send()).turnId, settled.turnId);

  const prompt = fake.prompt("compact_during_chat", { firstByteMs: 20000 });
  await api.acceptTurn(session, prompt, "chat:" + randomUUID());
  const running = await until(
    "subsequent chat samples a model",
    async () =>
      fake.metrics().inflight &&
      (
        await pool.query(
          "select id from pma_segments.turns where flow_id=$1 and state='running' and operation_kind='chat'",
          [session],
        )
      ).rows[0],
  );
  const dropWake = process.argv.includes("--drop-compact-hint");
  if (dropWake)
    await pool.query(
      "alter table pma_segments.user_or_agent_messages disable trigger active_compact_mail",
    );
  let inTurn;
  try {
    inTurn = await api.compactConversation(session, "Keep tests.", "busy:" + randomUUID());
  } finally {
    if (dropWake)
      await pool.query(
        "alter table pma_segments.user_or_agent_messages enable trigger active_compact_mail",
      );
  }
  assert.equal(inTurn.turnId, running.id);
  assert.equal(inTurn.initialOperation, false);
  assert.equal((await api.withdrawUnclaimedCompact(session, inTurn.commandId)).turnId, running.id);
  assert.equal((await api.getCompaction(session, inTurn.commandId)).state, "queued");
  assert(fake.metrics().inflight > 0, "Fixture chat must still be awaiting its text response");
  await until(
    "chat and compact settled",
    async () =>
      (
        await pool.query("select from pma_segments.turns where id=$1 and state='completed'", [
          running.id,
        ])
      ).rowCount,
    45000,
  );
  assert.equal(
    (await pool.query("select from pma_segments.turns where flow_id=$1", [session])).rowCount,
    3,
  );
  assert.equal((await api.getCompaction(session, inTurn.commandId)).state, "no_op");
  const order = await pool.query(
    `select (select max(commit_seq) from ${turnMessages} h where role='assistant') <
      (select min(commit_seq) from ${turnMessages} h where compact_request_id=$2) as after_answer`,
    [running.id, inTurn.commandId],
  );
  assert.equal(order.rows[0].after_answer, true);
  if (process.argv.includes("--with-summary")) {
    await api.acceptTurn(
      session,
      fake.prompt("retained_for_compact", { outputBytes: 100000, chunkBytes: 16384 }),
      "history:" + randomUUID(),
    );
    await until(
      "complete history to summarize",
      async () =>
        (
          await pool.query(
            "select from pma_segments.turns where flow_id=$1 and state='completed'",
            [session],
          )
        ).rowCount === 3,
      45000,
    );
    const requestsBeforeSummary = fake.metrics().completed;
    const instructions = "Retain the validation criteria.";
    const ack = await api.compactConversation(session, instructions, "summarize:" + randomUUID());
    const result = await until(
      "actual native summary and terminal maintenance history",
      async () => {
        const c = await api.getCompaction(session, ack.commandId);
        assert(
          !["failed", "cancelled", "no_op"].includes(c?.state),
          "Expected a real native summary: " + c?.state,
        );
        if (c?.state !== "applied") return;
        return (
          (
            await pool.query(
              "select from pma_segments.turns where id=$1 and operation_kind='compact' and state='completed'",
              [c.turnId],
            )
          ).rowCount && c
        );
      },
      60000,
    );
    assert.equal(fake.metrics().completed, requestsBeforeSummary + 1);
    assert.equal(
      (
        await pool.query(
          `select from ${turnMessages} h where role='pma.compact-task' and content::jsonb#>>'{record,state,checkpoint,phase}'='summarize' and content::jsonb#>>'{record,state,status}'='running' `,
          [result.turnId],
        )
      ).rowCount,
      1,
    );
    assert.equal(
      (
        await pool.query(
          `select from ${turnMessages} h where entry_id is not null and (content::jsonb->>'head') is not null`,
          [result.turnId],
        )
      ).rowCount,
      1,
    );
    assert.equal(
      (await pool.query(`select from ${turnMessages} h where role='assistant'`, [result.turnId]))
        .rowCount,
      0,
    );
    const retained = [];
    let cursor;
    do {
      const page = await api.getConversation(session, cursor ? { before: cursor } : {});
      retained.push(...page.turns);
      cursor = page.history.hasBefore ? page.history.before : null;
    } while (cursor);
    assert(
      retained.some(
        (t) => t.openingInputId === result.commandId && t.operation?.state === "applied",
      ),
    );
    assert(
      retained.some((t) => t.prompt === prompt),
      "Web history must cross the model compaction marker",
    );
    await until(
      "applied summary observed",
      () => observed.some((c) => c.commandId === result.commandId && c.state === "applied"),
      15000,
    );
    const repeat = await api.compactConversation(session, instructions, "repeat:" + randomUUID());
    await until(
      "second compact observed without another model request",
      async () => {
        const observation = observed.find(
          (c) => c.commandId === repeat.commandId && c.state === "no_op",
        );
        return (
          observation &&
          (
            await pool.query("select from pma_segments.turns where id=$1 and state='completed'", [
              observation.turnId,
            ])
          ).rowCount
        );
      },
      45000,
    );
    assert.equal(fake.metrics().completed, requestsBeforeSummary + 1);
    await api.acceptTurn(
      session,
      fake.prompt("chat_after_summary"),
      "after-summary:" + randomUUID(),
    );
    await until(
      "subsequent chat opened on compacted history",
      async () =>
        (
          await pool.query(
            "select from pma_segments.turns where flow_id=$1 and state='completed'",
            [session],
          )
        ).rowCount === 6,
      45000,
    );
    console.log(
      JSON.stringify({
        event: "session.public_summary",
        summaryRequests: 1,
        compactionEntries: 1,
        followup: true,
        repeat: "no_op",
        observation: "snapshot+sse",
      }),
    );
  }
  console.log(
    JSON.stringify({
      event: "session.compact_mail",
      idleBeforeWorker: first.state,
      allocatedOnAdmission: settled.turnId === first.turnId,
      maintenance: settled.state,
      maintenanceHead: head,
      activeSameTurn: true,
      droppedHint: dropWake,
      handoff,
      turns: 3,
    }),
  );
}
