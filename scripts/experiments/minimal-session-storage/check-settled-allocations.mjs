import { browserPosition } from "./check-stop-position.mjs";
// Compare retained PG identities with the original native commits in the isolated
// broker. This is a diagnostic reader; the replacement Worker opens no consumer.
import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { decodeWorkspaceFact } from "./workspace-operations.mjs";
import { readRetained } from "./check-derived-projection-position.mjs";

export async function checkSettledAllocations({
  api,
  pool,
  session,
  fake,
  until,
  startWorker,
  topic,
  brokers,
  docker,
}) {
  const worker = await startWorker(0);
  assert.equal(
    (
      await pool.query(
        "select from pg_attribute where attrelid='pma_segments.turns'::regclass and attname='history_head' and not attisdropped",
      )
    ).rowCount,
    0,
  );
  assert.equal(
    (await pool.query("select to_regclass('pma_segments.runs') old_view")).rows[0].old_view,
    null,
  );
  let from = 0;
  let beforeAdoption;
  async function inspect(input, label) {
    const result = await until(
      "terminal and accepted native cutoff for " + label,
      async () =>
        (
          await pool.query(
            `
      select t.id,t.tenant_id,t.session_id flow,pma_segments.segment_next_native_id(t.tenant_id,t.session_id,(b.content::jsonb->>'nativeSequence')::bigint)::int as next_id,b.source_partition,b.source_offset,
        (b.content::jsonb->>'nativeSequence')::int seq,f.native_inbox_id::int inbox,f.native_id_floor::int floor
      from pma_segments.turns t join pma_segments.messages b on b.run_id=t.id and b.sealed_writer_id is not null
        and b.source_offset=t.output_seal_offset and b.content::jsonb->>'sealId'=t.output_seal_id::text
      join pma_segments.flows f on f.tenant_id=t.tenant_id and f.flow_id=t.session_id
      where exists(select from pma_segments.user_or_agent_messages opener where opener.turn_id=t.id and opener.starts_turn and opener.id=$1) and t.state in ('completed','cancelled','failed') and t.output_sealed_at is not null`,
            [input],
          )
        ).rows[0],
      45000,
    );
    const { rows } = await pool.query(
      `select m.commit_seq::int seq,m.source_offset,m.content::jsonb as batch from pma_segments.messages m
      where m.tenant_id=$1 and m.pi_session_id=$2 and m.run_id=$3 and m.role='pi.native' order by commit_seq`,
      [result.tenant_id, result.flow, result.id],
    );
    const records = await readRetained(
      brokers,
      topic,
      result.source_partition,
      from,
      Number(result.source_offset) + 1,
    );
    from = Number(result.source_offset) + 1;
    const commits = records
      .map((r) => decodeWorkspaceFact(r.value).fact)
      .filter((f) => f.scope?.runId === result.id && f.kind === "durable_commit")
      .map((f) => f.commit);
    const last = commits.at(-1);
    assert.equal(last.seq, result.seq);
    assert.equal(last.nextId, result.next_id, label + ": native allocator");
    const retained = new Map(rows.map((r) => [r.seq, r]));
    for (const record of records) {
      const fact = decodeWorkspaceFact(record.value).fact;
      if (fact.scope?.runId !== result.id || fact.kind !== "durable_commit") continue;
      const expected = fact.commit.writes.flatMap((w, ordinal) => {
        if (["task", "submission", "conversation", "document.retire"].includes(w.type))
          return [{ ordinal, write: w }];
        if (w.type === "document.create") {
          assert.notEqual(w.record.kind, "pi-cloud.run");
          return [{ ordinal, write: { type: w.type, record: w.record } }];
        }
        return [];
      });
      const row = retained.get(fact.commit.seq);
      if (!expected.length) {
        assert.equal(row, undefined);
        continue;
      }
      assert.deepEqual(row?.batch.writes, expected);
      assert.equal(BigInt(row.source_offset), BigInt(record.offset));
      retained.delete(fact.commit.seq);
    }
    assert.equal(retained.size, 0);
    assert.equal(
      (
        await pool.query(
          "select from pma_segments.chat_history_records where run_id=$1 and role='pi.native' limit 1",
          [result.id],
        )
      ).rowCount,
      0,
    );
    console.log(
      JSON.stringify({
        label,
        seq: last.seq,
        nativeNext: last.nextId,
        pgNext: result.next_id,
        internalBatches: rows.length,
      }),
    );
    return { commits, actual: last.nextId };
  }
  async function stopAtHeldCommit(label) {
    const first = await api.acceptTurn(session, "Check the history", "stop-window:" + randomUUID());
    const hold = await until("Worker held at " + label, async () => {
      const v = docker([
        "exec",
        worker,
        "sh",
        "-c",
        "if test -s /tmp/held-before-input.json; then cat /tmp/held-before-input.json; fi",
      ]);
      if (!v) return;
      const h = JSON.parse(v);
      if (
        (
          await pool.query(
            "select from pma_segments.turns t where id=$1 and exists(select from pma_segments.user_or_agent_messages opener where opener.turn_id=t.id and opener.starts_turn and opener.id=$2) and state='running'",
            [h.turn, first.inputId],
          )
        ).rowCount
      )
        return h;
    });
    await api.stopSession(session, await browserPosition(api, session));
    docker(["exec", worker, "touch", "/tmp/release-before-input"]);
    return inspect(first.inputId, label);
  }
  if (process.argv.includes("--stop-at-placement")) {
    const stopped = await stopAtHeldCommit("stop-at-placement");
    assert.equal(fake.metrics().maximumInflight, 0);
    const placed = stopped.commits.find((c) =>
      c.writes.some((w) => w.type === "submission" && w.value.status === "placed"),
    );
    assert(placed);
    console.log(
      JSON.stringify({
        event: "stop-at-placement",
        writes: placed.writes.flatMap((w) =>
          ["entry", "submission", "task"].includes(w.type)
            ? [{ kind: w.value.kind ?? w.type, id: w.value.id }]
            : [],
        ),
        maximumInflightModelRequests: fake.metrics().maximumInflight,
      }),
    );
    const compact = await api.compactConversation(
      session,
      "Keep the goal",
      "placement-compact:" + randomUUID(),
    );
    const following = await inspect(compact.commandId, "compact-after-placement-stop");
    for (const c of following.commits)
      for (const w of c.writes)
        if (w.type === "document.create") assert(w.record.id >= stopped.actual);
    return;
  }
  if (process.argv.includes("--stop-before-adoption")) {
    beforeAdoption = await stopAtHeldCommit("stop-before-adoption");
    assert.equal(fake.metrics().completed, 0);
  }
  const compact = await api.compactConversation(
    session,
    "Keep the goal",
    "allocation-compact:" + randomUUID(),
  );
  const next = await inspect(compact.commandId, "empty-compact");
  if (beforeAdoption) {
    // Each settled Turn opens a fresh native store. An active document address
    // may be recreated there, but its ID must never alias a previous object.
    for (const batch of next.commits)
      for (const w of batch.writes)
        if (w.type === "document.create") assert(w.record.id >= beforeAdoption.actual);
  }
  const before = await api.acceptTurn(
    session,
    fake.prompt("allocation_stop", { firstByteMs: 30000 }),
    "allocation-stop:" + randomUUID(),
  );
  const running = await until(
    "model in flight before first text",
    async () =>
      fake.metrics().inflight &&
      (
        await pool.query(
          "select id from pma_segments.turns t where exists(select from pma_segments.user_or_agent_messages opener where opener.turn_id=t.id and opener.starts_turn and opener.id=$1) and state='running'",
          [before.inputId],
        )
      ).rows[0],
  );
  await api.stopSession(session, await browserPosition(api, session));
  await inspect(before.inputId, "stop-before-first-token");
  const completed = await api.acceptTurn(
    session,
    fake.prompt("allocation_done"),
    "allocation-done:" + randomUUID(),
  );
  await inspect(completed.inputId, "final-answer");
  if (beforeAdoption) {
    docker(["exec", worker, "mv", "/tmp/release-before-input", "/tmp/first-release-complete"]);
    await stopAtHeldCommit("stop-before-adoption-on-existing-history");
  }
}
