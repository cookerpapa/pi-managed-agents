// Compare retained PG identities with the original native commits in the isolated
// broker. This is a diagnostic reader; the replacement Worker opens no consumer.
import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { MemoryStorage } from "@earendil-works/pi-durable";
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
  let from = 0;
  let beforeAdoption;
  async function inspect(input, label) {
    const result = await until(
      "terminal and accepted native cutoff for " + label,
      async () =>
        (
          await pool.query(
            `
      select t.id,t.tenant_id,t.session_id flow,t.history_head,b.source_partition,b.source_offset,
        (b.content::jsonb->>'nativeSequence')::int seq,f.native_inbox_id::int inbox,f.native_id_floor::int floor
      from pma_segments.turns t join pma_segments.messages b on b.run_id=t.id and b.sealed_writer_id is not null
        and b.source_offset=t.output_seal_offset and b.content::jsonb->>'sealId'=t.output_seal_id::text
      join pma_segments.flows f on f.tenant_id=t.tenant_id and f.flow_id=t.session_id
      where t.idempotency_key=$1 and t.state in ('completed','cancelled','failed') and t.output_sealed_at is not null`,
            [input],
          )
        ).rows[0],
      45000,
    );
    const { rows } = await pool.query(
      `select m.role,m.commit_seq,m.entry_id,m.document_id,m.tool_task_id,m.assistant_entry_id,m.retry_task_id,m.compact_task_id,
       m.content::jsonb->>'byTaskId' native_task,case when m.role in ('pma.compact-task','pma.compact-submission') then (m.content::jsonb->>'nextId')::int end high
       from pma_segments.messages m where m.tenant_id=$1 and m.pi_session_id=$2 and m.commit_seq<=$3`,
      [result.tenant_id, result.flow, result.seq],
    );
    const { rows: mail } = await pool.query(
      "select native_id from pma_segments.user_or_agent_messages where tenant_id=$1 and session_id=$2 and native_id is not null",
      [result.tenant_id, session],
    );
    const largest = (list) => Math.max(1, ...list.map(Number).filter(Number.isSafeInteger));
    const stable = largest([
      result.inbox,
      result.floor - 1,
      ...mail.map((m) => m.native_id),
      ...rows.flatMap((m) => [
        m.entry_id,
        m.document_id,
        m.tool_task_id,
        m.assistant_entry_id,
        m.retry_task_id,
        m.compact_task_id,
        m.native_task,
        (m.high ?? 1) - 1,
      ]),
    ]);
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
    assert.equal(last.nextId, result.history_head.nextId);
    assert.equal(
      commits
        .flatMap((c) => c.writes)
        .some((w) => w.type === "document.create" && w.record.kind === "pi-cloud.run"),
      false,
    );
    const missing = new Map();
    for (const c of commits)
      for (const w of c.writes) {
        const id = w.record?.id ?? w.value?.id ?? w.id;
        if (Number.isSafeInteger(id) && id > stable && !missing.has(id))
          missing.set(id, { id, type: w.record?.kind ?? w.value?.kind ?? w.type, seq: c.seq });
      }
    console.log(
      JSON.stringify({
        label,
        seq: result.seq,
        nativeNext: last.nextId,
        projectedCandidate: stable + 1,
        aboveRetained: [...missing.values()],
        sameBatchRows: rows.filter((m) => Number(m.commit_seq) === last.seq).map((m) => m.role),
      }),
    );
    if (label === "stop-at-placement" && last.nextId !== stable + 1) {
      assert.equal(last.nextId, stable + 2);
      assert.deepEqual(
        [...missing.values()].map(({ id, type }) => [id, type]),
        [[stable + 1, "pi.generation"]],
      );
    } else assert.equal(stable + 1, last.nextId, label + ": retained allocator");
    return { commits, turn: result.id, actual: last.nextId, candidate: stable + 1 };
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
            "select from pma_segments.turns where id=$1 and idempotency_key=$2 and state='running'",
            [h.turn, first.inputId],
          )
        ).rowCount
      )
        return h;
    });
    await api.cancelTurn(session, hold.turn, "stop:" + randomUUID());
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
    // Replay the actual accepted batches into Pi, then try the number a max-ID
    // reader would choose. Use a fresh document address to isolate ID collision.
    if (stopped.candidate !== stopped.actual) {
      const original = new MemoryStorage();
      for (const c of stopped.commits) original.prepareCommit(c.writes, c.seq).apply();
      assert.throws(
        () =>
          original
            .prepareCommit([
              {
                type: "document.create",
                record: {
                  id: stopped.candidate,
                  kind: "fixture.continuation",
                  scope: { kind: "session" },
                  history: "latest",
                  fork: "initial",
                },
                content: { kind: "base", version: 1, value: {} },
              },
            ])
            .apply(),
        new RegExp("ID " + stopped.candidate + " already belongs to task"),
      );
    }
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
    assert.equal(next.actual, next.candidate);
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
          "select id from pma_segments.turns where idempotency_key=$1 and state='running'",
          [before.inputId],
        )
      ).rows[0],
  );
  await api.cancelTurn(session, running.id, "stop:" + randomUUID());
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
