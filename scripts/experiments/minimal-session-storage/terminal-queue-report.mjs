import assert from "node:assert/strict";
export async function reportTerminalQueue(pool, ids, logs, workerLogs) {
  const samples = new Map();
  for (const line of logs.split("\n")) {
    if (!line.startsWith('{"event":"fixture.terminal_stage",')) continue;
    const sample = JSON.parse(line);
    assert(!samples.has(sample.turn), "Duplicate terminal timing");
    samples.set(sample.turn, sample);
  }
  const acks = new Map();
  for (const line of workerLogs.split("\n")) {
    if (!line.startsWith('{"event":"fixture.terminal_ack",')) continue;
    const { turn, ack } = JSON.parse(line);
    assert(!acks.has(turn), "Duplicate terminal producer ack");
    acks.set(turn, ack);
  }
  // Use the exact SQL timestamps of the standard terminal_settlement_p99_ms.
  // The control observer can settle after the Projector handler has returned.
  const { rows } = await pool.query(
    `select t.id,
    (extract(epoch from (b.content::jsonb->>'occurredAt')::timestamptz)*1000)::float8 as emitted,
    (extract(epoch from b.created_at)*1000)::float8 as history,
    (extract(epoch from t.settled_at)*1000)::float8 as settled
    from pma_segments.turns t join pma_segments.messages b on b.tenant_id=t.tenant_id and b.flow_id=t.flow_id
      and b.role='pma.writer-seal' and b.source_generation=t.fencing_token and b.source_offset=t.output_seal_offset
    where t.id=any($1::uuid[])`,
    [ids],
  );
  assert.equal(rows.length, ids.length);
  const stages = rows
    .map(({ id, emitted, history, settled }) => {
      const s = samples.get(id);
      assert(s, "Missing admitted terminal timing");
      assert(s.queued <= s.batch && s.batch <= s.handler && s.handler <= s.end);
      const ack = acks.get(id);
      assert(Number.isFinite(ack) && Number.isFinite(s.earlierSqlBeforeQueue));
      return {
        emitToAck: ack - emitted,
        ackToLocalQueue: s.queued - ack,
        earlierSqlBeforeQueue: s.earlierSqlBeforeQueue,
        total: settled - emitted,
        beforeLocalQueue: s.queued - emitted,
        inLocalQueue: s.batch - s.queued,
        withinBatch: s.handler - s.batch,
        handlerToHistory: history - s.handler,
        historyToControl: settled - history,
        handlerReturnAfterHistory: s.end - history,
      };
    })
    .sort((a, b) => b.total - a.total);
  // Rank by end-to-end latency first, then average each stage for the SAME Turns.
  const worst = stages.slice(0, Math.ceil(stages.length / 100));
  const means = Object.fromEntries(
    Object.keys(stages[0]).map((k) => [
      k,
      Number((worst.reduce((n, s) => n + s[k], 0) / worst.length).toFixed(2)),
    ]),
  );
  console.log(
    JSON.stringify({
      event: "fixture.terminal_queue_summary",
      matched: stages.length,
      slowestCount: worst.length,
      slowestMeanMs: means,
      max: stages[0],
    }),
  );
}
