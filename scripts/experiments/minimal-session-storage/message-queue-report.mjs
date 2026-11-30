import assert from "node:assert/strict";

function categories(frames) {
  let liveDocument;
  return [
    "start",
    ...frames.map((frame, i) => {
      assert.equal(frame.seq, i + 1);
      for (const w of frame.writes)
        if (w.type === "document.create" && w.record.kind === "pi.live") liveDocument = w.record.id;
      const entry = frame.writes.find(
        (w) => w.type === "entry" && ["pi.assistant", "pi.tool-result"].includes(w.value.kind),
      );
      if (entry?.value.kind === "pi.tool-result") return "result";
      if (entry)
        return entry.value.model.some(
          (m) => Array.isArray(m.content) && m.content.some((c) => c.type === "toolCall"),
        )
          ? "call"
          : "answer";
      if (
        liveDocument !== undefined &&
        frame.writes.length &&
        frame.writes.every((w) => w.type === "document.change" && w.id === liveDocument)
      )
        return "live";
      return "other";
    }),
    "seal",
  ];
}
function runs(logs, event, wanted) {
  const byTurn = new Map();
  for (const line of logs.split("\n")) {
    if (!line.startsWith('{"event":"' + event + '",')) continue;
    const item = JSON.parse(line);
    if (!wanted.has(item.turn)) continue;
    assert(!byTurn.has(item.turn), "Duplicate timing block");
    byTurn.set(item.turn, item);
  }
  assert.equal(byTurn.size, wanted.size);
  return byTurn;
}
function percentiles(samples) {
  samples.sort((a, b) => a - b);
  return Object.fromEntries(
    [50, 95, 99].map((q) => ["p" + q, samples[Math.ceil((samples.length * q) / 100) - 1]]),
  );
}
export function reportMessageQueue(ids, frames, projectorLogs, workerLogs, partitionRecords) {
  const kinds = categories(frames),
    wanted = new Set(ids);
  const projected = runs(projectorLogs, "fixture.projected_messages", wanted);
  const published = runs(workerLogs, "fixture.published_messages", wanted);
  const groups = new Map(),
    lanes = new Map();
  let peakBuffered = 0;
  for (const [turn, p] of projected) {
    const w = published.get(turn);
    assert.equal(w.acks.length, kinds.length);
    assert.equal(p.records.length, kinds.length);
    assert.equal(p.partitionRecords, partitionRecords);
    peakBuffered = Math.max(peakBuffered, p.peakBuffered);
    if (!lanes.has(p.partition))
      lanes.set(p.partition, { firstSeal: Infinity, calls: [], ackToQueue: [] });
    const lane = lanes.get(p.partition);
    for (const [i, row] of p.records.entries()) {
      const [seq, offset, queued, batch, end, admitted] = row;
      const kind = kinds[i];
      assert.equal(seq, kind === "seal" ? -1 : i);
      if (i) assert(offset > p.records[i - 1][1]);
      assert(queued <= batch && batch <= end);
      const ack = w.base + w.acks[i] - p.base;
      if (["call", "result", "answer", "seal"].includes(kind)) assert.equal(admitted, 1);
      if (kind === "seal") lane.firstSeal = Math.min(offset, lane.firstSeal);
      if (kind === "call") lane.calls.push(offset);
      if (["call", "result", "answer"].includes(kind)) lane.ackToQueue.push(queued - ack);
      if (!groups.has(kind))
        groups.set(kind, { ackToQueue: [], queueToBatch: [], batchToDone: [], ackToDone: [] });
      const g = groups.get(kind);
      g.ackToQueue.push(queued - ack);
      g.queueToBatch.push(batch - queued);
      g.batchToDone.push(end - batch);
      g.ackToDone.push(end - ack);
    }
  }
  const stats = Object.fromEntries(
    [...groups].map(([kind, g]) => {
      // Rank once before sorting each marginal distribution. The means decompose
      // the same slow records, including any overlap with producer acknowledgements.
      const slow = g.ackToDone
        .map((_, i) => i)
        .sort((a, b) => g.ackToDone[b] - g.ackToDone[a])
        .slice(0, Math.ceil(g.ackToDone.length / 100));
      const meanSlowest = Object.fromEntries(
        Object.entries(g).map(([k, v]) => [
          k,
          Number((slow.reduce((sum, i) => sum + v[i], 0) / slow.length).toFixed(1)),
        ]),
      );
      return [
        kind,
        {
          n: g.ackToQueue.length,
          meanSlowest,
          ...Object.fromEntries(Object.entries(g).map(([k, v]) => [k, percentiles(v)])),
        },
      ];
    }),
  );
  console.log(
    JSON.stringify({
      event: "fixture.message_queue_summary",
      partitionRecords,
      peakBuffered,
      stats,
      lanes: [...lanes]
        .sort(([a], [b]) => a - b)
        .map(([partition, v]) => ({
          partition,
          callsAfterFirstSeal: v.calls.filter((o) => o > v.firstSeal).length,
          visibleAckToQueue: percentiles(v.ackToQueue),
        })),
    }),
  );
}
