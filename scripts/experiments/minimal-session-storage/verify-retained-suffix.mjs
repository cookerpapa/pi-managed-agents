// Inspect only the exceptional suffix after the group has already drained.
// Offsets can also contain Kafka transaction markers invisible to read_committed.
import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import native from "@confluentinc/kafka-javascript";
export async function verifyRetainedSuffix(brokers, topic, distances, pool) {
  const missing = new Map(
    distances.filter((p) => BigInt(p.high) > BigInt(p.retained)).map((p) => [p.partition, p]),
  );
  const length = [...missing.values()].reduce(
    (n, p) => n + Number(BigInt(p.high) - BigInt(p.retained)),
    0,
  );
  assert(length <= 4096, "Unexpectedly large unaccounted retained suffix");
  const tap = new native.KafkaConsumer(
    {
      "metadata.broker.list": brokers.join(","),
      "group.id": "inspect-drained-" + randomUUID(),
      "isolation.level": "read_committed",
      "enable.auto.commit": false,
      "enable.partition.eof": true,
    },
    {},
  );
  const seen = [],
    ends = new Set();
  tap.on("partition.eof", (p) => {
    if (missing.has(p.partition) && BigInt(p.offset) >= BigInt(missing.get(p.partition).high))
      ends.add(p.partition);
  });
  await new Promise((ok, fail) => tap.connect({}, (error) => (error ? fail(error) : ok())));
  try {
    tap.assign(
      [...missing.values()].map((p) => ({
        topic,
        partition: p.partition,
        offset: Number(p.retained),
      })),
    );
    tap.setDefaultConsumeTimeout(50);
    const end = Date.now() + 10000;
    do {
      const batch = await new Promise((ok, fail) =>
        tap.consume(64, (error, records) => (error ? fail(error) : ok(records))),
      );
      for (const m of batch) {
        const limit = BigInt(missing.get(m.partition).high);
        if (BigInt(m.offset) >= limit) {
          ends.add(m.partition);
          continue;
        }
        const f = JSON.parse(m.value.toString());
        assert(
          ["execution_seal", "work_finished"].includes(f.kind),
          "Missing retained source for " + f.kind + " at " + m.partition + "/" + m.offset,
        );
        assert.equal(f.scope.turnId, f.scope.runId);
        assert.equal(f.scope.piSessionId, f.scope.sessionId);
        if (f.kind === "execution_seal") assert.equal(f.recover, true);
        const matches = await pool.query(
          `select role from pma_segments.messages where run_id=$1 and tenant_id=$2
          and source_topic=$3 and source_partition=$4 and source_offset<$5 and role in ('pma.writer-seal','pma.late-seal')
          and content::jsonb->>'sealId'=$6 and content::jsonb->>'sessionId'=$7 and (content::jsonb->>'fencingToken')::bigint=$8
          and coalesce(sealed_writer_id::text,content::jsonb->>'writerId')=$9 and content::jsonb->>'occurredAt'=$10
          and case when role='pma.late-seal' then content::jsonb->>'kind'=$11
            when $11='execution_seal' then content::jsonb->>'outcome'='worker_lost'
            else (content::jsonb->>'nativeSequence')::bigint=$13::bigint end
          and ($11<>'work_finished' or content::jsonb->>'nativeTerminal'=$12)`,
          [
            f.scope.runId,
            f.scope.tenantId,
            topic,
            m.partition,
            m.offset,
            f.factId,
            f.scope.sessionId,
            f.scope.fencingToken,
            f.scope.writerId,
            f.occurredAt,
            f.kind,
            f.terminal?.type ?? null,
            f.nativeSequence ?? null,
          ],
        );
        assert(matches.rows.length, "Suffix boundary lacks an earlier matching receipt");
        seen.push([m.partition, m.offset, f.kind, matches.rows[0].role]);
        if (BigInt(m.offset) + 1n === limit) ends.add(m.partition);
      }
    } while (ends.size < missing.size && Date.now() < end);
    assert.equal(ends.size, missing.size, "Tail inspection did not reach the captured end");
    return seen;
  } finally {
    await new Promise((ok) => tap.disconnect(() => ok()));
  }
}
