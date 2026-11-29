import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import kafkaNative from "@confluentinc/kafka-javascript";
import { kafkaProducerLane } from "@pi-cloud/runtime-core/kafka-accepted-fact";

export async function checkTerminalOrder({
  api,
  pool,
  session,
  partitions,
  topic,
  brokers,
  fake,
  startWorker,
  until,
  stop,
}) {
  const partition = kafkaProducerLane(session, partitions);
  const tap = new kafkaNative.KafkaConsumer(
    {
      "metadata.broker.list": brokers.join(","),
      "group.id": "terminal-check-" + randomUUID(),
      "enable.auto.commit": false,
    },
    {},
  );
  await new Promise((ok, fail) => tap.connect({}, (error) => (error ? fail(error) : ok())));
  tap.setDefaultConsumeTimeout(100);
  const events = new Map();
  const held = await pool.connect();
  let holding = false;
  try {
    tap.assign([{ topic, partition, offset: 0 }]);
    await startWorker(0);
    await api.acceptTurn(
      session,
      fake.prompt("delayed_finish", { firstByteMs: 4000 }),
      "turn:" + randomUUID(),
    );
    await until("model request in flight", () => fake.metrics().inflight > 0, 15000);
    await held.query("begin");
    holding = true;
    // Hold only canonical history writes so the independent expiry controller
    // can still observe the lease and publish the competing seal.
    await held.query("lock table pma_segments.messages in share mode");
    const observe = async (kind) => {
      if (!events.has(kind)) {
        const messages = await new Promise((ok, fail) =>
          tap.consume(64, (e, rows) => (e ? fail(e) : ok(rows))),
        );
        for (const record of messages) {
          const fact = JSON.parse(record.value.toString());
          if (fact.scope?.sessionId === session && !events.has(fact.kind))
            events.set(fact.kind, { offset: record.offset, scope: fact.scope });
        }
      }
      return events.get(kind);
    };
    const done = await until(
      "normal terminal accepted by Kafka",
      () => observe("work_finished"),
      20000,
    );
    const forced = await until(
      "later expiry seal in the same partition",
      () => observe("execution_seal"),
      60000,
    );
    assert.equal(done.scope.writerId, forced.scope.writerId);
    assert(done.offset < forced.offset);
    if (stop) await api.cancelTurn(session, done.scope.turnId, "stop:" + randomUUID());
    await held.query("commit");
    holding = false;
    const result = await until(
      "both boundary records projected",
      async () =>
        (
          await pool.query(
            `select t.state,t.output_seal_offset,l.writer_seal_offset,m.content::jsonb->>'outcome' as seal_outcome,m.source_offset as history_offset,
        (select count(*)::int from pma_segments.messages b where b.run_id=t.id and b.sealed_writer_id=l.lease_id) as seals,
        l.tool_bindings_closed_at is not null as revoked,l.writer_failed_at is not null as expired,e.type
        from pma_segments.turns t join public.session_leases l on l.lease_id=$2
        join pma_segments.messages m on m.run_id=t.id and m.sealed_writer_id=l.lease_id and m.role='pma.writer-seal'
          and m.source_topic=$3 and m.source_partition=$4 and m.commit_seq is null and m.entry_id is null
        join pma_segments.session_terminal_events e on e.event_id=t.output_seal_id
        join pma_segments.messages late on late.run_id=t.id and late.source_topic=$3 and late.source_partition=$4 and late.source_offset=$5
          and late.role='pma.late-seal' and late.content::jsonb->>'reason'='writer_already_sealed'
          and late.content::jsonb->>'effectiveSealId'=t.output_seal_id::text
        where t.id=$1 and l.released_at is not null`,
            [done.scope.turnId, done.scope.writerId, topic, partition, forced.offset],
          )
        ).rows[0],
      20000,
    );
    assert.deepEqual(result, {
      state: stop ? "cancelled" : "completed",
      output_seal_offset: String(done.offset),
      writer_seal_offset: String(done.offset),
      seals: 1,
      seal_outcome: stop ? "cancelled" : "completed",
      history_offset: String(done.offset),
      revoked: true,
      expired: true,
      type: stop ? "turn.cancelled" : "turn.completed",
    });
    console.log(
      JSON.stringify({
        event: "session.terminal.order",
        normal: done.offset,
        expiry: forced.offset,
        ...result,
      }),
    );
  } finally {
    if (holding) await held.query("rollback");
    held.release();
    await new Promise((resolve) => tap.disconnect(() => resolve()));
  }
}
