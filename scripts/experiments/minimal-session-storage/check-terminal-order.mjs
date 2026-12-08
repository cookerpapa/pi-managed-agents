import { browserPosition } from "./check-stop-position.mjs";
import { decodeWorkspaceFact } from "./workspace-operations.mjs";
import { verifyRetainedSuffix } from "./verify-retained-suffix.mjs";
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
  admin,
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
          const { fact } = decodeWorkspaceFact(record.value);
          const key = fact.kind === "execution_seal" && !fact.recover ? "control.stop" : fact.kind;
          if (fact.scope?.sessionId === session && !events.has(key))
            events.set(key, {
              offset: record.offset,
              scope: fact.scope,
              wire: record.value,
              id: fact.factId,
            });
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
    if (stop) {
      const receipt = await api.stopSession(session, await browserPosition(api, session));
      const observed = await until(
        "control-issued Stop in the blocked partition",
        () => observe("control.stop"),
        15000,
      );
      assert.equal(observed.id, receipt.controlRequestId);
      assert(observed.offset > forced.offset);
    }
    await held.query("commit");
    holding = false;
    const result = await until(
      "both boundary records projected",
      async () =>
        (
          await pool.query(
            `select t.state,t.output_seal_offset,l.writer_seal_offset,m.content::jsonb->>'outcome' as seal_outcome,m.source_offset as history_offset,
        (select count(*)::int from pma_segments.messages b where b.flow_id=t.flow_id and b.role='pma.writer-seal' and b.source_generation=l.fencing_token) as seals,
        l.tool_bindings_closed_at is not null as revoked,l.writer_failed_at is not null as expired,m.content::jsonb#>>'{terminal,type}' as type
        from pma_segments.turns t join public.session_leases l on l.lease_id=$2
        join pma_segments.messages m on m.flow_id=t.flow_id and m.role='pma.writer-seal' and m.source_generation=l.fencing_token
          and m.source_topic=$3 and m.source_partition=$4 and m.commit_seq is null and m.entry_id is null
        join pma_segments.messages late on late.flow_id=t.flow_id and late.tenant_id=t.tenant_id and late.source_topic=$3 and late.source_partition=$4 and late.source_offset=$5
          and late.role='pma.late-seal' and late.content::jsonb->>'reason'='writer_already_sealed'
          and late.content::jsonb->>'effectiveSealId'=t.output_seal_id::text
        where t.id=$1 and l.released_at is not null`,
            [done.scope.turnId, done.scope.writerId, topic, partition, forced.offset],
          )
        ).rows[0],
      20000,
    );
    assert.deepEqual(result, {
      state: "completed",
      output_seal_offset: String(done.offset),
      writer_seal_offset: String(done.offset),
      seals: 1,
      seal_outcome: "completed",
      history_offset: String(done.offset),
      revoked: true,
      expired: true,
      type: "turn.completed",
    });
    // The expiry publisher can repeat its immutable offer before projection.
    // The group must advance while the original late-seal row stays unique.
    const publisher = new kafkaNative.KafkaJS.Kafka({
      kafkaJS: { brokers, logLevel: kafkaNative.KafkaJS.logLevel.NOTHING },
    }).producer({ kafkaJS: { acks: -1 } });
    await publisher.connect();
    let high;
    try {
      const [ack] = await publisher.send({
        topic,
        messages: [{ partition, key: session, value: forced.wire }],
      });
      high = BigInt(ack.baseOffset) + 1n;
    } finally {
      await publisher.disconnect();
    }
    await until(
      "duplicate seal consumed",
      async () => {
        const [group] = await admin.fetchOffsets({
          groupId: topic + "-projector",
          topics: [topic],
          requireStableOffsets: true,
        });
        const p = group?.partitions.find((p) => p.partition === partition);
        return p && BigInt(p.offset) >= high;
      },
      15000,
    );
    const retained = (
      await pool.query("select pma_segments.retained_projection_next($1,$2) as position", [
        topic,
        partition,
      ])
    ).rows[0].position;
    assert(BigInt(retained) < high);
    const suffix = await verifyRetainedSuffix(
      brokers,
      topic,
      [{ partition, high: String(high), retained }],
      pool,
    );
    assert(
      suffix.some(
        (r) => BigInt(r[1]) === high - 1n && r[2] === "execution_seal" && r[3] === "pma.late-seal",
      ),
    );
    console.log(
      JSON.stringify({
        event: "session.terminal.order",
        normal: done.offset,
        groupEnd: String(high),
        retainedEnd: retained,
        verifiedDuplicates: suffix.length,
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
