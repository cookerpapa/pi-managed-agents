import native from "@confluentinc/kafka-javascript";
import { ExecutionLogTopic } from "../../../packages/runtime-core/src/execution-log-topic.ts";
import { isDeepStrictEqual } from "node:util";

// The one-time boundary belongs to the drained installation. The observing
// process itself never reads or commits offsets in the Session consumer group.
export async function recordObserverCutover(db, config) {
  if ((await db.query("select observer_cutover from installation")).rows[0]?.observer_cutover)
    return;
  const { topic, partitions, brokers } = config;
  const keys = Array.from({ length: partitions }, (_, n) => n);
  const group = topic + "-projector";
  const source = new ExecutionLogTopic(
    {
      ...config,
      independentSessionLog: true,
      replicas: Number(process.env.PI_CLOUD_KAFKA_REPLICAS ?? 3),
      clientId: "pma-observation-cutover",
    },
    7 * 24 * 60 * 60 * 1000,
  );
  const { Kafka, logLevel } = native.KafkaJS;
  const admin = new Kafka({
    kafkaJS: { brokers, clientId: "pma-observation-drain", logLevel: logLevel.NOTHING },
  }).admin();
  try {
    await source.start();
    const assertOffline = async () => {
      if ((await source.partitionOwners(group)).size)
        throw Error("Stop the drained Session Projectors before enabling unified observation");
    };
    await assertOffline();
    const sourceId = await source.identity();
    const ends = await source.partitionOffsets(keys, "latest");
    const starts = await source.partitionOffsets(keys, "earliest");
    const offsets = ends[sourceId];
    if (!offsets || !starts[sourceId])
      throw Error("Session source changed during observer cutover");
    const populated = keys.filter((part) => BigInt(offsets[part]) > BigInt(starts[sourceId][part]));
    if (populated.length) {
      await admin.connect();
      const [saved] = await admin.fetchOffsets({ groupId: group, topics: [topic] });
      const committed = new Map(
        (saved?.partitions ?? []).map((part) => [part.partition, part.offset]),
      );
      if (populated.some((part) => BigInt(committed.get(part) ?? "-1") < BigInt(offsets[part])))
        throw Error(
          "Drain the old Session dispatch consumer through the broker end before enabling unified observation",
        );
    }
    await db.query(
      "lock table control_seal_positions,history_prune_requests,subagent_deliveries in share row exclusive mode",
    );
    const { rowCount } = await db.query(
      `select from messages m left join control_seal_positions p
      on p.topic=m.source_topic and p.partition=m.source_partition
      where m.source_topic=$1 and (m.role='pma.history-prune' or m.sealed_writer_id is not null
        or (m.role='pma.late-seal' and m.content::jsonb->>'outcome'='cancelled')
        or m.source_input_id is not null or m.compact_request_id is not null)
        and m.source_offset>coalesce(p.through_offset,-1)
      union all select from history_prune_requests where settled_at is null
      union all select from subagent_deliveries where not sent limit 1`,
      [topic],
    );
    if (rowCount)
      throw Error(
        "Drain the old control observer and reply registrations before enabling unified observation",
      );
    const { rowCount: historyBeyondBroker } = await db.query(
      `select from messages m
      where source_topic=$1 and source_offset >= ($2::jsonb->>source_partition::text)::bigint limit 1`,
      [topic, JSON.stringify(offsets)],
    );
    if (historyBeyondBroker) throw Error("Session broker ends before retained history");
    await assertOffline();
    if (!isDeepStrictEqual(await source.partitionOffsets(keys, "latest"), ends))
      throw Error("Session source changed during observer cutover");
    await db.query("set local synchronous_commit=on");
    await db.query("update installation set observer_cutover=$1::jsonb", [
      JSON.stringify({ sourceId, offsets }),
    ]);
  } finally {
    await Promise.allSettled([admin.disconnect(), source.close()]);
  }
}
