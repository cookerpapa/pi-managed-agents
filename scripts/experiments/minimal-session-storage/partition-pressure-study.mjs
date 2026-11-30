// Preloaded partition, bounded queue, fixed handler latency. No DB or model.
import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { setTimeout as delay } from "node:timers/promises";
import native from "@confluentinc/kafka-javascript";
import { KafkaPartitionReader } from "../../../packages/event-log/src/kafka-partition-reader.ts";
import {
  PartitionPrefetch,
  DEFAULT_PREFETCH_LIMITS,
} from "../../../packages/event-log/src/partition-prefetch.ts";
import { testKafka } from "../../lib/test-kafka.mjs";

const kafka = await testKafka({}),
  topic = "pma.pressure." + randomUUID(),
  count = 3072;
const client = new native.KafkaJS.Kafka({
  kafkaJS: { brokers: kafka.brokers, logLevel: native.KafkaJS.logLevel.NOTHING },
});
const admin = client.admin(),
  producer = client.producer();
try {
  await admin.connect();
  await producer.connect();
  await admin.createTopics({ topics: [{ topic, numPartitions: 2, replicationFactor: 3 }] });
  for (let offset = 0; offset < count; offset += 128) {
    await producer.send({
      topic,
      messages: Array.from({ length: 128 }, (_, i) => ({
        partition: 0,
        value: String(offset + i),
      })),
    });
  }
  await producer.send({ topic, messages: [{ partition: 1, value: "peer" }] });
  if (process.argv.includes("--compare-queues"))
    for (const split of [false, true, true, false]) await trial(256, split);
  else for (const limit of [256, 128, 512, 256]) await trial(limit);
} finally {
  await producer.disconnect();
  await admin.disconnect();
  await kafka.close();
}

async function trial(limit, split) {
  const marker = randomUUID();
  let peerSent,
    peerReceived,
    held = false,
    peerDuringHold = false;
  const comparing = split !== undefined;
  const opts = { ...DEFAULT_PREFETCH_LIMITS, partitionRecords: limit };
  const all = Promise.withResolvers(),
    resumeDelays = [];
  const originalResume = native.KafkaConsumer.prototype.resume,
    originalPush = PartitionPrefetch.prototype.push;
  let resumed,
    first,
    peer = false,
    handled = 0,
    handlerMs = 0,
    pauses = 0;
  const originalPause = native.KafkaConsumer.prototype.pause;
  native.KafkaConsumer.prototype.pause = function (parts) {
    if (parts.some((p) => p.topic === topic && p.partition === 0)) pauses++;
    return originalPause.call(this, parts);
  };
  native.KafkaConsumer.prototype.resume = function (parts) {
    if (parts.some((p) => p.topic === topic && p.partition === 0)) resumed = performance.now();
    return originalResume.call(this, parts);
  };
  PartitionPrefetch.prototype.push = function (message, ...args) {
    if (message.topic === topic && message.partition === 0 && resumed !== undefined) {
      resumeDelays.push(performance.now() - resumed);
      resumed = undefined;
    }
    return originalPush.call(this, message, ...args);
  };
  const reader = new KafkaPartitionReader({
    topic,
    brokers: kafka.brokers,
    groupId: randomUUID(),
    clientId: "pressure-study",
    prefetch: opts,
    cooperative: comparing,
    ...(split ? { nativeQueuePartitions: 2 } : {}),
    batchRead: true,
    readyPrefixes: true,
    readyPrefixLimit: 16,
    logger: { error: () => {} },
    rebalance: async (err, assigned, fn) => {
      if (err.code === native.CODES.ERRORS.ERR__ASSIGN_PARTITIONS)
        fn.assign(assigned.map((a) => ({ ...a, offset: 0 })));
      else fn.unassign(assigned);
    },
    onPosition() {},
  });
  try {
    await reader.connect();
    await reader.subscribe({ topics: [topic] });
    await reader.run({
      eachBatch: async ({ batch }) => {
        if (batch.partition === 1) {
          peer = true;
          if (batch.messages.some((m) => m.value.toString() === marker)) {
            peerReceived = performance.now();
            peerDuringHold = held;
          }
        } else {
          if (comparing && first === undefined) {
            first = performance.now();
            held = true;
            // Publish to the other partition after the busy handler is occupied.
            await delay(120);
            peerSent = performance.now();
            await producer.send({ topic, messages: [{ partition: 1, value: marker }] });
            await delay(1500);
            held = false;
          }
          first ??= performance.now();
          const started = performance.now();
          await delay(6);
          for (const m of batch.messages) {
            assert.equal(Number(m.offset), handled);
            assert.equal(m.value.toString(), String(handled++));
          }
          handlerMs += performance.now() - started;
        }
        if (handled === count && peer) all.resolve();
      },
    });
    await Promise.race([
      all.promise,
      delay(60000, undefined, { ref: false }).then(() => {
        throw Error("reader did not drain");
      }),
    ]);
    assert.equal(handled, count);
    assert(peer);
    if (comparing)
      assert(peerDuringHold, "Peer delivery must complete with the hot handler still held");
    if (split) assert.equal(pauses, 0);
    assert(reader.statistics().peakRecords <= limit + 5);
    const elapsed = performance.now() - first;
    resumeDelays.sort((a, b) => a - b);
    console.log(
      JSON.stringify({
        limit,
        ...(comparing
          ? {
              split,
              peerDuringHold,
              peerMs: peerReceived - peerSent,
              peakRecords: reader.statistics().peakRecords,
            }
          : {}),
        handled,
        peer,
        pauses,
        resumesWithData: resumeDelays.length,
        resumeMedianMs: resumeDelays[Math.floor(resumeDelays.length / 2)],
        resumeTotalMs: resumeDelays.reduce((a, b) => a + b, 0),
        handlerMs,
        elapsed,
        rawPerSecond: (1000 * handled) / elapsed,
      }),
    );
  } finally {
    await reader.disconnect();
    native.KafkaConsumer.prototype.resume = originalResume;
    native.KafkaConsumer.prototype.pause = originalPause;
    PartitionPrefetch.prototype.push = originalPush;
  }
}
