// Test-only entry. Timestamp the actual buffered Kafka value without copying it.
// Keep only numerical timings per open Turn. Emit them in one line at its seal.
import { PartitionPrefetch } from "../../../packages/event-log/src/partition-prefetch.ts";
import { KafkaPartitionReader } from "../../../packages/event-log/src/kafka-partition-reader.ts";
import { IndependentSessionRuntime } from "./independent-session-runtime.mjs";

const topic = process.env.PI_CLOUD_SEGMENT_TOPIC;
const partitionRecords = Number(process.env.PMA_FIXTURE_QUEUE_RECORDS);
if (![256, 1024].includes(partitionRecords)) throw Error("Invalid queue comparison arm");
const arrival = new WeakMap(),
  active = new Map(),
  turns = new Map();
let measuredQueue;
const push = PartitionPrefetch.prototype.push;
PartitionPrefetch.prototype.push = function (message, ...args) {
  if (message.topic === topic) {
    if (this !== measuredQueue) {
      // Override only the instance in this disposable Projector, before admission.
      this.limits = { ...this.limits, partitionRecords };
      measuredQueue = this;
    }
    arrival.set(message.value, Date.now());
  }
  return push.call(this, message, ...args);
};
const run = KafkaPartitionReader.prototype.run;
KafkaPartitionReader.prototype.run = function (input) {
  return run.call(this, {
    ...input,
    eachBatch: async (context) => {
      const batch = context.batch;
      if (batch.topic !== topic) return input.eachBatch(context);
      const view = { batch, start: Date.now(), index: 0 };
      active.set(batch.partition, view);
      try {
        return await input.eachBatch(context);
      } finally {
        if (active.get(batch.partition) === view) active.delete(batch.partition);
      }
    },
  });
};
const consume = IndependentSessionRuntime.prototype.consume;
IndependentSessionRuntime.prototype.consume = function (record, ...args) {
  const { fact, partition, offset } = record;
  const turn = fact.scope.turnId;
  const view = active.get(partition),
    message = view?.batch.messages[view.index++];
  if (!message || message.offset !== String(offset)) throw Error("Out-of-order queue sample");
  const queued = arrival.get(message.value);
  if (queued === undefined) throw Error("No local arrival time");
  const finishing = fact.kind === "work_finished";
  const seq = finishing ? -1 : (fact.commit?.seq ?? 0);
  let session = turns.get(turn);
  if (!session) turns.set(turn, (session = { base: queued, records: [] }));
  const { base, records } = session;
  return consume.call(this, record, ...args).then((admitted) => {
    records.push([
      seq,
      Number(offset),
      queued - base,
      view.start - base,
      Date.now() - base,
      Number(admitted),
    ]);
    if (finishing) {
      turns.delete(turn);
      console.log(
        JSON.stringify({
          event: "fixture.projected_messages",
          turn,
          partition,
          base,
          records,
          partitionRecords,
          peakBuffered: measuredQueue.statistics().peakRecords,
        }),
      );
    }
    return admitted;
  });
};
await import("../../../packages/control-plane/src/independent-session-projector-main.mjs");
