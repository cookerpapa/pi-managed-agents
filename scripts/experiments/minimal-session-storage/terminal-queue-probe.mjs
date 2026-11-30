// Only mounted in the disposable serving fixture. Record local arrival time by
// buffer identity; queued payloads are never copied or kept alive by the probe.
import { AsyncLocalStorage } from "node:async_hooks";
import pg from "pg";
import { performance } from "node:perf_hooks";
import { PartitionPrefetch } from "../../../packages/event-log/src/partition-prefetch.ts";
import { KafkaPartitionReader } from "../../../packages/event-log/src/kafka-partition-reader.ts";
import { IndependentSessionRuntime } from "./independent-session-runtime.mjs";
const arrival = new WeakMap(),
  batches = new Map();
const now = () => performance.timeOrigin + performance.now();
// The finite test retains timestamp pairs only. Merge overlapping SQL calls
// in a single partition batch so concurrent calls count as wall time just once.
const scope = new AsyncLocalStorage(),
  sqlByPartition = new Map();
const query = pg.Client.prototype.query;
pg.Client.prototype.query = function (...args) {
  const active = scope.getStore();
  const start = now();
  const result = query.apply(this, args);
  if (active && !active.closed && typeof result?.then === "function") {
    if (active.queries++ === 0) active.sqlStart = start;
    const finish = () => {
      if (--active.queries === 0 && !active.closed) active.spans.push([active.sqlStart, now()]);
    };
    result.then(finish, finish);
  }
  return result;
};
function overlap(spans, from, to) {
  let ms = 0;
  for (let i = spans.length - 1; i >= 0; i--) {
    const [start, end] = spans[i];
    if (end <= from) break;
    ms += Math.max(0, Math.min(end, to) - Math.max(start, from));
  }
  return ms;
}
const push = PartitionPrefetch.prototype.push;
PartitionPrefetch.prototype.push = function (message, ...args) {
  if (message.value && message.topic === process.env.PI_CLOUD_SEGMENT_TOPIC)
    arrival.set(message.value, now());
  return push.call(this, message, ...args);
};
const run = KafkaPartitionReader.prototype.run;
KafkaPartitionReader.prototype.run = function (input) {
  return run.call(this, {
    ...input,
    eachBatch: async (context) => {
      const batch = context.batch;
      if (batch.topic !== process.env.PI_CLOUD_SEGMENT_TOPIC) return input.eachBatch(context);
      let spans = sqlByPartition.get(batch.partition);
      if (!spans) sqlByPartition.set(batch.partition, (spans = []));
      const active = { start: now(), batch, closed: false, queries: 0, sqlStart: 0, spans };
      batches.set(batch.partition, active);
      try {
        return await scope.run(active, () => input.eachBatch(context));
      } finally {
        if (active.queries) active.spans.push([active.sqlStart, now()]);
        active.closed = true;
        if (batches.get(batch.partition) === active) batches.delete(batch.partition);
      }
    },
  });
};
const consume = IndependentSessionRuntime.prototype.consume;
IndependentSessionRuntime.prototype.consume = function (record, ...args) {
  if (record.fact.kind !== "work_finished") return consume.call(this, record, ...args);
  const handler = now(),
    active = batches.get(record.partition);
  const message = active?.batch.messages.find((m) => m.offset === String(record.offset));
  const queued = message?.value && arrival.get(message.value);
  if (queued === undefined) throw Error("No local arrival for the terminal record");
  const earlierSqlBeforeQueue = overlap(active.spans, Date.parse(record.fact.occurredAt), queued);
  return consume.call(this, record, ...args).then((admitted) => {
    const end = now();
    if (admitted)
      console.log(
        JSON.stringify({
          event: "fixture.terminal_stage",
          turn: record.fact.scope.turnId,
          earlierSqlBeforeQueue,
          queued,
          batch: active.start,
          handler,
          end,
        }),
      );
    return admitted;
  });
};
await import("../../../packages/control-plane/src/independent-session-projector-main.mjs");
