// Test-only entry mounted in the profiling run. Observe the same consumer and
// handlers; report partition counts and durations without retaining records.
import { KafkaPartitionReader } from "../../../packages/event-log/src/kafka-partition-reader.ts";
import { performance, PerformanceObserver } from "node:perf_hooks";
const consumers = new Set(),
  lanes = new Map();
function lane(p) {
  if (!lanes.has(p)) lanes.set(p, { batches: 0, records: 0, busyMs: 0, seeks: 0 });
  return lanes.get(p);
}
const run = KafkaPartitionReader.prototype.run;
KafkaPartitionReader.prototype.run = function (input) {
  consumers.add(this);
  return run.call(this, {
    ...input,
    eachBatch: async (batch) => {
      const part = lane(batch.batch.partition),
        started = performance.now();
      try {
        return await input.eachBatch(batch);
      } finally {
        part.batches++;
        part.records += batch.batch.messages.length;
        part.busyMs += performance.now() - started;
      }
    },
  });
};
const seek = KafkaPartitionReader.prototype.seek;
KafkaPartitionReader.prototype.seek = function (position) {
  lane(position.partition).seeks++;
  return seek.call(this, position);
};
let gcMs = 0;
const gc = new PerformanceObserver((items) => {
  for (const item of items.getEntries()) gcMs += item.duration;
});
gc.observe({ entryTypes: ["gc"] });
const timer = setInterval(() => {
  const cpu = process.cpuUsage(),
    elu = performance.eventLoopUtilization();
  console.log(
    JSON.stringify({
      event: "window.reader_sample",
      at: Date.now(),
      cpuMs: (cpu.user + cpu.system) / 1000,
      activeMs: elu.active,
      idleMs: elu.idle,
      gcMs,
      heap: process.memoryUsage().heapUsed,
      buffers: [...consumers].map((c) => c.statistics()),
      lanes: Object.fromEntries(lanes),
    }),
  );
}, 5000);
timer.unref();
await import("../../../packages/control-plane/src/independent-session-projector-main.mjs");
