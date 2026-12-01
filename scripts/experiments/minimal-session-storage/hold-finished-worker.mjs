// Fault injection mounted only into Worker A by the serving acceptance driver.
import { KafkaWorkerProducer } from "@pi-cloud/event-log";
import { writeFile, access } from "node:fs/promises";
import { setTimeout as delay } from "node:timers/promises";
import { SegmentMailReader } from "./segment-mail-reader.mjs";
const holdInput = process.env.PMA_FIXTURE_STOP_BEFORE_INPUT === "1";
if (holdInput) {
  const select = SegmentMailReader.prototype.selectAt;
  SegmentMailReader.prototype.selectAt = async function (scope, at, ...args) {
    if (at === "start") {
      await writeFile("/tmp/held-before-input.json", JSON.stringify({ turn: scope.runId }));
      for (;;) {
        try {
          await access("/tmp/release-before-input");
          break;
        } catch (error) {
          if (error.code !== "ENOENT") throw error;
        }
        await delay(25);
      }
    }
    return select.call(this, scope, at, ...args);
  };
}

const append = KafkaWorkerProducer.prototype.append;
KafkaWorkerProducer.prototype.append = async function (partition, record) {
  const fact = JSON.parse(record.value);
  if (
    !holdInput &&
    fact.kind === "work_finished" &&
    fact.terminal.type === "turn.completed" &&
    !(
      process.env.PMA_FIXTURE_HOLD_CHAT_FINISH === "1" &&
      fact.terminal.payload.stopReason.startsWith("compact_")
    )
  ) {
    await writeFile(
      "/tmp/held-terminal.json",
      JSON.stringify({
        turn: fact.scope.turnId,
        writer: fact.scope.writerId,
        seal: fact.factId,
        sequence: fact.nativeSequence,
        terminal: fact.terminal.type,
      }),
    );
    return new Promise(() => {});
  }
  return append.call(this, partition, record);
};
await import("../../../packages/supervisor-host/src/independent-session-worker-main.mjs");
