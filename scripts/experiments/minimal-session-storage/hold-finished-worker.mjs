// Fault injection mounted only into Worker A by the serving acceptance driver.
import { KafkaWorkerProducer } from "@pi-cloud/event-log";
import { writeFile } from "node:fs/promises";

const append = KafkaWorkerProducer.prototype.append;
KafkaWorkerProducer.prototype.append = async function (partition, record) {
  const fact = JSON.parse(record.value);
  if (fact.kind === "work_finished" && fact.terminal.type === "turn.completed") {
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
