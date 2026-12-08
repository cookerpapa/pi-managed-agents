// Fault injection mounted only into Worker A by the serving acceptance driver.
import { writeFileSync } from "node:fs";
import { KafkaToolReplyMailbox, KafkaWorkerProducer } from "@pi-cloud/event-log";
import { writeFile, access } from "node:fs/promises";
import { setTimeout as delay } from "node:timers/promises";
import { SegmentMailReader } from "./segment-mail-reader.mjs";
const observeWait = process.env.PMA_FIXTURE_OBSERVE_WAITER === "1";
if (observeWait) {
  const resume = KafkaToolReplyMailbox.prototype.resumeWait;
  KafkaToolReplyMailbox.prototype.resumeWait = function (operation, reference, signal) {
    const waiter = resume.call(this, operation, reference, signal);
    writeFileSync("/tmp/original-wait.json", JSON.stringify({ operation, reference }));
    return waiter;
  };
}
const followupCut = process.env.PMA_FIXTURE_FOLLOWUP_CUT;
let selected;
if (followupCut) {
  const original = SegmentMailReader.prototype.selectAt;
  SegmentMailReader.prototype.selectAt = async function (scope, at, ...rest) {
    if (at !== "yield" || selected) return original.call(this, scope, at, ...rest);
    await writeFile("/tmp/before-yield", scope.turnId);
    while (true) {
      try {
        await access("/tmp/allow-yield");
        break;
      } catch (e) {
        if (e.code !== "ENOENT") throw e;
      }
      await delay(20);
    }
    selected = await original.call(this, scope, at, ...rest);
    if (!selected) throw Error("Missing follow-up at controlled boundary");
    if (followupCut === "before-answer") return holdFollowup(scope);
    return selected;
  };
}
async function holdFollowup(scope) {
  await writeFile(
    "/tmp/followup-cut.json",
    JSON.stringify({ turn: scope.turnId, writer: scope.writerId, input: selected.id }),
  );
  return new Promise(() => {});
}
const holdInput = process.env.PMA_FIXTURE_STOP_BEFORE_INPUT === "1";
if (holdInput) {
  const select = SegmentMailReader.prototype.selectAt;
  SegmentMailReader.prototype.selectAt = async function (scope, at, ...args) {
    if (at === "start") {
      await writeFile("/tmp/held-before-input.json", JSON.stringify({ turn: scope.turnId }));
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
  if (observeWait) return append.call(this, partition, record);
  const fact = JSON.parse(record.value);
  if (followupCut) {
    const result = await append.call(this, partition, record);
    if (
      selected &&
      fact.commit?.writes.some((w) =>
        followupCut === "after-answer"
          ? w.type === "entry" && w.value.kind === "pi.assistant"
          : followupCut === "after-placement" &&
            w.type === "submission" &&
            w.value.requestId === selected.id &&
            w.value.status === "placed",
      )
    )
      return holdFollowup(fact.scope);
    return result;
  }
  if (process.env.PMA_FIXTURE_STOP_AT_PLACEMENT === "1") {
    const result = await append.call(this, partition, record);
    if (fact.commit?.writes.some((w) => w.type === "submission" && w.value.status === "placed")) {
      await writeFile("/tmp/held-before-input.json", JSON.stringify({ turn: fact.scope.turnId }));
      for (;;) {
        try {
          await access("/tmp/release-before-input");
          break;
        } catch (e) {
          if (e.code !== "ENOENT") throw e;
        }
        await delay(25);
      }
    }
    return result;
  }
  const proposalTool = process.env.PMA_FIXTURE_HOLD_PROPOSAL;
  if (proposalTool) {
    await append.call(this, partition, record);
    if (
      fact.commit?.writes.some(
        (w) =>
          w.type === "entry" &&
          w.value.model?.some(
            (m) =>
              m.role === "assistant" &&
              m.content.some((b) => b.type === "toolCall" && b.name === proposalTool),
          ),
      )
    )
      return new Promise(() => {});
    return;
  }
  if (
    !holdInput &&
    fact.kind === "work_finished" &&
    (fact.terminal.type === "turn.completed" ||
      fact.terminal.payload.code === "workspace_directory_missing" ||
      fact.terminal.payload.code === "development_machine_faulted") &&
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
