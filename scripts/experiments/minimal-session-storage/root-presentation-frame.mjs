import { compactFingerprint } from "@pi-cloud/pi-session-postgres/durable";
import assert from "node:assert/strict";
import { applyImmutableBatches } from "@earendil-works/chord/delta";
import { NATIVE_HUMAN_INPUT_DOCUMENT } from "@pi-cloud/protocol";

// Optional root reader metadata. Display-only text never becomes a message row.
export function stableDisplayCoverage(fact) {
  let through;
  for (const { scope, coveredThrough, events } of fact.display) {
    if (scope.sessionId !== fact.scope.sessionId || scope.turnId !== fact.scope.turnId) continue;
    if (coveredThrough !== undefined) through = Math.max(through ?? 0, coveredThrough);
    for (const { event } of events) {
      if (event.type === "tool.started" || event.type === "tool.completed")
        through = Math.max(through ?? 0, event.seq);
    }
  }
  return through;
}

export function foldRootPresentation(view, f, frame, commandHistory = false) {
  const receipts = {},
    requests = {},
    tasks = {},
    submissions = {};
  let doc, latest;
  for (const [ordinal, w] of f.commit.writes.entries()) {
    if (
      commandHistory &&
      w.type === "task" &&
      ["pi.generation", "pi.compaction"].includes(w.value.kind) &&
      w.value.state.status === "running" &&
      w.value.state.checkpoint?.phase === "retry"
    ) {
      const { attempt, until } = w.value.state.checkpoint;
      assert(
        Number.isSafeInteger(attempt) && attempt > 0 && Number.isSafeInteger(until) && until >= 0,
        "Invalid Pi model retry",
      );
      frame.ops.push({
        kind: "model-retry",
        args: [
          f.scope.tenantId,
          f.scope.piSessionId,
          f.scope.runId,
          w.value.conversationId,
          f.commit.seq,
          ordinal,
          w.value.id,
          attempt,
          until,
        ],
        count: 1,
      });
    }
    if (w.type === "document.create" && w.record.kind === "pi-cloud.compact-request") {
      const receipt = w.content.value;
      assert(receipt.runId === f.scope.runId && receipt.requestId === w.record.key);
      latest = receipt.requestId;
      requests[latest] = receipt;
      if (commandHistory) {
        const task = f.commit.writes.find(
          (item) => item.type === "task" && item.value.id === receipt.taskId,
        )?.value;
        assert(
          task?.kind === "pi.compaction" &&
            task.input?.reason === "manual" &&
            task.conversationId === w.record.scope.conversationId,
          "Compact receipt requires its original manual task",
        );
        const instructions = task.input.instructions;
        assert(instructions === undefined || typeof instructions === "string");
        assert.equal(
          receipt.fingerprint,
          compactFingerprint(instructions),
          "Compact instructions do not match their admission receipt",
        );
        frame.ops.push({
          kind: "compact-command",
          args: [
            f.scope.tenantId,
            f.scope.piSessionId,
            f.scope.runId,
            task.conversationId,
            f.commit.seq,
            ordinal,
            receipt.requestId,
            JSON.stringify({ ...receipt, instructions }),
          ],
          count: 1,
        });
      }
    }
    if (
      w.type === "task" &&
      w.value.kind === "pi.compaction" &&
      w.value.input.reason === "manual"
    ) {
      const { status, outcome, checkpoint } = w.value.state;
      if (
        commandHistory &&
        status === "running" &&
        checkpoint?.phase === "summarize" &&
        checkpoint.attempt === 1
      ) {
        const { firstKept, tail } = checkpoint;
        assert(
          Number.isSafeInteger(firstKept) &&
            firstKept > 0 &&
            Number.isSafeInteger(tail) &&
            firstKept <= tail,
          "Invalid selected native compaction range",
        );
        frame.ops.push({
          kind: "compact-range",
          args: [
            f.scope.tenantId,
            f.scope.piSessionId,
            f.scope.runId,
            w.value.conversationId,
            f.commit.seq,
            ordinal,
            w.value.id,
            JSON.stringify({ firstKept, tail }),
          ],
          count: 1,
        });
      }
      const result = outcome?.result;
      tasks[w.value.id] = {
        kind: "pi.compaction",
        state: outcome
          ? {
              status,
              outcome: {
                status: outcome.status,
                ...(result
                  ? { result: { entryId: result.entryId, submissionId: result.submissionId } }
                  : {}),
              },
            }
          : { status },
      };
    }
    if (w.type === "submission" && w.value.requestId?.startsWith("compaction:")) {
      const { status, entry, reason } = w.value;
      submissions[w.value.id] = { status, entry, reason };
    }
    if (w.type === "submission" && w.value.requestId?.startsWith("input-")) {
      const { id, status, entry, reason } = w.value;
      receipts[w.value.requestId] = { id, status, entry, reason };
    }
    if (
      w.type === "document.create" &&
      w.record.kind === NATIVE_HUMAN_INPUT_DOCUMENT &&
      w.record.key === f.scope.runId &&
      w.record.scope.conversationId === 1
    ) {
      view.rootInputDoc = { id: w.record.id, value: w.content.value };
      doc = view.rootInputDoc.value;
    }
    if (w.type === "document.change" && view.rootInputDoc?.id === w.id) {
      doc =
        w.content.kind === "base"
          ? w.content.value
          : applyImmutableBatches(view.rootInputDoc.value, [w.content.ops]);
      view.rootInputDoc = { id: w.id, value: doc };
    }
  }
  if (latest || Object.keys(tasks).length || Object.keys(submissions).length) {
    frame.nativeSeq = f.commit.seq;
    frame.ops.push({
      kind: "root-compact",
      args: [f.scope.tenantId, f.scope.piSessionId, f.scope.runId, f.scope.writerId],
      requests,
      tasks,
      submissions,
      latest,
      count: 1,
    });
    frame.strict = true;
  }
  if (doc)
    assert(
      doc.runId === f.scope.runId && doc.inputs && doc.receipts,
      "Root input metadata changed Run",
    );
  if (doc || Object.keys(receipts).length) {
    frame.nativeSeq = f.commit.seq;
    frame.ops.push({
      kind: "root-input",
      args: [f.scope.tenantId, f.scope.piSessionId, f.scope.runId, f.scope.writerId],
      receipts,
      document: doc ? JSON.stringify(doc) : undefined,
      count: 1,
    });
    frame.strict = true;
  }
}
