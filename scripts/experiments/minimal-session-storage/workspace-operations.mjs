// Candidate Worker wire. Native writes and the logical operation share one
// record. Neither the intent nor the Worker-side replay reader needs a route.
import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import {
  isControlToolName,
  isSessionCommandTool,
  durableToolIntent,
  durableToolState,
  parseToolReplyRecovery,
} from "@pi-cloud/protocol";
import {
  decodeSessionLogEnvelope,
  encodeSessionLogFact,
} from "../../../packages/runtime-core/src/kafka-accepted-fact.ts";

const metadata = new WeakMap();
const uuid = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;
function fields(object, keys) {
  assert.deepEqual(
    Object.keys(object).sort(),
    keys.toSorted(),
    "Unexpected Workspace operation fields",
  );
}
function checkShape(op) {
  if (op.action === "execute") {
    const extra = op.previousWorkspaceInstance === undefined ? [] : ["previousWorkspaceInstance"];
    if (extra.length)
      assert(
        typeof op.previousWorkspaceInstance === "string" &&
          /^[0-9a-f]{64}$/.test(op.previousWorkspaceInstance),
      );
    fields(op, [
      "action",
      "operationId",
      "taskId",
      "reply",
      "timeoutMs",
      "maximumOutputBytes",
      ...extra,
    ]);
    fields(op.reply, ["topic", "partition", "offset", "deadlineAt", "toolName", "toolCallId"]);
  } else if (op.action === "cancel") fields(op, ["action", "operationId", "taskId"]);
  else {
    assert.equal(op.action, "probe");
    fields(op, ["action", "operationId", "taskId", "conversationId"]);
  }
}
export function isMcpReference(t) {
  return (
    t?.target === "control" &&
    t.implementation?.catalogScope?.startsWith("mcp:") &&
    t.implementation.replay === "never" &&
    t.replyRecovery &&
    t.contextAnchor === null &&
    t.bindingId === undefined &&
    t.environment === undefined
  );
}
export function isOrdinaryHostReference(t) {
  return (
    t?.target === "control" &&
    !!t.implementation &&
    !t.implementation.catalogScope &&
    !t.toolName.startsWith("mcp_") &&
    !isControlToolName(t.toolName) &&
    !isSessionCommandTool(t.toolName) &&
    !t.environment &&
    !t.bindingId &&
    t.contextAnchor === null &&
    !t.replyRecovery &&
    !t.recovery &&
    !t.sourceDocumentId
  );
}
function logicalControlReference(t) {
  if (isOrdinaryHostReference(t) || isMcpReference(t)) return true;
  return (
    t?.target === "control" &&
    (isControlToolName(t.toolName) || (isSessionCommandTool(t.toolName) && !!t.implementation)) &&
    t.bindingId === undefined &&
    t.environment === undefined &&
    (t.implementation === undefined ||
      (isSessionCommandTool(t.toolName) && !t.implementation.catalogScope && !t.replyRecovery))
  );
}
function checkSelection(value) {
  fields(value, ["generation", "releaseId"]);
  assert(
    Number.isSafeInteger(value.generation) &&
      value.generation > 0 &&
      typeof value.releaseId === "string" &&
      value.releaseId.length > 0 &&
      value.releaseId.length <= 256,
  );
}
export function encodeWorkspaceFact(fact) {
  const { workspaceOperations, catalogSelection, ...base } = fact;
  assert(
    (base.tools ?? []).every(logicalControlReference) &&
      !base.cancellations?.length &&
      !(base.kind === "path_probe" && base.execution),
    "Worker cannot publish a routed operation",
  );
  if (catalogSelection) {
    assert.equal(base.kind, "durable_commit");
    checkSelection(catalogSelection);
  }
  for (const op of workspaceOperations ?? []) checkShape(op);
  return encodeSessionLogFact(base, true, {
    ...(workspaceOperations?.length ? { workspaceOperations } : {}),
    ...(catalogSelection ? { catalogSelection } : {}),
  });
}
export function decodeWorkspaceFact(bytes) {
  const value = JSON.parse(bytes.toString());
  if (value.kind === "history_prune") {
    fields(value, [
      "kind",
      "factId",
      "tenantId",
      "sessionId",
      "fencingToken",
      "oldFlow",
      "newFlow",
    ]);
    assert(
      uuid.test(value.oldFlow) &&
        uuid.test(value.newFlow) &&
        value.oldFlow !== value.newFlow &&
        uuid.test(value.factId) &&
        uuid.test(value.tenantId) &&
        uuid.test(value.sessionId) &&
        Number.isSafeInteger(value.fencingToken) &&
        value.fencingToken > 0,
    );
    const { tenantId, sessionId, fencingToken } = value;
    return {
      fact: {
        kind: value.kind,
        factId: value.factId,
        oldFlow: value.oldFlow,
        newFlow: value.newFlow,
        scope: { tenantId, sessionId, piSessionId: sessionId, fencingToken },
      },
    };
  }
  const { workspaceOperations = [], catalogSelection, ...wire } = value;
  assert(
    (wire.tools ?? []).every(logicalControlReference) &&
      !wire.cancellations?.length &&
      !(wire.kind === "path_probe" && wire.execution),
    "Worker sent a routed command",
  );
  const prepared = decodeSessionLogEnvelope(wire, true);
  if (catalogSelection !== undefined) {
    assert.equal(prepared.fact.kind, "durable_commit");
    checkSelection(catalogSelection);
    prepared.fact = { ...prepared.fact, catalogSelection };
  }
  assert(Array.isArray(workspaceOperations));
  if (!workspaceOperations.length) return prepared;
  const f = prepared.fact;
  const ids = new Set(),
    tasks = new Set();
  const operations = workspaceOperations.map((op) => {
    checkShape(op);
    assert(uuid.test(op.operationId) && Number.isSafeInteger(op.taskId) && op.taskId > 0);
    assert(
      !ids.has(op.operationId) && !tasks.has(op.taskId),
      "Duplicate operation in native batch",
    );
    ids.add(op.operationId);
    tasks.add(op.taskId);
    if (f.kind === "path_probe") {
      assert(Number.isSafeInteger(op.conversationId) && op.conversationId > 0);
      assert(op.action === "probe" && workspaceOperations.length === 1);
      return op;
    }
    assert.equal(f.kind, "durable_commit");
    const task = f.commit.writes.findLast(
      (w) => w.type === "task" && w.value.id === op.taskId,
    )?.value;
    const origin = f.origins.find((o) => o.recordId === op.taskId);
    assert(
      task?.kind === "pi.tool" &&
        origin?.turnId === f.scope.turnId &&
        uuid.test(origin.sessionId) &&
        uuid.test(origin.turnId),
      "Missing native operation origin",
    );
    const scope = { ...f.scope, sessionId: origin.sessionId, turnId: origin.turnId };
    if (op.action === "cancel") {
      assert(durableToolState(task)?.aborted, "Cancellation lacks native abort");
      return { ...op, scope, conversationId: task.conversationId };
    }
    assert.equal(op.action, "execute");
    const intent = durableToolIntent(f.commit, op.taskId);
    const reply = parseToolReplyRecovery(op.reply);
    assert.equal(reply.toolCallId, intent.callId);
    assert(
      Number.isSafeInteger(op.timeoutMs) &&
        op.timeoutMs > 0 &&
        Number.isSafeInteger(op.maximumOutputBytes) &&
        op.maximumOutputBytes > 0,
    );
    return { ...op, reply, scope, conversationId: task.conversationId, args: intent.arguments };
  });
  metadata.set(f, operations);
  return prepared;
}
export const operationsFor = (f) => metadata.get(f) ?? [];
