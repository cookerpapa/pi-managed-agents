// The independent writer publishes the native task and its logical operation
// together. Record the original waiter before granting the external effect.
import { sessionTurnScope } from "@pi-cloud/protocol";
import { isHistoryOnlyCommit } from "../../../packages/runtime-core/src/accepted-fact.ts";
import { projectRecord } from "./project-record.mjs";
import { isMcpReference, operationsFor } from "./workspace-operations.mjs";

export class IndependentWorkspaceProjection {
  constructor(view, env, offer) {
    Object.assign(this, { view, env, offer });
  }
  async prepareHistory(records, current) {
    let n = 0;
    while (
      n < records.length &&
      n < this.view.width &&
      isHistoryOnlyCommit(records[n].fact) &&
      !operationsFor(records[n].fact).length
    )
      n++;
    if (!n) return 0;
    return this.view.apply(records.slice(0, n), current, (r, d) => projectRecord(r, d, this.env));
  }
  async projectOperation(record, current) {
    const covered = record.offset < this.view.next.get(record.partition);
    const operations = record.decodedOperations ?? operationsFor(record.fact);
    const tools = record.fact.tools.filter(isMcpReference),
      cancellations = [];
    for (const op of operations) {
      if (op.action === "cancel") {
        cancellations.push(op);
        continue;
      }
      if (op.action !== "execute") throw Error("Unexpected workspace operation on native commit");
      tools.push({
        target: "cube",
        scope: op.scope,
        taskId: op.taskId,
        replyTopic: op.reply.topic,
        replyRecovery: op.reply,
        request: {
          operation: "tool.execute",
          type: "tool_sandbox.operation",
          toolBrokerProtocolVersion: 1,
          toolName: op.reply.toolName,
          operationId: op.operationId,
          timeoutMs: op.timeoutMs,
          maximumOutputBytes: op.maximumOutputBytes,
        },
        occurredAt: record.fact.occurredAt,
      });
    }
    const candidate = {
      ...record,
      rootPresentation: true,
      workspaceBatch: true,
      decodedOperations: operations,
      nativeDispatches: record.fact.tools,
      fact: { ...record.fact, tools, cancellations },
    };
    await this.view.apply([candidate], current, (r, d) => projectRecord(r, d, this.env));
    if (!covered && operations.length && current() && this.view.canDeliver(record))
      return operations;
  }
  async dispatch(operations, record, current, grant) {
    if (!current() || !(await grant()) || !current()) return;
    const source = {
      topic: record.topic,
      partition: record.partition,
      offset: String(record.offset),
    };
    for (const op of operations) {
      if (!current()) return;
      await this.offer({ source, operation: { ...op, scope: sessionTurnScope(op.scope) } });
    }
  }
}
