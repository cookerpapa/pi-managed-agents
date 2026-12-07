// The independent writer publishes the native task and its logical operation
// together. Store the original waiter for observation.
import { isHistoryOnlyCommit } from "../../../packages/runtime-core/src/accepted-fact.ts";
import { projectRecord } from "./project-record.mjs";
import { isMcpReference, operationsFor } from "./workspace-operations.mjs";

export class IndependentWorkspaceProjection {
  constructor(view, env) {
    Object.assign(this, { view, env });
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
  }
}
