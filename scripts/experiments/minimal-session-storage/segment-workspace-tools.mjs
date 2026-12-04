import { randomUUID } from "node:crypto";
import {
  createExecutionReference,
  durableToolState,
  MAX_TOOL_EXECUTION_TIMEOUT_MS,
  TOOL_REPLY_DELIVERY_MARGIN_MS,
  ToolExecutionFailure,
} from "@pi-cloud/protocol";
import { fixedRemoteToolDefinitions } from "../../../packages/sandbox-supervisor/src/fixed-remote-tool-definitions.ts";
import { restoreToolReply } from "../../../packages/supervisor-host/src/tool-reply-result.ts";

// A native prepared call uses a logical identity even before its Pi execute
// intent exists. Only a confirmed durable commit authorizes external handoff.
export function segmentWorkspaceTools(job, mailbox, codec, storage) {
  const tasks = new Map();
  const definitions = fixedRemoteToolDefinitions().filter((t) =>
    job.workspace_grant?.tools?.includes(t.name),
  );
  return {
    definitions,
    async prepare(v) {
      if (v.recovery || !definitions.some((t) => t.name === v.toolName))
        throw Error("Workspace tool is unavailable for new dispatch");
      const previous = await storage?.previousWorkspaceInstance();
      const operationId = randomUUID(),
        timeoutMs =
          v.toolName === "bash" && v.args.timeout !== undefined
            ? Math.ceil(v.args.timeout * 1000)
            : MAX_TOOL_EXECUTION_TIMEOUT_MS;
      const abort = new AbortController(),
        reply = {
          ...(await mailbox.replyPosition()),
          toolName: v.toolName,
          toolCallId: v.callId,
          deadlineAt: Date.now() + timeoutMs + TOOL_REPLY_DELIVERY_MARGIN_MS,
        };
      const deadline = AbortSignal.timeout(timeoutMs + TOOL_REPLY_DELIVERY_MARGIN_MS);
      const signal = AbortSignal.any([
        abort.signal,
        deadline,
        ...(v.context.abortSignal ? [v.context.abortSignal] : []),
      ]);
      const waiting = restoreToolReply(
        mailbox.wait(operationId, v.callId, v.toolName, signal),
        codec,
        { tenantId: job.scope.tenantId, turnId: job.id },
        signal,
      );
      const command = {
        target: "control",
        executionReference: createExecutionReference(
          job.scope.writerId,
          job.scope.turnId,
          job.scope.fencingToken,
        ),
        operationId,
        toolCallId: "task:" + v.taskId,
        nativeCallId: v.callId,
        toolName: v.toolName,
        arguments: v.args,
        contextAnchor: null,
        conversationId: v.conversationId,
        replyTopic: reply.topic,
        occurredAt: new Date().toISOString(),
      };
      tasks.set(v.taskId, {
        operationId,
        cmd: command,
        previous,
        reply,
        timeoutMs,
        abort,
        waiting,
        sent: false,
        cancelled: false,
      });
      return {
        command,
        completed: waiting.executionSettled,
        dispose() {
          abort.abort();
          tasks.delete(v.taskId);
        },
        async result() {
          try {
            const result = await waiting.result;
            return { ...result.result, isError: result.isError };
          } catch (error) {
            if (deadline.aborted)
              return {
                isError: true,
                content: [
                  {
                    type: "text",
                    text: "No result arrived by the deadline. The command may have run. Check its effects before repeating it.",
                  },
                ],
              };
            if (error instanceof ToolExecutionFailure)
              return {
                isError: true,
                content: [{ type: "text", text: error.message }],
                details: { code: error.code, effect: error.effect },
              };
            throw error;
          }
        },
      };
    },
    publication(commit, effects) {
      const ops = [],
        admitted = [],
        cancelled = [];
      for (const { taskId, command } of effects?.tools ?? []) {
        const task = tasks.get(taskId);
        if (!task || task.cmd !== command) continue;
        ops.push({
          action: "execute",
          taskId,
          operationId: task.operationId,
          reply: task.reply,
          timeoutMs: task.timeoutMs,
          maximumOutputBytes: 65_536,
          ...(task.previous ? { previousWorkspaceInstance: task.previous } : {}),
        });
        admitted.push(task);
      }
      // A chat Stop abandons this Worker's wait. Explicit operation cancellation still targets the Guest.
      for (const w of job.stopSignal?.aborted ? [] : commit.writes) {
        const native = w.type === "task" && durableToolState(w.value);
        if (!native?.aborted) continue;
        const task = tasks.get(native.id);
        if (task?.sent && !task.cancelled && !task.waiting.executionSettled()) {
          ops.push({ action: "cancel", operationId: task.operationId, taskId: native.id });
          cancelled.push(task);
        }
      }
      const origins = ops.map((op) => ({
        recordId: op.taskId,
        turnId: job.scope.turnId,
        sessionId: job.scope.sessionId,
      }));
      return {
        origins,
        workspaceOperations: ops,
        confirmed() {
          for (const task of admitted) task.sent = true;
          for (const task of cancelled) task.cancelled = true;
        },
      };
    },
    close() {
      for (const task of tasks.values()) task.abort.abort();
      tasks.clear();
    },
  };
}
