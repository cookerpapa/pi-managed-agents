import { expect, it, vi } from "vitest";
import { ObservedToolExecution } from "./observed-tool-execution.mjs";

it("retries the encoded reply without executing the observed tool again", async () => {
  const received = Promise.withResolvers();
  const publish = vi
    .fn()
    .mockRejectedValueOnce(Error("Kafka temporarily unavailable"))
    .mockImplementationOnce(async () => received.resolve());
  const execute = vi.fn(async (_command, _signal, submitted) => {
    submitted();
    return { result: { content: [{ type: "text", text: "original result" }] } };
  });
  const observer = new ObservedToolExecution({ host: { execute }, publish, onError: vi.fn() });
  const command = {
    toolName: "skill",
    nativeCallId: "call-123",
    operationId: "operation-123",
    replyTopic: "original-worker",
    replyRecovery: { deadlineAt: Date.now() + 5000 },
  };
  try {
    await observer.handoff({ kind: "hosted-tool", command });
    await received.promise;
  } finally {
    await observer.close();
  }
  expect(execute).toHaveBeenCalledOnce();
  expect(publish).toHaveBeenCalledTimes(2);
  expect(publish.mock.calls[1]).toEqual(publish.mock.calls[0]);
  expect(publish.mock.calls[0]).toEqual([
    command.replyTopic,
    {
      kind: "tool_result",
      operationId: command.operationId,
      sequence: 1,
      result: {
        toolName: command.toolName,
        toolCallId: command.nativeCallId,
        isError: false,
        result: { content: [{ type: "text", text: "original result" }] },
      },
    },
  ]);
});

it("reports an exhausted Workspace attempt on the original tool reply route", async () => {
  const publish = vi.fn(async () => {});
  const execution = new ObservedToolExecution({ host: {}, publish, onError: vi.fn() });
  const operation = {
    operationId: "original-operation",
    reply: {
      topic: "original-worker",
      deadlineAt: Date.now() + 1000,
      toolName: "bash",
      toolCallId: "original-call",
    },
  };
  const failure = {
    code: "tool_operation_outcome_unknown",
    effect: "unknown",
    message: "Guest did not confirm.",
  };
  await execution.workspaceFailure({ command: { operation } }, failure);
  expect(publish).toHaveBeenCalledWith(operation.reply.topic, {
    operationId: operation.operationId,
    sequence: 1,
    kind: "execution_failure",
    toolName: operation.reply.toolName,
    toolCallId: operation.reply.toolCallId,
    failure,
  });
});
