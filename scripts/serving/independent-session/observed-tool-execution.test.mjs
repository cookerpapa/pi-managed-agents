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
