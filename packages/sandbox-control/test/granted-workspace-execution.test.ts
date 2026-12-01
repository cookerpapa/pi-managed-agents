import { randomUUID } from "node:crypto";
import { it, expect, vi } from "vitest";
import type { GrantedWorkspaceTool, ToolEnvironmentRequest } from "@pi-cloud/protocol";
import { GrantedWorkspaceExecution } from "../src/granted-workspace-execution.ts";
import type { SandboxBinding } from "../src/sandbox-bindings.ts";

it("accepts an exact cancellation during cold preparation without starting or rerouting the command", async () => {
  const session = randomUUID(),
    turn = randomUUID(),
    operationId = randomUUID();
  const scope = {
    tenantId: randomUUID(),
    sessionId: session,
    piSessionId: session,
    runId: turn,
    turnId: turn,
    writerId: randomUUID(),
    fencingToken: 1,
  };
  const identity = { scope, operationId, taskId: 9, conversationId: 1 };
  const source = { topic: "grants", partition: 0, offset: "23" };
  const execute: GrantedWorkspaceTool = {
    source,
    operation: {
      ...identity,
      action: "execute",
      args: { command: "pwd" },
      reply: {
        toolCallId: "call-1",
        toolName: "bash",
        topic: "pi-cloud.tool-replies.v4." + randomUUID(),
        partition: 0,
        offset: "0",
        deadlineAt: Date.now() + 60000,
      },
      timeoutMs: 1000,
      maximumOutputBytes: 4096,
    },
  };
  const entered = Promise.withResolvers<void>();
  const finished = Promise.withResolvers<void>();
  const original = vi.fn(async () => undefined),
    submit = vi.fn(),
    cancel = vi.fn(),
    failed = vi.fn();
  const receiver = new GrantedWorkspaceExecution({
    original,
    executor: { submit, cancel },
    failed,
    environment: async () => ({ allowedTools: ["bash"] }) as ToolEnvironmentRequest,
    ensure: async (_s, _env, _current, signal) => {
      entered.resolve();
      return new Promise<SandboxBinding>((_, reject) =>
        signal.addEventListener(
          "abort",
          () => {
            finished.resolve();
            reject(signal.reason);
          },
          { once: true },
        ),
      );
    },
  });
  try {
    expect(receiver.offer(execute, 512)).toBe(true);
    await entered.promise;
    expect(receiver.offer(execute, 512)).toBe(true);
    expect(
      receiver.offer(
        { source: { ...source, offset: "24" }, operation: { ...identity, action: "cancel" } },
        256,
      ),
    ).toBe(true);
    await finished.promise;
    expect(original).toHaveBeenCalledTimes(2);
  } finally {
    await receiver.close();
  }
  expect(submit).not.toHaveBeenCalled();
  expect(cancel).not.toHaveBeenCalled();
  expect(failed).not.toHaveBeenCalled();
});
