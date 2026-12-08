import { randomUUID } from "node:crypto";
import { it, expect, vi } from "vitest";
import type { GrantedWorkspaceTool, ToolEnvironmentRequest } from "@pi-cloud/protocol";
import {
  sessionTurnScope,
  createExecutionReference,
  parseGrantedWorkspaceTool,
} from "@pi-cloud/protocol";
import {
  GrantedWorkspaceExecution,
  workspaceToolBindingId,
} from "../src/granted-workspace-execution.ts";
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
  const identity = { scope: sessionTurnScope(scope), operationId, taskId: 9, conversationId: 1 };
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

it("retains the original boot for hot cancellation and rechecks new grants after revocation", async () => {
  const session = randomUUID(),
    turn = randomUUID(),
    writer = randomUUID(),
    operationId = randomUUID();
  const scope = {
    tenantId: randomUUID(),
    sessionId: session,
    piSessionId: session,
    runId: turn,
    turnId: turn,
    writerId: writer,
    fencingToken: 4,
  };
  const source = {
    topic: "grants",
    partition: 0,
    offset: "20",
    observation: {
      tenantId: scope.tenantId,
      sessionId: session,
      sourceId: "fixture",
      ordinal: 1,
      term: "7",
    },
  };
  const target = {
    apiUrl: "https://sandbox.invalid",
    nodeId: "original",
    bootId: randomUUID(),
    sandboxId: randomUUID(),
  };
  const id = workspaceToolBindingId(scope);
  const binding = {
    bindingId: id,
    dispatchClosed: false,
    snapshot: {
      assignment: { ...scope, executionReference: createExecutionReference(writer, turn, 4) },
      allowedTools: ["write"],
    },
    descriptor: { target },
  } as unknown as SandboxBinding;
  let closed = false;
  let activeTarget = target;
  const original = vi.fn(async () => ({
    ...binding,
    descriptor: { ...binding.descriptor, target: activeTarget },
    dispatchClosed: closed,
  }));
  const submit = vi.fn(async () => {}),
    cancel = vi.fn(async () => {}),
    failed = vi.fn();
  const receiver = new GrantedWorkspaceExecution({
    original,
    executor: { submit, cancel },
    failed,
    environment: async () => {
      throw Error("unexpected allocation");
    },
    ensure: async () => {
      throw Error("unexpected allocation");
    },
  });
  const identity = { scope: sessionTurnScope(scope), operationId, conversationId: 1, taskId: 6 };
  const execute = {
    ...identity,
    action: "execute",
    args: { path: "x", content: "first" },
    reply: {
      topic: "pi-cloud.tool-replies.v4." + randomUUID(),
      partition: 0,
      offset: "0",
      deadlineAt: Date.now() + 30000,
      toolName: "write",
      toolCallId: "call",
    },
    timeoutMs: 1000,
    maximumOutputBytes: 4096,
  } as const;
  try {
    const grant = parseGrantedWorkspaceTool({ source, operation: execute });
    expect(() =>
      parseGrantedWorkspaceTool({
        ...grant,
        source: { ...source, observation: { ...source.observation, sessionId: randomUUID() } },
      }),
    ).toThrow("Invalid independent Session identity");
    const replyCommitted = Promise.withResolvers<void>();
    failed.mockImplementationOnce(() => replyCommitted.promise);
    submit.mockRejectedValueOnce(
      new Error("Guest accepted the command but the transport lost its ACK"),
    );
    let completed = false;
    const handoff = receiver.handoff(grant, 100).then(() => {
      completed = true;
    });
    await vi.waitFor(() => expect(submit).toHaveBeenCalledOnce());
    await vi.waitFor(() => expect(failed).toHaveBeenCalledOnce());
    expect(completed).toBe(false);
    replyCommitted.resolve();
    await handoff;
    expect(failed.mock.calls[0]?.[2].descriptor.target).toEqual(target);
    failed.mockClear();
    activeTarget = { ...target, bootId: randomUUID(), sandboxId: randomUUID() };
    const onReplacement = { ...execute, operationId: randomUUID() };
    expect(
      receiver.offer({ source: { ...source, offset: "21" }, operation: onReplacement }, 100),
    ).toBe(true);
    await vi.waitFor(() => expect(submit).toHaveBeenCalledTimes(2));
    // An ambiguous repeated delivery of the first operation cannot start it on the replacement.
    expect(receiver.offer({ source, operation: execute }, 100)).toBe(true);
    closed = true;
    expect(
      receiver.offer(
        { source: { ...source, offset: "22" }, operation: { ...identity, action: "cancel" } },
        100,
      ),
    ).toBe(true);
    await vi.waitFor(() => expect(cancel).toHaveBeenCalledOnce());
    expect(original).toHaveBeenCalledTimes(2);
    expect(cancel.mock.calls[0]).toEqual([
      target,
      { source: { ...source, offset: "22" }, executionScopeId: id, writerId: writer, operationId },
    ]);
    expect(
      receiver.offer(
        {
          source: { ...source, offset: "23" },
          operation: { ...execute, operationId: randomUUID() },
        },
        100,
      ),
    ).toBe(true);
    await vi.waitFor(() => expect(failed).toHaveBeenCalledOnce());
    expect(original).toHaveBeenCalledTimes(3);
    expect(submit).toHaveBeenCalledTimes(2);
    // After a restart the current logical binding alone does not identify
    // the original Guest. Ask that boot for the exact operation first.
    const ownsOperation = vi.fn(
      async (_target: typeof target, _id: string, _writer: string, op: string) =>
        op === onReplacement.operationId,
    );
    const coldCancel = vi.fn(async () => {});
    const cold = new GrantedWorkspaceExecution({
      ...receiver.ports,
      executor: { submit, cancel: coldCancel, ownsOperation },
    });
    try {
      for (const opId of [operationId, onReplacement.operationId])
        cold.offer(
          {
            source: { ...source, offset: "24" },
            operation: { ...identity, operationId: opId, action: "cancel" },
          },
          100,
        );
      await vi.waitFor(() => expect(ownsOperation).toHaveBeenCalledTimes(2));
      await vi.waitFor(() => expect(coldCancel).toHaveBeenCalledOnce());
      expect(coldCancel.mock.calls[0]).toEqual([
        activeTarget,
        {
          source: { ...source, offset: "24" },
          executionScopeId: id,
          writerId: writer,
          operationId: onReplacement.operationId,
        },
      ]);
    } finally {
      await cold.close();
    }
  } finally {
    await receiver.close();
  }
});

it("pins the original Guest before submission and preserves it after receiver replacement", async () => {
  const sessionId = randomUUID(),
    turnId = randomUUID();
  const scope = {
    tenantId: randomUUID(),
    sessionId,
    piSessionId: sessionId,
    turnId,
    runId: turnId,
    writerId: randomUUID(),
    fencingToken: 1,
  };
  const target = {
    apiUrl: "https://sandbox.invalid",
    nodeId: "node",
    sandboxId: randomUUID(),
    bootId: randomUUID(),
  };
  const binding = {
    bindingId: workspaceToolBindingId(scope),
    dispatchClosed: false,
    descriptor: { target },
    snapshot: {
      physicalActivationId: randomUUID(),
      assignment: scope,
      allowedTools: ["bash"],
    },
  } as unknown as SandboxBinding;
  const grant: GrantedWorkspaceTool = parseGrantedWorkspaceTool({
    confirmedHandoff: true,
    source: {
      topic: "grants",
      partition: 0,
      offset: "100",
      observation: {
        tenantId: scope.tenantId,
        sessionId,
        sourceId: "source",
        ordinal: 0,
        term: "1",
      },
    },
    operation: {
      action: "execute",
      scope: sessionTurnScope(scope),
      operationId: randomUUID(),
      taskId: 9,
      conversationId: 1,
      args: { command: "pwd" },
      timeoutMs: 1000,
      maximumOutputBytes: 4096,
      reply: {
        topic: "pi-cloud.tool-replies.v4." + randomUUID(),
        partition: 0,
        offset: "0",
        deadlineAt: Date.now() + 30_000,
        toolName: "bash",
        toolCallId: "call",
      },
    },
  });
  let active: SandboxBinding | undefined = binding;
  let pinned: string | null = null;
  const submitted: string[] = [];
  const original = vi.fn(async () => active);
  const ensure = vi.fn(async () => {
    throw Error("must not allocate a replacement");
  });
  const failed = vi.fn();
  const first = new GrantedWorkspaceExecution({
    original,
    ensure,
    failed,
    environment: async () => {
      throw Error("must not prepare a replacement");
    },
    handoffs: {
      pending: async () => ({ guest_key: pinned }),
      async pin(_grant, target) {
        if (pinned && pinned !== target) return false;
        pinned = target;
        return true;
      },
      async refuse() {},
    },
    executor: {
      async submit(binding, _command, _source, _current, _previous, beforeSubmit) {
        expect(beforeSubmit).toBeDefined();
        await beforeSubmit!();
        submitted.push(binding.descriptor.target.bootId);
        throw Error("transport lost the original acknowledgement");
      },
      async cancel() {},
    },
  });
  await expect(first.handoff(grant, 100)).rejects.toThrow("transport lost");
  await first.close();
  expect(failed).not.toHaveBeenCalled();
  const replacement = new GrantedWorkspaceExecution({
    ...first.ports,
    executor: {
      ...first.ports.executor,
      async submit(binding, _command, _source, _current, _previous, beforeSubmit) {
        await beforeSubmit!();
        submitted.push(binding.descriptor.target.bootId);
      },
    },
  });
  try {
    active = undefined;
    await expect(replacement.handoff(grant, 100)).rejects.toThrow("original Guest binding");
    active = {
      ...binding,
      descriptor: { ...binding.descriptor, target: { ...target, bootId: randomUUID() } },
    };
    await expect(replacement.handoff(grant, 100)).rejects.toThrow("cannot change Guest");
    expect(ensure).not.toHaveBeenCalled();
    active = binding;
    await replacement.handoff(grant, 100);
    expect(submitted).toEqual([target.bootId, target.bootId]);
  } finally {
    await replacement.close();
  }
});
