import { sessionCommandManifest } from "../../control-plane/src/session-command-publication.ts";
import { expect, it, vi } from "vitest";
import { WorkerToolRuntime } from "../src/tools/worker-tool-runtime.ts";
import { ToolReplyMailbox } from "@pi-cloud/event-log";
import { withToolInvocation, type PreparedAgentTool } from "@pi-cloud/sandbox-supervisor";
import type { ExecuteTurnCommandMessage } from "@pi-cloud/protocol";
import { ImageAttachmentCodec } from "@pi-cloud/session-attachments";
import { restoreToolReply } from "../src/tool-reply-result.ts";
import { ControlToolRegistry, previewToolDefinition } from "@pi-cloud/control-plane";

const command = {
  payload: {
    sessionKind: "conversation",
    tenantId: "tenant",
    sessionId: "session",
    runId: "run",
    executionReference: "grant",
    piSession: { conversationId: 1 },
  },
} as ExecuteTurnCommandMessage;

function fixture(codec?: ImageAttachmentCodec, namedSubagents = false, publishedSchedule = false) {
  const mailbox = new ToolReplyMailbox();
  const runtime = new WorkerToolRuntime({
    namedSubagents,
    publishedSessionCommands: publishedSchedule,
    ...(namedSubagents ? { subagentWaitMs: 25 } : {}),
    implementation: () => ({ releaseId: "test-v1", generation: 1, replay: "never" }),
    catalog: (() => {
      const catalog = new ControlToolRegistry();
      catalog.register({
        definition: previewToolDefinition,
        async execute() {
          throw new Error("Worker cannot execute platform effects");
        },
      });
      if (publishedSchedule)
        catalog.register({
          definition: sessionCommandManifest("fixture").catalog.tools.find(
            (t) => t.name === "schedule",
          )!,
          execute: async () => {
            throw Error("Unexpected Worker execution");
          },
        });
      return catalog;
    })(),
    maximumDepth: 3,
    nativeConversations: {
      originalControlIntent: async () => {
        throw new Error("No recovery source in this fixture");
      },
      childAnchor: async (_ref, inherit) => (inherit ? "3" : null),
      conversationDepth: async () => 3,
    },
    wait: (id, callId, name, signal, scope) =>
      restoreToolReply(mailbox.wait(id, callId, name, signal), codec, scope, signal),
  });
  return { runtime, mailbox };
}

it("prepares a control invocation and returns its reply without executing its business logic", async () => {
  const f = fixture();
  const bindings = await f.runtime.create({
    command,
    environment: () => {
      throw Error("Delegation must not activate Cube");
    },
  });
  expect(bindings.current().map((binding) => binding.tool.name)).not.toContain("workflow");
  const tool = bindings.current().find((b) => b.tool.name === "subagent")!
    .tool as PreparedAgentTool;
  const prepared = await withToolInvocation({ id: "task:4", nativeToolCallId: "call" }, () =>
    tool.prepareExecution!("call", { task: "Check code", context: "branch" }),
  );
  expect(prepared.command).toMatchObject({
    target: "control",
    toolCallId: "task:4",
    nativeCallId: "call",
    conversationId: 1,
    contextAnchor: 3,
    arguments: { task: "Check code" },
  });
  if (!("operationId" in prepared.command)) throw Error("Expected control command");
  f.mailbox.accept({
    kind: "tool_result",
    sequence: 1,
    operationId: prepared.command.operationId,
    result: {
      toolCallId: "call",
      toolName: "subagent",
      isError: false,
      result: { content: [{ type: "text", text: "DONE" }] },
    },
  });
  await expect(prepared.result()).resolves.toMatchObject({
    content: [{ type: "text", text: "DONE" }],
  });
  prepared.dispose();
  f.mailbox.close();
});

it("keeps a withdrawn MCP registration reply-only and reuses the original operation and deadline", async () => {
  const f = fixture(),
    name = "mcp_echo_fixture";
  f.runtime.options.nativeConversations.recoveredControlToolNames = () => [name];
  const wait = vi.spyOn(f.runtime.options, "wait");
  const bindings = await f.runtime.create({
    command,
    environment: () => {
      throw new Error("No VM");
    },
  });
  const binding = bindings.current().find((b) => b.tool.name === name)!;
  expect(binding.offered).toBe(false);
  const tool = binding.tool as PreparedAgentTool;
  const reply = {
    topic: "pi-cloud.tool-replies.v4.20000000-0000-4000-8000-000000000001",
    partition: 0 as const,
    offset: "12",
    deadlineAt: Date.now() + 12345,
    toolCallId: "old-call",
    toolName: name,
  };
  const original = {
    sequence: 8,
    taskId: 7,
    conversationId: 1,
    reply,
    command: {
      kind: "control_tool" as const,
      target: "control" as const,
      operationId: "original-operation",
      taskId: 7,
      conversationId: 1,
      toolName: name,
      nativeCallId: "old-call",
      arguments: { text: "one effect" },
      contextAnchor: null,
      replyTopic: reply.topic,
      replyRecovery: reply,
      implementation: {
        releaseId: "old",
        generation: 1,
        replay: "never" as const,
        catalogScope: "mcp:20000000-0000-4000-8000-000000000002",
      },
      scope: {
        tenantId: "tenant",
        sessionId: "session",
        runId: "run",
        turnId: "turn",
        piSessionId: "physical",
        writerId: "old",
        fencingToken: 1,
      },
    },
  };
  await expect(tool.prepareExecution!("new-call", {})).rejects.toThrow("only restores");
  const recover = (args: unknown) =>
    withToolInvocation({ id: "task:7", nativeToolCallId: "old-call" }, () =>
      tool.prepareRecovery!("old-call", args, undefined, original),
    );
  await expect(recover({ text: "changed" })).rejects.toThrow("matching original");
  const prepared = await recover(original.command.arguments);
  expect(wait.mock.calls[0]?.[5]).toEqual(reply);
  expect(prepared.command).toMatchObject({
    operationId: original.command.operationId,
    replyRecovery: reply,
  });
  expect(prepared.command).not.toHaveProperty("recovery");
  f.mailbox.accept({
    kind: "tool_result",
    operationId: original.command.operationId,
    sequence: 1,
    result: {
      toolName: name,
      toolCallId: "old-call",
      isError: false,
      result: { content: [{ type: "text", text: "ORIGINAL" }] },
    },
  });
  await expect(prepared.result()).resolves.toHaveProperty("content.0.text", "ORIGINAL");
  prepared.dispose();
  f.mailbox.close();
});

it("recovers a delegation with its original effect and a fresh callback identity", async () => {
  const f = fixture();
  const source = {
    sequence: 18,
    operationId: "original-child",
    taskId: 44,
    conversationId: 1,
    toolName: "subagent" as const,
    nativeCallId: "recover-call",
    arguments: { task: "Original task" },
    contextAnchor: 3,
  };
  vi.spyOn(f.runtime.options.nativeConversations, "originalControlIntent").mockResolvedValue(
    source,
  );
  const bindings = await f.runtime.create({
    command,
    environment: () => {
      throw new Error("No VM for delegation");
    },
  });
  const tool = bindings.current().find((b) => b.tool.name === "subagent")!
    .tool as PreparedAgentTool;
  expect(tool.replay).toBe("safe");
  const recover = (args: unknown) =>
    withToolInvocation({ id: "task:44", nativeToolCallId: "recover-call" }, () =>
      tool.prepareRecovery!("recover-call", args),
    );
  await expect(recover({ task: "Changed task" })).rejects.toThrow("differs");
  expect(f.mailbox.size).toBe(0);
  const prepared = await recover(source.arguments);
  if (!("target" in prepared.command) || prepared.command.target !== "control")
    throw new Error("Expected control recovery");
  expect(prepared.command.operationId).not.toBe(source.operationId);
  expect(prepared.command).toMatchObject({
    recovery: { sequence: 18, operationId: "original-child" },
    contextAnchor: 3,
  });
  // Old delivery cannot satisfy the freshly registered wait.
  f.mailbox.accept({
    kind: "tool_result",
    operationId: source.operationId,
    sequence: 1,
    result: {
      toolName: "subagent",
      toolCallId: "recover-call",
      isError: false,
      result: { content: [{ type: "text", text: "stale" }] },
    },
  });
  expect(f.mailbox.size).toBe(1);
  f.mailbox.accept({
    kind: "tool_result",
    operationId: prepared.command.operationId,
    sequence: 1,
    result: {
      toolName: "subagent",
      toolCallId: "recover-call",
      isError: false,
      result: { content: [{ type: "text", text: "current" }] },
    },
  });
  expect(await prepared.result()).toMatchObject({ content: [{ text: "current" }] });
  prepared.dispose();
  f.mailbox.close();
});

it("retains a control Tool's receipt when restoring its image fails", async () => {
  const codec = new ImageAttachmentCodec({
    async put() {
      throw Error("Unexpected upload");
    },
    async get() {
      throw Error("Private object-store failure");
    },
  });
  const f = fixture(codec);
  const bindings = await f.runtime.create({
    command,
    environment: () =>
      ({ requestId: "binding" }) as import("@pi-cloud/protocol").ToolEnvironmentRequest,
  });
  const tool = bindings.current().find((b) => b.tool.name === "preview")!.tool as PreparedAgentTool;
  const prepared = await withToolInvocation(
    { id: "task:7", nativeToolCallId: "image-preview" },
    () => tool.prepareExecution!("image-preview", { port: 3000 }),
  );
  try {
    if (!("operationId" in prepared.command)) throw Error("Expected control command");
    f.mailbox.accept({
      kind: "tool_result",
      sequence: 1,
      operationId: prepared.command.operationId,
      result: {
        toolCallId: "image-preview",
        toolName: "preview",
        isError: false,
        result: {
          content: [
            {
              type: "pi_cloud_image_v1",
              attachment: {
                id: "10000000-0000-4000-8000-000000000003",
                sha256: "a".repeat(64),
                byteLength: 1,
                mimeType: "image/png",
              },
            },
          ],
        },
      },
    });
    expect(prepared.completed()).toBe(true);
    await expect(prepared.result()).rejects.toMatchObject({
      code: "tool_result_attachment_unavailable",
    });
    expect(prepared.completed()).toBe(true);
  } finally {
    prepared.dispose();
    f.mailbox.close();
  }
});

it("derives tool exposure from native ancestry and prepares environment only for preview", async () => {
  const f = fixture(),
    environment = vi.fn(
      () => ({ requestId: "binding" }) as import("@pi-cloud/protocol").ToolEnvironmentRequest,
    );
  const bindings = await f.runtime.create({
    command: { ...command, payload: { ...command.payload, sessionKind: "subagent" } },
    environment,
  });
  expect(bindings.current().find((b) => b.tool.name === "subagent")!.offered).toBe(false);
  expect(bindings.current().find((b) => b.tool.name === "contact_supervisor")!.offered).toBe(true);
  expect(environment).not.toHaveBeenCalled();
  const preview = bindings.current().find((b) => b.tool.name === "preview")!
    .tool as PreparedAgentTool;
  const prepared = await withToolInvocation({ id: "task:6", nativeToolCallId: "preview" }, () =>
    preview.prepareExecution!("preview", { port: 3000 }),
  );
  expect(prepared.command).toMatchObject({ bindingId: "binding", toolName: "preview" });
  expect(environment).toHaveBeenCalledOnce();
  prepared.dispose();
  f.mailbox.close();
});

it("offers phone capabilities only to the granted root and lazily prepares its own destination", async () => {
  const { androidToolDefinitions, ANDROID_CAPABILITIES } = await import("@pi-cloud/protocol");
  const { ToolCatalogView } = await import("@pi-cloud/event-log");
  const { controlToolCatalog } = await import("@pi-cloud/control-plane");
  const catalog = new ToolCatalogView();
  catalog.accept({
    version: 2,
    scope: "platform",
    generation: 1,
    releaseId: "fixture",
    replayable: [],
    catalog: controlToolCatalog(androidToolDefinitions()),
  });
  const mailbox = new ToolReplyMailbox();
  const prepareTarget = vi.fn(async () => crypto.randomUUID());
  const runtime = new WorkerToolRuntime({
    implementation: () => ({ releaseId: "test-v1", generation: 1, replay: "never" }),
    catalog,
    prepareTarget,
    maximumDepth: null,
    nativeConversations: {
      originalControlIntent: async () => {
        throw Error("No replay");
      },
      childAnchor: async () => {
        throw Error("Phone Tools do not need native ancestry");
      },
      conversationDepth: async () => 0,
    },
    wait: (id, callId, name, signal, scope) =>
      restoreToolReply(mailbox.wait(id, callId, name, signal), undefined, scope, signal),
  });
  const granted = {
    ...command,
    payload: {
      ...command.payload,
      executionTargets: [
        {
          targetId: crypto.randomUUID(),
          revision: "1",
          name: "phone",
          kind: "android" as const,
          capabilities: [...ANDROID_CAPABILITIES],
        },
      ],
    },
  };
  const environment = vi.fn(() => {
    throw Error("Phone tools must not allocate Cube");
  });
  const context = {
    command: granted,
    environment,
  };
  const root = await runtime.create(context);
  expect(
    root
      .current()
      .filter((t) => t.offered && t.tool.name.startsWith("android_"))
      .map((t) => t.tool.name),
  ).toHaveLength(6);
  const child = await runtime.create({
    ...context,
    command: { ...granted, payload: { ...granted.payload, sessionKind: "subagent" } },
  });
  expect(
    child.current().filter((t) => t.offered && t.tool.name.startsWith("android_")).length,
  ).toBe(0);
  const bare = await runtime.create({ ...context, command });
  expect(bare.current().filter((t) => t.offered && t.tool.name.startsWith("android_")).length).toBe(
    0,
  );
  expect(prepareTarget).not.toHaveBeenCalled();
  const tool = root.current().find((t) => t.tool.name === "android_observe")!
    .tool as PreparedAgentTool;
  const prepared = await withToolInvocation({ id: "task:8", nativeToolCallId: "phone-call" }, () =>
    tool.prepareExecution!("phone-call", {}),
  );
  expect(prepared.command).toMatchObject({ target: "executor", toolName: "android_observe" });
  expect(prepareTarget).toHaveBeenCalledTimes(1);
  expect(environment).not.toHaveBeenCalled();
  if (!("operationId" in prepared.command)) throw Error("Wrong target");
  mailbox.accept({
    kind: "tool_result",
    sequence: 1,
    operationId: prepared.command.operationId,
    result: {
      toolName: "android_observe",
      toolCallId: "phone-call",
      isError: false,
      result: { content: [{ type: "text", text: "screen" }] },
    },
  });
  await expect(prepared.result()).resolves.toMatchObject({
    content: [{ type: "text", text: "screen" }],
  });
  prepared.dispose();
  const reply = {
    topic: `pi-cloud.tool-replies.v4.${crypto.randomUUID()}`,
    partition: 0 as const,
    offset: "17",
    deadlineAt: Date.now() + 18000,
    toolCallId: "phone-call",
    toolName: "android_observe",
  };
  const source: import("@pi-cloud/protocol").OriginalRemoteToolIntent = {
    sequence: 12,
    taskId: 8,
    conversationId: 1,
    reply,
    command: {
      kind: "executor_tool",
      target: "executor",
      operationId: crypto.randomUUID(),
      bindingId: "original-binding",
      taskId: 8,
      conversationId: 1,
      toolName: "android_observe",
      nativeCallId: "phone-call",
      arguments: {},
      occurredAt: new Date().toISOString(),
      scope: {
        tenantId: "tenant",
        runId: "run",
        sessionId: "session",
        turnId: "turn",
        piSessionId: "physical",
        writerId: "old-writer",
        fencingToken: 1,
      },
      replyTopic: reply.topic,
      replyRecovery: reply,
    },
  };
  const wait = vi.spyOn(runtime.options, "wait");
  const recovered = await withToolInvocation({ id: "task:8", nativeToolCallId: "phone-call" }, () =>
    tool.prepareRecovery!("phone-call", {}, undefined, source),
  );
  expect(tool.recoverySource).toBe("reply");
  expect(wait.mock.calls.at(-1)?.[5]).toBe(source.reply);
  expect(recovered.command).toMatchObject({
    operationId: (source.command as import("@pi-cloud/protocol").AcceptedExecutorToolCommand)
      .operationId,
    bindingId: "original-binding",
    originalWriterId: "old-writer",
  });
  expect(prepareTarget).toHaveBeenCalledTimes(1);
  mailbox.accept({
    kind: "tool_result",
    sequence: 1,
    operationId: (source.command as import("@pi-cloud/protocol").AcceptedExecutorToolCommand)
      .operationId,
    result: {
      toolName: "android_observe",
      toolCallId: "phone-call",
      isError: false,
      result: { content: [{ type: "text", text: "original" }] },
    },
  });
  expect(await recovered.result()).toMatchObject({ content: [{ text: "original" }] });
  recovered.dispose();
  catalog.accept({
    version: 2,
    scope: "platform",
    generation: 2,
    releaseId: "fixture-2",
    replayable: [],
    catalog: controlToolCatalog([]),
  });
  expect(root.current().some((t) => t.tool.name === "android_observe")).toBe(false);
  await expect(
    withToolInvocation({ id: "task:9", nativeToolCallId: "old-call" }, () =>
      tool.prepareExecution!("old-call", {}),
    ),
  ).rejects.toThrow("withdrawn");
  mailbox.close();
});

it("withholds every workspace Tool from a workspace-null child and rejects stale invocation", async () => {
  const f = fixture();
  f.runtime.options.maximumDepth = null;
  const environment = vi.fn(
    () =>
      ({ requestId: "must-not-be-created" }) as import("@pi-cloud/protocol").ToolEnvironmentRequest,
  );

  const bindings = await f.runtime.create({
    command: {
      ...command,
      payload: { ...command.payload, sessionKind: "subagent", toolCapabilities: [] },
    },
    environment,
  });
  expect(bindings.current().find((b) => b.tool.name === "preview")?.offered).toBe(false);
  expect(bindings.current().some((b) => b.tool.name === "workflow")).toBe(false);
  expect(bindings.current().find((b) => b.tool.name === "subagent")?.offered).toBe(true);
  const preview = bindings.current().find((b) => b.tool.name === "preview")!
    .tool as PreparedAgentTool;
  await expect(
    withToolInvocation({ id: "task:4", nativeToolCallId: "stale" }, () =>
      preview.prepareExecution!("stale", { port: 8080 }),
    ),
  ).rejects.toThrow("workspace_unavailable");
  const catalog = f.runtime.options.catalog as ControlToolRegistry;
  catalog.register({
    definition: { ...previewToolDefinition, name: "late_workspace_tool" },
    execute: async () => ({ result: { content: [] } }),
  });
  expect(bindings.current().find((b) => b.tool.name === "late_workspace_tool")?.offered).toBe(
    false,
  );
  expect(environment).not.toHaveBeenCalled();
  f.mailbox.close();
});

it("refreshes root-only catalog tools without treating native Conversation 1 as an authority", async () => {
  const f = fixture();
  const prepare = {
    environment: () => {
      throw Error("No Workspace is needed");
    },
  };
  const root = await f.runtime.create({
    ...prepare,
    command: {
      ...command,
      payload: {
        ...command.payload,
        piSession: { ...command.payload.piSession, conversationId: 17 },
      },
    },
  });
  const child = await f.runtime.create({
    ...prepare,
    command: {
      ...command,
      payload: { ...command.payload, sessionKind: "subagent", toolCapabilities: [] },
    },
  });
  const withdraw = (f.runtime.options.catalog as ControlToolRegistry).register({
    definition: {
      name: "root_management",
      description: "Test root-only management",
      environment: { kind: "none" },
      availability: "root",
      parameters: { type: "object", properties: {}, additionalProperties: false },
    },
    execute: async () => ({ result: { content: [] } }),
  });
  expect(root.current().find((b) => b.tool.name === "root_management")?.offered).toBe(true);
  const binding = child.current().find((b) => b.tool.name === "root_management")!;
  expect(binding.offered).toBe(false);
  await expect(
    withToolInvocation({ id: "task:9", nativeToolCallId: "stale-root-tool" }, () =>
      (binding.tool as PreparedAgentTool).prepareExecution!("stale-root-tool", {}),
    ),
  ).rejects.toThrow("root conversation");
  withdraw();
  expect(root.current().some((b) => b.tool.name === "root_management")).toBe(false);
  f.mailbox.close();
});

it("resolves Skill activation from the frozen manifest and only prepares a Workspace for execution files", async () => {
  const f = fixture();
  const catalog = f.runtime.options.catalog as ControlToolRegistry;
  catalog.register({
    definition: {
      name: "skill",
      description: "Read Skills",
      parameters: {
        type: "object",
        properties: {
          action: { type: "string" },
          name: { type: "string" },
          versionId: { type: "string" },
          path: { type: "string" },
        },
      },
      environment: { kind: "skill" },
    },
    execute: async () => {
      throw Error("No Worker business execution");
    },
  });
  const text = {
    versionId: "text",
    packageId: "pack",
    name: "text",
    description: "Text",
    digest: "a".repeat(64),
    requirements: { runtime: "none" as const, tools: [], software: [] },
    runtimeMetadata: { disableModelInvocation: false, requiresWorkspaceFiles: false },
  };
  const script = {
    ...text,
    versionId: "script",
    name: "script",
    runtimeMetadata: { ...text.runtimeMetadata, requiresWorkspaceFiles: true },
  };
  const prepare = vi.fn(
    () => ({ requestId: "binding" }) as import("@pi-cloud/protocol").ToolEnvironmentRequest,
  );
  const bindings = await f.runtime.create({
    command: { ...command, payload: { ...command.payload, skillCatalog: [text, script] } },
    environment: prepare,
  });
  const tool = bindings.current().find((t) => t.tool.name === "skill")!.tool as PreparedAgentTool;
  try {
    for (const [n, args] of [
      { action: "read", name: "text" },
      { action: "read", name: "script", path: "references/a.md" },
      { action: "read", name: "script" },
    ].entries()) {
      const prepared = await withToolInvocation(
        { id: `task:${n + 10}`, nativeToolCallId: `call-${n}` },
        () => tool.prepareExecution!(`call-${n}`, args),
      );
      if (n < 2) expect(prepare).not.toHaveBeenCalled();
      else expect(prepare).toHaveBeenCalledOnce();
      expect(prepared.command).toMatchObject({ target: "control", arguments: args });
      prepared.dispose();
    }
    await expect(
      withToolInvocation({ id: "task:20", nativeToolCallId: "unknown" }, () =>
        tool.prepareExecution!("unknown", { action: "read", versionId: "unselected" }),
      ),
    ).rejects.toThrow("not selected");
  } finally {
    f.mailbox.close();
  }
});

it("returns the named child and a concrete status lookup on timeout, without retrying", async () => {
  const { runtime, mailbox } = fixture(undefined, true);
  const bindings = await runtime.create({
    command,
    environment: () => {
      throw Error("Unexpected environment");
    },
  });
  const tool = bindings.current().find((b) => b.tool.name === "subagent")!
    .tool as PreparedAgentTool;
  const wait = vi.spyOn(mailbox, "wait");
  expect(() => tool.prepareArguments?.({ task: "check" })).toThrow();
  const prepared = await withToolInvocation({ id: "task:17", nativeToolCallId: "create" }, () =>
    tool.prepareExecution!("create", { name: "payment-tests", task: "check" }),
  );
  try {
    expect(await prepared.result()).toMatchObject({
      isError: true,
      content: [
        {
          type: "text",
          text: expect.stringContaining(
            'subagent_control({"action":"status","target":"payment-tests"})',
          ),
        },
      ],
      details: { code: "subagent_reply_timeout" },
    });
    expect(wait).toHaveBeenCalledOnce();
  } finally {
    prepared.dispose();
  }
});

it("reports an unconfirmed schedule command without treating its timeout as a child failure", async () => {
  const { runtime, mailbox } = fixture(undefined, true, true);
  try {
    const bindings = await runtime.create({
      command,
      environment: () => {
        throw Error("Unexpected environment");
      },
    });
    const tool = bindings.current().find((b) => b.tool.name === "schedule")!
      .tool as PreparedAgentTool;
    const prepared = await withToolInvocation({ id: "task:8", nativeToolCallId: "call" }, () =>
      tool.prepareExecution!("call", { action: "list" }),
    );
    const result = await prepared.result();
    expect(result).toMatchObject({
      isError: true,
      details: { code: "schedule_reply_timeout", effect: "unknown" },
    });
    prepared.dispose();
  } finally {
    mailbox.close();
  }
});
