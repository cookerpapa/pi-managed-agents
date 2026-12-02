import { segmentWorkspaceTools } from "./segment-workspace-tools.mjs";
// An independent Session sees scoped directory definitions and its own original reply waits.
import assert from "node:assert/strict";
import {
  CLOUD_TOOL_NAMES,
  createExecutionReference,
  durableControlIntent,
  MCP_TOOL_TIMEOUT_MS,
  TOOL_REPLY_DELIVERY_MARGIN_MS,
} from "@pi-cloud/protocol";
import { withToolInvocation } from "@pi-cloud/sandbox-supervisor";
import { WorkerToolRuntime } from "../../../packages/supervisor-host/src/tools/worker-tool-runtime.ts";
import { restoreToolReply } from "../../../packages/supervisor-host/src/tool-reply-result.ts";
import { controlToolCatalog } from "@pi-cloud/runtime-core/control-tool-catalog";

const empty = controlToolCatalog([]);
const emptyDirectory = { read: () => empty, subscribe: () => () => {} };

export async function segmentWorkerTools({
  job,
  opened,
  catalog,
  mailbox,
  codec,
  delegationPoint,
  versions,
  scoped,
}) {
  const workspace = segmentWorkspaceTools(job, mailbox, codec);
  const scope = job.scope;
  const originals = new Map(
    (opened.originalToolIntents ?? []).map((intent) => [intent.taskId, intent]),
  );
  const life = new AbortController();
  if (originals.size)
    await mailbox.restore(
      [...originals.values()].map((o) => ({ operationId: o.command.operationId, reply: o.reply })),
      life.signal,
    );
  const allowed =
    catalog?.forActor({
      tenantId: scope.tenantId,
      userId: job.owner_user_id,
      root: !job.parent_session_id,
    }) ?? emptyDirectory;
  let platform = versions ? catalog.snapshot : undefined;
  if (versions && opened.resumed && opened.catalogSelection) {
    const saved = opened.catalogSelection;
    platform = await versions.versionCatalog(saved.generation, saved.releaseId);
    if (!platform) throw Error("The catalog selected for the interrupted request has expired");
  }
  let recordedGeneration = opened.catalogSelection?.generation;
  let selectedDirectory = await scoped?.load();
  let scopedImplementations = new Map();
  let priorLive, priorPlatform, merged;
  const directory = versions
    ? {
        subscribe: scoped ? () => () => {} : allowed.subscribe,
        read() {
          const live = selectedDirectory ?? allowed.read();
          if (priorLive !== live || priorPlatform !== platform) {
            const connections = selectedDirectory?.connections ?? [];
            scopedImplementations = new Map(
              connections.flatMap((c) =>
                c.catalog.tools.map((t) => [
                  t.name,
                  {
                    releaseId: c.releaseId,
                    generation: c.generation,
                    replay: "never",
                    catalogScope: c.scope,
                  },
                ]),
              ),
            );
            merged = controlToolCatalog([
              ...(selectedDirectory
                ? connections.flatMap((c) => c.catalog.tools)
                : live.tools.filter((t) => t.name.startsWith("mcp_"))),
              ...(platform?.catalog.tools ?? []).filter(
                (t) =>
                  t.environment.kind === "none" || (!!scoped && t.environment.kind === "skill"),
              ),
            ]);
            priorLive = live;
            priorPlatform = platform;
          }
          return merged;
        },
      }
    : allowed;
  const source = await new WorkerToolRuntime({
    namedSubagents: true,
    publishedSessionCommands: !!versions,
    independentSessions: true,
    maximumDepth: null,
    catalog: directory,
    implementation: (name) =>
      versions && !name.startsWith("mcp_") && platform
        ? {
            releaseId:
              platform.catalog.tools.find((t) => t.name === name)?.commandRelease ??
              platform.releaseId,
            generation: platform.generation,
            replay: platform.replayable.includes(name) ? "safe" : "never",
          }
        : scoped
          ? scopedImplementations.get(name)
          : catalog?.implementation(name),
    nativeConversations: {
      // Independent Session commands receive the source of this specific proposal below.
      childAnchor: async () => null,
      originalControlIntent: (_ref, lane, task) => {
        if (!opened.originalControlIntent) throw Error("Missing sealed original control intent");
        return opened.originalControlIntent(lane, task);
      },
      conversationDepth: async () => (job.parent_session_id ? 1 : 0),
      recoveredControlToolNames: () => [...originals.values()].map((o) => o.reply.toolName),
    },
    wait: (id, call, name, signal, imageScope, recovery) => {
      const waiting = restoreToolReply(
        recovery ? mailbox.resumeWait(id, recovery, signal) : mailbox.wait(id, call, name, signal),
        codec,
        imageScope,
        signal,
      );
      return {
        ...waiting,
        result: waiting.result.then((r) => {
          if (r.directoryHint) scoped?.hint(r.directoryHint);
          return r;
        }),
      };
    },
  }).create({
    command: {
      payload: {
        ...scope,
        executionReference: createExecutionReference(
          scope.writerId,
          scope.runId,
          scope.fencingToken,
        ),
        piSession: { conversationId: 1 },
        sessionKind: job.parent_session_id ? "subagent" : "conversation",
        toolCapabilities: job.workspace_grant?.tools ?? [],
        get skillCatalog() {
          return selectedDirectory?.skills ?? [];
        },
      },
    },
    environment: () => {
      throw Error("Control tool requested a sandbox");
    },
  });
  const current = () =>
    source
      .current()
      .filter(({ tool }) => !CLOUD_TOOL_NAMES.includes(tool.name))
      .filter(
        ({ tool }) =>
          tool.name === "send_message" ||
          (tool.name === "subagent" && !job.parent_session_id) ||
          (tool.name.startsWith("mcp_") && !job.parent_session_id) ||
          (!!versions &&
            (tool.name !== "subagent" || !job.parent_session_id) &&
            !!platform?.catalog.tools.some(
              (t) =>
                t.name === tool.name &&
                (t.environment.kind === "none" || (!!scoped && t.environment.kind === "skill")),
            )),
      );
  return {
    selectionChange() {
      if (!platform || recordedGeneration === platform.generation) return;
      const selection = { generation: platform.generation, releaseId: platform.releaseId };
      return {
        selection,
        confirmed() {
          recordedGeneration = selection.generation;
        },
      };
    },
    version: () =>
      platform ? { releaseId: platform.releaseId, generation: platform.generation } : null,
    skillCatalog: () => selectedDirectory?.skills ?? [],
    async refresh() {
      const directory = await scoped?.load();
      const changed = directory !== selectedDirectory;
      selectedDirectory = directory;
      return this.advance() || changed;
    },
    advance() {
      const latest = catalog?.snapshot;
      if (!versions || latest === platform) return false;
      platform = latest;
      return true;
    },
    definitions: {
      current: () => [...current().map((b) => b.tool), ...workspace.definitions],
      subscribe: source.subscribe,
    },
    offered: () => [
      ...workspace.definitions.map((t) => t.name),
      ...current()
        .filter((b) => b.offered && !b.tool.recoveryOnly)
        .map((b) => b.tool.name),
    ],
    workspacePublication: (commit, effects) => workspace.publication(commit, effects),
    close: () => {
      workspace.close();
      life.abort();
    },
    async prepare(v) {
      if (CLOUD_TOOL_NAMES.includes(v.toolName)) return workspace.prepare(v);
      const tool = current().find((b) => b.tool.name === v.toolName)?.tool;
      if (!tool) throw Error("Tool is no longer available");
      const point =
        v.toolName === "subagent" && !v.recovery
          ? ((await delegationPoint(v.conversationId, v.callId)) ??
            (await opened.pendingDelegationPoint?.(v.conversationId, v.taskId, v.callId)))
          : undefined;
      if (v.toolName === "subagent" && !v.recovery && !point)
        throw Error("Missing subagent model request boundary");
      const prepared = await withToolInvocation(
        { id: "task:" + v.taskId, nativeToolCallId: v.callId },
        () =>
          v.recovery
            ? tool.prepareRecovery(v.callId, v.args, v.context.abortSignal, originals.get(v.taskId))
            : tool.prepareExecution(v.callId, v.args, v.context.abortSignal),
      );
      return point
        ? {
            ...prepared,
            command: {
              ...prepared.command,
              delegationPoint: point,
              contextAnchor: v.args.context === "branch" ? point.requestEntry : null,
            },
          }
        : prepared;
    },
  };
}

export async function segmentControlReferences(commit, effects, scope, replies) {
  const tools = (effects?.tools ?? []).filter(
    ({ command }) =>
      !CLOUD_TOOL_NAMES.includes(command.toolName) || command.implementation !== undefined,
  );
  const position = tools.some(({ command: c }) => c.implementation?.catalogScope)
    ? await replies.mailbox.replyPosition()
    : undefined;
  return tools.map(({ taskId, command: c }) => {
    const ref = {
      target: c.target,
      taskId,
      scope,
      conversationId: c.conversationId,
      toolName: c.toolName,
      contextAnchor: c.contextAnchor,
      ...(c.delegationPoint ? { delegationPoint: c.delegationPoint } : {}),
      operationId: c.operationId,
      replyTopic: replies.replyTopic,
      ...(c.recovery ? { recovery: c.recovery } : {}),
    };
    if (!c.implementation?.catalogScope)
      return c.implementation ? { ...ref, implementation: c.implementation } : ref;
    const intent = durableControlIntent(commit, ref);
    assert.equal(intent.callId, c.nativeCallId);
    assert.deepEqual(intent.arguments, c.arguments);
    assert.equal(position.topic, replies.replyTopic);
    return {
      ...ref,
      implementation: c.implementation,
      replyRecovery: {
        ...position,
        deadlineAt: Date.parse(c.occurredAt) + MCP_TOOL_TIMEOUT_MS + TOOL_REPLY_DELIVERY_MARGIN_MS,
        toolCallId: c.nativeCallId,
        toolName: c.toolName,
      },
    };
  });
}
