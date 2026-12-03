import { executionWorkId } from "@pi-cloud/protocol";
import { CompactRequestDocument } from "./manual-compaction.ts";
import { directoryFailure } from "./workspace-directory-failure.ts";
import { durableToolState } from "@pi-cloud/protocol";
import {
  skillCatalogSection,
  skillSectionAtRequest,
  selectOfferedSkillVersion,
} from "./skill-context.ts";
import { withToolInvocation } from "../tool-invocation.ts";
import {
  modelTaskRegistry,
  nativeModelTask,
  finishNativePreparation,
  type NativeRequestContext,
} from "./model-task-context.ts";
export type { NativeRequestContext } from "./model-task-context.ts";
import { PiTurnError } from "../pi-turn-runtime.ts";
import { publicEgressSection } from "./runtime-capabilities.ts";
import { preserveInterruptedText } from "./interrupted-text.ts";
import { delegationInstructions } from "./delegation-policy.ts";
import type { GuestPublicEgress, AgentThinkingLevel } from "@pi-cloud/protocol";
import { isDeepStrictEqual } from "node:util";
import { measureRunPreparation, type PiCloudMetrics } from "@pi-cloud/observability";
import {
  parseExecutionReference,
  isControlToolCommand,
  type CandidateControlToolCommand,
  type DurableSessionCommit,
} from "@pi-cloud/protocol";
import {
  BACKGROUND_CONTEXT,
  awaitWithContext,
  withAbortSignal,
} from "@earendil-works/chord/context";
import type { Context, JsonValue } from "@earendil-works/chord";
import {
  Harness,
  AgentDoc,
  DEFAULT_COMPACTION_POLICY,
  createRegistry,
  defineExtension,
  section,
  defineDoc,
  defineDocFamily,
  configure,
  GenerationTask,
  ToolTask,
  hook,
  watchEvents,
  type AgentEvent,
  type Conversation,
  type ConversationId,
  type EntryId,
  type Storage,
  type TaskId,
  type Tx,
  type ToolRegistration,
  type AgentChange,
  type HarnessSettings,
} from "@earendil-works/pi-durable";
import type { Api, Model, AssistantMessage } from "@earendil-works/pi-ai";
import type { Models } from "@earendil-works/pi-ai/models";
import {
  ScopedDurableModels,
  type CloudModelPermit,
  type CloudModelRequest,
} from "./scoped-models.ts";
import {
  DurableRemoteTools,
  type WorkspaceWaitLookup,
  type PreparedRemoteInvocation,
  type RemoteInvocation,
} from "./remote-tools.ts";

export const CloudRunDocument = defineDoc<Record<string, JsonValue>>({
  kind: "pi-cloud.run",
  version: 1,
  scope: "conversation",
  history: "rewindable",
  fork: "initial",
  initial: () => ({}),
});
type ConversationCreation = {
  conversationId: number;
  parentConversationId: number;
  ownerTaskId: number;
  at: number | null;
  view: Record<string, JsonValue> | null;
};
const CreationReceipt = defineDocFamily<ConversationCreation, ConversationCreation>({
  kind: "pi-cloud.conversation-creation",
  version: 3,
  scope: "session",
  family: true,
  initial: (receipt) => receipt,
});
const ConversationStop = defineDocFamily<{ stopped: boolean }, boolean>({
  kind: "pi-cloud.conversation-stop",
  version: 1,
  scope: "session",
  family: true,
  initial: (stopped) => ({ stopped }),
});
const ControlRecoveryDocument = defineDocFamily<
  { sequence: number; operationId: string },
  { sequence: number; operationId: string }
>({
  kind: "pi-cloud.tool-recovery",
  version: 1,
  scope: "task",
  family: true,
  initial: (value) => value,
});

type RemoteToolDefinitionsSource = {
  current(): readonly Omit<ToolRegistration, "execute">[];
  subscribe(listener: () => void): () => void;
};
export type DurableRunConfiguration = (
  { turnId: string; runId?: never } | { runId: string; turnId?: never }
) & {
  initialRequestId?: string;
  trackFreshDelegationOrigin?: boolean;
  metrics?: PiCloudMetrics;
  conversationId: number;
  model: Model<Api>;
  autoCompactTokenLimit?: number;
  agent: Omit<AgentChange, "model" | "tools" | "extensions">;
  context: Record<string, JsonValue>;
  skillCatalog?: readonly import("@pi-cloud/protocol").SkillCatalogEntry[];
  recoveredSkillRequest?(lane: number, task: number, call: string): Promise<number>;
  workspaceAvailable?: boolean;
  turnEnvironment?: string;
  remoteTools: () => readonly string[];
  toolHostVersion?: () => { generation: number; releaseId: string } | null;
  recoveryTools?: () => readonly string[];
  tools: readonly ToolRegistration[];
  assertCurrent(): Promise<void>;
  beforeEffect?(signal?: AbortSignal): Promise<void>;
  onBashCancelCommitted?(taskId: number): void;
  onDirectoryFailure?(failure: PiTurnError): void;
  prepareRemote(invocation: RemoteInvocation): Promise<PreparedRemoteInvocation>;
  openModel(
    request: CloudModelRequest,
    native: NativeRequestContext | undefined,
  ): Promise<CloudModelPermit>;
  afterToolRound?(
    generation: number,
    context: import("@earendil-works/chord").Context,
  ): Promise<void>;
  beforeYield?: (
    answer: AssistantMessage,
    generation: number,
  ) => Promise<import("@earendil-works/pi-durable").UserInput | undefined>;
};

/** Pi owns tasks, retry, compaction and cancellation. This family only supplies
 * cloud ports. Conversations in one root Run have distinct model/Tool bindings. */
export class DurableAgentSession {
  readonly #independent: boolean;
  #request: { generation: number; through: number; at?: number; calls?: string[] } | undefined;
  #skillRequest?: { generation: number; section: string | null };
  readonly #bindings = new Map<number, DurableRunConfiguration>();
  readonly #conversations = new Map<number, string>();
  readonly #waiters = new Map<string, Set<() => void>>();
  readonly #abort = new AbortController();
  readonly #registry = createRegistry();
  readonly #installed = new Set<string>();
  #selectionUpdate: Promise<void> = Promise.resolve();
  readonly #unsubscribeTools: (() => void) | undefined;
  readonly #controlPublications = new Map<
    string,
    {
      taskId: number;
      command: CandidateControlToolCommand;
      recovery: NonNullable<CandidateControlToolCommand["recovery"]>;
    }
  >();
  #publishedSequence = 0;
  readonly #models: ScopedDurableModels;
  readonly remote: DurableRemoteTools;
  #harness!: Harness;
  #reserveTokens = DEFAULT_COMPACTION_POLICY.reserveTokens;
  private constructor(
    readonly storage: Storage,
    options: {
      independentSession?: boolean;
      models: Models;
      isInterruptedWorkspaceTool?: WorkspaceWaitLookup;
      remoteTools: readonly Omit<ToolRegistration, "execute">[];
      infrastructureTools?: readonly ToolRegistration[];
      publicEgress?: () => GuestPublicEgress;
      remoteToolUpdates?: RemoteToolDefinitionsSource;
    },
  ) {
    this.#independent = options.independentSession === true;
    this.#models = new ScopedDurableModels(options.models, async (request) => {
      finishNativePreparation();
      const run = await measureRunPreparation(
        request.workId,
        "model_binding_wait",
        this.#bindings.get(request.conversationId)?.metrics,
        async () => {
          const run = await this.#awaitRun(
            request.workId,
            request.conversationId,
            request.options.signal,
          );
          await run.assertCurrent();
          await run.beforeEffect?.(request.options.signal);
          return run;
        },
        {
          ...(request.options.signal ? { signal: request.options.signal } : {}),
          details: { conversationId: request.conversationId },
        },
      );
      const native = nativeModelTask();
      if (native?.conversationId !== run.conversationId)
        throw new Error("Model request has no matching native task invocation");
      return run.openModel(request, native);
    });
    this.remote = new DurableRemoteTools({
      definitions: options.remoteTools,
      onBashCancelCommitted: (lane, task) =>
        this.#bindings.get(lane)?.onBashCancelCommitted?.(task),
      ...(options.isInterruptedWorkspaceTool
        ? { isInterruptedWorkspaceTool: options.isInterruptedWorkspaceTool }
        : {}),
      prepare: (invocation) => this.#prepareRemote(invocation),
      recover: async (invocation) => {
        const prepared = await this.#prepareRemote(invocation);
        try {
          if (isControlToolCommand(prepared.command) && !prepared.command.replyRecovery) {
            if (!prepared.command.recovery)
              throw new Error("Control recovery requires its original reference");
            await this.#publishRecovery(
              invocation.taskId,
              prepared.command,
              prepared.command.recovery,
            );
          } else if (!("replyRecovery" in prepared.command) || !prepared.command.replyRecovery) {
            throw new Error("Remote recovery requires an original reply reference");
          }
          return prepared;
        } catch (error) {
          prepared.dispose();
          throw error;
        }
      },
    });
    for (const definition of this.remote.definitions) this.#installed.add(definition.name);
    this.#registry.install(
      defineExtension({
        name: "pi-cloud-runtime",
        sections: [
          section(
            "workspace-environment",
            (input) => this.#bindings.get(Number(input.conversationId))?.turnEnvironment,
          ),
          section("skills", (input) => {
            const run = this.#bindings.get(Number(input.conversationId));
            return skillCatalogSection(
              run?.skillCatalog ?? [],
              input.agent.tools.map((tool) => tool.name),
              run?.workspaceAvailable === true,
            );
          }),
          ...(options.publicEgress ? [publicEgressSection(options.publicEgress)] : []),
          section("delegation-policy", async (input, context) => {
            if (!input.agent.tools.some((tool) => tool.name === "subagent")) return undefined;
            const run = this.#independent
              ? this.#bindings.get(input.conversationId)?.context
              : await input.read.snapshot(CloudRunDocument, input.conversationId, context);
            return delegationInstructions(
              (run?.selectedThinkingLevel ?? "off") as AgentThinkingLevel,
            );
          }),
        ],
        hooks: [
          hook(GenerationTask, {
            beforeRequest: async (request, api, context) => {
              const run = this.#bindings.get(api.conversationId);
              if (!run) return;
              const offered = new Set(run.remoteTools());
              // Pin publication as the prepared model view leaves the Harness. An
              // earlier reserved Entry can commit after the newest Entry in that view.
              // Keep it across a deferred provider response and a Worker handoff.
              if (offered.has("subagent") && this.#publishedSequence > 0) {
                const through = this.#publishedSequence;
                if (this.#independent) this.#request = { generation: api.taskId, through };
                else
                  await this.#harness.commit(async (tx) => {
                    const doc = await tx.doc(CloudRunDocument, api.conversationId);
                    doc.delegationPreparation = { generation: api.taskId, through };
                  }, context);
              }
              // Pi 1.0 resolves recovered ToolTask executions against agent.tools.
              // The public request hook hides reply-only MCP registrations without
              // changing native tasks, result history or committed storage batches.
              let skillSection: string | null = null;
              const messages = request.messages.map((message) => {
                if (message.role !== "system") return message;
                if (message.sections?.skills !== undefined) skillSection = message.sections.skills;
                return {
                  ...message,
                  ...(message.toolsAdded
                    ? {
                        toolsAdded: message.toolsAdded.filter(
                          (tool) => !tool.name.startsWith("mcp_") || offered.has(tool.name),
                        ),
                      }
                    : {}),
                  ...(message.toolsRemoved
                    ? {
                        toolsRemoved: message.toolsRemoved.filter(
                          (tool) => !tool.name.startsWith("mcp_") || offered.has(tool.name),
                        ),
                      }
                    : {}),
                };
              });
              if (run.recoveredSkillRequest)
                this.#skillRequest = { generation: api.taskId, section: skillSection };
              return { messages };
            },
            afterResponse: async (message, api, context) => {
              if (message.stopReason !== "toolUse") return;
              const run = this.#bindings.get(api.conversationId);
              const calls = message.content.flatMap((block) =>
                block.type === "toolCall" &&
                block.name === "subagent" &&
                (block.arguments.context === "branch" || run?.trackFreshDelegationOrigin)
                  ? [block.id]
                  : [],
              );
              if (!calls.length) return;
              const task = await this.storage.task(api.taskId, context);
              const checkpoint = task?.state.checkpoint as
                { phase?: string; cutoff?: number } | undefined;
              if (
                !checkpoint ||
                !["request", "poll"].includes(checkpoint.phase ?? "") ||
                !Number.isSafeInteger(checkpoint.cutoff)
              )
                throw Error("Missing tool proposal's model request cutoff");
              const at = checkpoint.cutoff!;
              if (this.#independent) {
                if (this.#request?.generation === api.taskId) {
                  this.#request.at = at;
                  this.#request.calls = calls;
                }
                return;
              }
              await this.#harness.commit(async (tx) => {
                const run = await tx.doc(CloudRunDocument, api.conversationId);
                const prep = run.delegationPreparation as
                  { generation?: number; through?: number } | undefined;
                run.delegationRequest = {
                  generation: api.taskId,
                  calls,
                  at,
                  ...(prep?.generation === api.taskId && typeof prep.through === "number"
                    ? { through: prep.through }
                    : {}),
                };
              }, context);
            },
            afterTools: async (_assistant, _results, api, context) => {
              await this.#bindings.get(api.conversationId)?.afterToolRound?.(api.taskId, context);
            },
            onYield: async (answer, api) => {
              const run = this.#bindings.get(api.conversationId);
              const next = await run?.beforeYield?.(answer, api.taskId);
              return next === undefined ? undefined : { continue: next };
            },
          }),
          hook(ToolTask, {
            beforeTool: async (call, api, context) => {
              if (call.name !== "skill" || call.arguments.action !== "read") return;
              const recover = this.#bindings.get(api.conversationId)?.recoveredSkillRequest;
              if (!recover) return;
              const task = await this.storage.task(api.taskId, context);
              const request = this.#skillRequest;
              const section =
                request && task?.owner === request.generation
                  ? request.section
                  : await skillSectionAtRequest(
                      this.storage,
                      api.conversationId,
                      (await recover(api.conversationId, api.taskId, call.id)) as EntryId,
                      context,
                    );
              const versionId = selectOfferedSkillVersion(section, call.arguments);
              return { arguments: { ...call.arguments, versionId } };
            },
          }),
        ],
      }),
    );
    this.#replaceRemoteTools(options.remoteTools);
    this.#unsubscribeTools = options.remoteToolUpdates?.subscribe(() =>
      this.#replaceRemoteTools(options.remoteToolUpdates!.current()),
    );
  }
  #replaceRemoteTools(definitions: readonly Omit<ToolRegistration, "execute">[]): void {
    for (const tool of this.remote.definitions) this.#installed.delete(tool.name);
    this.remote.replaceDefinitions(definitions);
    for (const tool of this.remote.definitions) this.#installed.add(tool.name);
    this.#registry.install(
      defineExtension({
        name: "pi-cloud-remote-tools",
        tools: [...this.remote.definitions],
        hooks: [this.remote.hook],
      }),
    );
    if (this.#bindings.size) {
      this.#selectionUpdate = this.#selectionUpdate.then(async () => {
        for (const run of this.#bindings.values()) {
          if (this.#abort.signal.aborted || this.#bindings.get(run.conversationId) !== run)
            continue;
          const conversation = await this.#harness.conversation(
            run.conversationId as ConversationId,
            BACKGROUND_CONTEXT,
          );
          if (!conversation) continue;
          await conversation.commit(async (tx) => {
            if (this.#bindings.get(run.conversationId) !== run) return;
            const wanted = [
              ...this.remote.definitions.filter(
                (tool) =>
                  run.remoteTools().includes(tool.name) ||
                  run.recoveryTools?.().includes(tool.name),
              ),
              ...run.tools,
            ];
            if (!this.#independent && run.toolHostVersion) {
              const doc = await tx.doc(CloudRunDocument, conversation.id);
              const pin = run.toolHostVersion();
              if (!isDeepStrictEqual(doc.toolHostVersion, pin)) doc.toolHostVersion = pin;
            }
            const state = await tx.doc(AgentDoc, conversation.id);
            if (
              !isDeepStrictEqual(
                state.tools,
                wanted.map((t) => t.name),
              )
            )
              await configure(tx, conversation.id, { tools: wanted });
          }, BACKGROUND_CONTEXT);
        }
      });
      void this.#selectionUpdate.catch((error) => this.#abort.abort(error));
    }
  }
  async refreshRemoteTools(definitions: readonly Omit<ToolRegistration, "execute">[]) {
    this.#replaceRemoteTools(definitions);
    await this.#selectionUpdate;
  }
  async #prepareRemote(invocation: RemoteInvocation): Promise<PreparedRemoteInvocation> {
    const id = this.#conversations.get(invocation.conversationId);
    if (!id) throw new Error("Tool conversation has no cloud Run binding");
    const run = await this.#awaitRun(id, invocation.conversationId, invocation.context.abortSignal);
    await run.assertCurrent();
    await run.beforeEffect?.(invocation.context.abortSignal);
    return run.prepareRemote(invocation);
  }

  #installTools(tools: readonly ToolRegistration[]): void {
    for (const tool of tools) {
      if (this.#installed.has(tool.name)) continue;
      this.#installed.add(tool.name);
      this.#registry.install(
        defineExtension({
          name: `pi-cloud-tool:${tool.name}`,
          tools: [
            {
              ...tool,
              execute: async (args, api, context) => {
                const id = this.#conversations.get(api.conversationId);
                if (!id) throw new Error("Infrastructure Tool has no cloud Run binding");
                const current = await this.#awaitRun(id, api.conversationId, context.abortSignal);
                await current.assertCurrent();
                await current.beforeEffect?.(context.abortSignal);
                const definition = current.tools.find((candidate) => candidate.name === tool.name);
                if (!definition)
                  throw new Error("Infrastructure Tool is unavailable in this conversation");
                return withToolInvocation(
                  { id: `task:${api.taskId}`, nativeToolCallId: api.callId },
                  () => definition.execute(args, api, context),
                );
              },
            },
          ],
        }),
      );
    }
  }
  static async open(
    storage: Storage,
    options: {
      independentSession?: boolean;
      models: Models;
      isInterruptedWorkspaceTool?: WorkspaceWaitLookup;
      remoteTools: readonly Omit<ToolRegistration, "execute">[];
      infrastructureTools?: readonly ToolRegistration[];
      publicEgress?: () => GuestPublicEgress;
      remoteToolUpdates?: RemoteToolDefinitionsSource;
      settings?: HarnessSettings;
      report?: (error: unknown) => void;
    },
    context: Context = BACKGROUND_CONTEXT,
  ): Promise<DurableAgentSession> {
    const session = new DurableAgentSession(storage, options);
    session.#reserveTokens =
      options.settings?.compaction?.reserveTokens ?? DEFAULT_COMPACTION_POLICY.reserveTokens;
    session.#installTools(options.infrastructureTools ?? []);
    try {
      session.#harness = await Harness.open(
        storage,
        {
          models: session.#models.models,
          registry: modelTaskRegistry(session.#registry, (conversationId) =>
            session.#bindings.get(conversationId),
          ),
          // Existing product Runs finish when their foreground work finishes. Keep
          // automatic Compaction blocking until independent background admission is exposed.
          settings: {
            ...options.settings,
            compaction: { ...options.settings?.compaction, backgroundTokens: 0 },
          },
          ...(options.report ? { onReport: options.report } : {}),
        },
        context,
      );
      // Only live task conversations need restored routes. Historical child
      // documents never turn into a lifetime Session bootstrap scan.
      const inspection = await session.#harness.inspect(context);
      for (const conversationId of new Set(
        inspection.tasks.map((task) => task.record.conversationId),
      )) {
        // Harness.open restores task records but leaves scheduling paused. Repair
        // each live Conversation before any other binding can enable scheduling.
        const conversation = await session.#harness.conversation(conversationId, context);
        if (conversation)
          await preserveInterruptedText({
            conversation,
            context,
            assertCurrent: async () => context.abortSignal?.throwIfAborted(),
          });
        if (session.#independent) continue;
        const state = await session.#harness.snapshot(CloudRunDocument, conversationId, context);
        if (typeof state?.runId !== "string" || !state.model) continue;
        session.#conversations.set(conversationId, state.runId);
        session.#models.register(state.runId, conversationId, state.model as unknown as Model<Api>);
      }
      return session;
    } catch (error) {
      session.#unsubscribeTools?.();
      session.#abort.abort(error);
      await session.#harness?.close(BACKGROUND_CONTEXT).catch(() => {});
      throw error;
    }
  }
  get harness(): Harness {
    return this.#harness;
  }
  async bind(
    run: DurableRunConfiguration,
    mode: "initialize" | "reattach" | "reattach-compact" = "initialize",
    writeInitialWorld?: (tx: Tx) => Promise<void>,
  ): Promise<Conversation> {
    const workId = executionWorkId(run);
    await run.assertCurrent();
    if (this.#independent && run.conversationId !== 1)
      throw Error("An independent Session binds its root conversation");
    let conversation = await this.#harness.conversation(
      run.conversationId as ConversationId,
      BACKGROUND_CONTEXT,
    );
    if (!conversation && run.conversationId === 1)
      conversation = await this.#harness.root(BACKGROUND_CONTEXT);
    if (!conversation) throw new Error("Native conversation has not been created");
    await preserveInterruptedText({
      conversation,
      context: BACKGROUND_CONTEXT,
      assertCurrent: run.assertCurrent,
    });
    const previous = this.#independent
      ? undefined
      : await this.#harness.snapshot(CloudRunDocument, conversation.id, BACKGROUND_CONTEXT);
    const descriptor = {
      ...run.model,
      contextWindow:
        run.autoCompactTokenLimit === undefined
          ? run.model.contextWindow
          : Math.min(run.model.contextWindow, run.autoCompactTokenLimit + this.#reserveTokens),
    };
    if (mode !== "initialize") {
      const agent = await this.#harness.snapshot(AgentDoc, conversation.id, BACKGROUND_CONTEXT);
      const requestId = run.initialRequestId ?? workId;
      const maintenance =
        mode === "reattach-compact"
          ? await this.#harness.snapshot(
              CompactRequestDocument,
              conversation.id,
              requestId,
              BACKGROUND_CONTEXT,
            )
          : undefined;
      const receipt =
        mode === "reattach-compact"
          ? maintenance?.runId === workId && maintenance.requestId === requestId
          : await this.storage.submissionByRequest(conversation.id, requestId, BACKGROUND_CONTEXT);
      if (
        !receipt ||
        (!this.#independent &&
          (previous?.runId !== workId ||
            previous.sessionId !== run.context.sessionId ||
            previous.turnId !== run.context.turnId ||
            previous.selectedThinkingLevel !== run.context.selectedThinkingLevel ||
            !isDeepStrictEqual(previous.view, run.context.view) ||
            !previous.model)) ||
        !agent?.model
      )
        throw new Error("Native child restoration state is missing or changed");
      const model = this.#independent ? descriptor : (previous!.model as unknown as Model<Api>);
      if (
        model.provider !== run.model.provider ||
        model.id !== run.model.id ||
        model.api !== run.model.api
      )
        throw new Error("Native child model does not match accepted work");
      const reference = this.#models.register(workId, run.conversationId, model);
      if (!isDeepStrictEqual(agent.model, reference))
        throw new Error("Native child agent configuration is inconsistent");
      this.#bindings.set(run.conversationId, run);
      this.#conversations.set(run.conversationId, workId);
      this.#installTools(run.tools);
      for (const wake of this.#waiters.get(`${workId}:${run.conversationId}`) ?? []) wake();
      return conversation;
    }
    if (typeof previous?.runId === "string" && previous.runId !== workId) {
      const live = await this.#harness.inspect(BACKGROUND_CONTEXT);
      if (live.tasks.some((task) => task.record.conversationId === conversation!.id)) {
        await conversation.abort(BACKGROUND_CONTEXT);
        await conversation.waitForIdle(BACKGROUND_CONTEXT);
        await preserveInterruptedText({
          conversation,
          context: BACKGROUND_CONTEXT,
          assertCurrent: run.assertCurrent,
        });
      }
    }
    this.#bindings.set(run.conversationId, run);
    this.#conversations.set(run.conversationId, workId);
    this.#installTools(run.tools);
    const model = this.#models.register(workId, run.conversationId, descriptor);
    await conversation.commit(async (tx) => {
      if (writeInitialWorld) await writeInitialWorld(tx);
      if (!this.#independent) {
        const baseEntry =
          previous?.runId === workId
            ? (previous.baseEntry ?? null)
            : ((await tx.scanEntries({ conversationId: conversation.id }, 1)).items[0]?.id ?? null);
        const state = await tx.doc(CloudRunDocument, conversation.id);
        for (const key of Object.keys(state)) delete state[key];
        const { headers: _headers, ...modelDescriptor } = descriptor;
        Object.assign(state, run.context, {
          runId: workId,
          ...(run.toolHostVersion ? { toolHostVersion: run.toolHostVersion() } : {}),
          baseEntry,
          ...(previous?.runId === workId && previous.delegationPreparation
            ? { delegationPreparation: previous.delegationPreparation }
            : {}),
          ...(previous?.runId === workId && previous.delegationRequest
            ? { delegationRequest: previous.delegationRequest }
            : {}),
          model: JSON.parse(JSON.stringify(modelDescriptor)),
        });
      }
      await configure(tx, conversation.id, {
        ...run.agent,
        model,
        extensions: this.#registry
          .snapshot()
          .installed()
          .filter(
            (extension) =>
              extension.name === "pi-cloud-runtime" ||
              extension.name === "pi-cloud-remote-tools" ||
              run.tools.some((tool) => extension.name === `pi-cloud-tool:${tool.name}`),
          ),
        tools: [
          ...this.remote.definitions.filter(
            (tool) =>
              run.remoteTools().includes(tool.name) || run.recoveryTools?.().includes(tool.name),
          ),
          ...run.tools,
        ],
      });
    }, BACKGROUND_CONTEXT);
    for (const wake of this.#waiters.get(`${workId}:${run.conversationId}`) ?? []) wake();
    return conversation;
  }
  detach(runId: string, conversationId: number): void {
    const run = this.#bindings.get(conversationId);
    if (run && executionWorkId(run) === runId) {
      this.#bindings.delete(conversationId);
      this.#conversations.delete(conversationId);
    }
    this.#models.forget(runId, conversationId);
  }
  async watch(
    conversationId: number,
    listener: (events: readonly AgentEvent[], context: Context) => Promise<void>,
  ) {
    const stream = await watchEvents(
      this.#harness,
      conversationId as ConversationId,
      BACKGROUND_CONTEXT,
    );
    stream.start(listener);
    return stream;
  }
  async createConversation(input: {
    requestId: string;
    ownerTaskId: number;
    parentConversationId: number;
    at?: number;
    view?: import("@pi-cloud/protocol").ConversationWorkView;
  }): Promise<number> {
    return this.#harness.commit(async (tx) => {
      const stopped = await this.storage.findDocument(
        { kind: "pi-cloud.conversation-stop", scope: { kind: "session" }, key: input.requestId },
        "current",
        BACKGROUND_CONTEXT,
      );
      if (stopped)
        throw new PiTurnError(
          "native_conversation_cancelled",
          "Native child creation was cancelled",
          false,
        );
      const existing = await this.storage.findDocument(
        {
          kind: "pi-cloud.conversation-creation",
          scope: { kind: "session" },
          key: input.requestId,
        },
        "current",
        BACKGROUND_CONTEXT,
      );
      if (existing) {
        const stored = await this.storage.document(existing.id, "current", BACKGROUND_CONTEXT);
        if (typeof stored?.value.conversationId !== "number")
          throw new Error("Native creation receipt is corrupt");
        if (
          stored.value.ownerTaskId !== input.ownerTaskId ||
          stored.value.parentConversationId !== input.parentConversationId ||
          stored.value.at !== (input.at ?? null) ||
          !isDeepStrictEqual(stored.value.view, input.view ?? null)
        )
          throw new PiTurnError(
            "idempotency_conflict",
            "Native creation identity was reused with different arguments",
            false,
          );
        return stored.value.conversationId;
      }
      const caller = await tx.task(input.ownerTaskId as TaskId);
      const generation = caller?.owner === undefined ? undefined : await tx.task(caller.owner);
      if (
        caller?.kind !== "pi.tool" ||
        caller.abortRequested ||
        ["completing", "terminal"].includes(caller.state.status) ||
        caller.conversationId !== input.parentConversationId ||
        generation?.kind !== "pi.generation" ||
        generation.conversationId !== input.parentConversationId
      )
        throw new PiTurnError(
          "native_conversation_closed",
          "Child creation requires the calling Tool's native generation",
          false,
        );
      // A completing task waits for its owned work. Owning the child under the
      // delegation Tool would prevent the parent from reaching its reply Tool.
      const ownership = { kind: "task" as const, taskId: generation.id };
      const created =
        input.at === undefined
          ? await tx.createConversation({ ownership })
          : await tx.forkConversation(
              input.parentConversationId as ConversationId,
              input.at as EntryId,
              { ownership },
            );
      await tx.doc(CreationReceipt, input.requestId, {
        conversationId: created.id,
        parentConversationId: input.parentConversationId,
        ownerTaskId: input.ownerTaskId,
        at: input.at ?? null,
        view: input.view ? JSON.parse(JSON.stringify(input.view)) : null,
      });
      return created.id;
    }, BACKGROUND_CONTEXT);
  }
  async stopConversation(requestId: string): Promise<void> {
    await this.#harness.commit(async (tx) => {
      await tx.doc(ConversationStop, requestId, true);
    }, BACKGROUND_CONTEXT);
    const receipt = await this.#harness.snapshot(CreationReceipt, requestId, BACKGROUND_CONTEXT);
    if (receipt)
      await (
        await this.#harness.conversation(
          receipt.conversationId as ConversationId,
          BACKGROUND_CONTEXT,
        )
      )?.abort(BACKGROUND_CONTEXT);
  }
  async activeConversationViews(
    runId: string,
  ): Promise<
    Array<{ conversationId: number; view: import("@pi-cloud/protocol").ConversationWorkView }>
  > {
    const result: Array<{
      conversationId: number;
      view: import("@pi-cloud/protocol").ConversationWorkView;
    }> = [];
    const inspection = await this.#harness.inspect(BACKGROUND_CONTEXT);
    for (const id of new Set(inspection.tasks.map(({ record }) => record.conversationId))) {
      const bound = this.#bindings.get(id);
      const saved = this.#independent
        ? undefined
        : await this.#harness.snapshot(CloudRunDocument, id, BACKGROUND_CONTEXT);
      const view = this.#independent
        ? bound && executionWorkId(bound) === runId
          ? bound.context.view
          : undefined
        : saved?.runId === runId
          ? saved.view
          : undefined;
      if (view)
        result.push({
          conversationId: id,
          view: view as unknown as import("@pi-cloud/protocol").ConversationWorkView,
        });
    }
    return result;
  }
  async delegationPoint(conversationId: number, callId: string) {
    if (this.#independent) {
      const request = this.#request;
      if (request?.at && request.calls?.includes(callId))
        return { requestEntry: request.at, through: request.through };
      return undefined;
    }
    const run = await this.#harness.snapshot(
      CloudRunDocument,
      conversationId as ConversationId,
      BACKGROUND_CONTEXT,
    );
    const request = run?.delegationRequest as
      { at?: number; through?: number; calls?: string[] } | undefined;
    if (
      !request?.calls?.includes(callId) ||
      !Number.isSafeInteger(request.at) ||
      !Number.isSafeInteger(request.through)
    )
      throw Error("Missing original model request for the delegation");
    return { requestEntry: request.at!, through: request.through! };
  }
  async childAnchor(conversationId: number, nativeCallId?: string): Promise<number | undefined> {
    if (this.#independent)
      return nativeCallId === undefined
        ? undefined
        : (await this.delegationPoint(conversationId, nativeCallId))?.requestEntry;
    const state = await this.#harness.snapshot(
      CloudRunDocument,
      conversationId as ConversationId,
      BACKGROUND_CONTEXT,
    );
    if (nativeCallId !== undefined) {
      const request = state?.delegationRequest as { at?: number; calls?: string[] } | undefined;
      if (!request?.calls?.includes(nativeCallId) || !Number.isSafeInteger(request.at))
        throw Error("No frozen model request for this delegation");
      return request.at;
    }
    return typeof state?.baseEntry === "number" ? state.baseEntry : undefined;
  }
  preparePublication(commit: DurableSessionCommit) {
    const prepared = this.remote.preparePublication(commit);
    const tools = [...prepared.tools];
    let afterCommit: (() => void)[] | undefined;
    for (const write of commit.writes) {
      if (write.type === "entry") {
        const entry = write.value as { kind: string; conversationId: number };
        if (entry.kind !== "pi.tool-result") continue;
        const binding = this.#bindings.get(entry.conversationId);
        const failure =
          binding?.onDirectoryFailure && directoryFailure(entry, entry.conversationId);
        if (failure) (afterCommit ??= []).push(() => binding.onDirectoryFailure?.(failure));
        continue;
      }
      if (write.type !== "document.create") continue;
      const record = write.record as { id: number; kind: string; key?: string };
      if (record.kind !== "pi-cloud.tool-recovery" || !record.key) continue;
      const pending = this.#controlPublications.get(record.key);
      if (!pending) throw new Error("Native recovery has no prepared dispatch");
      tools.push({
        taskId: pending.taskId,
        command: {
          ...pending.command,
          recovery: { ...pending.recovery, documentId: record.id },
        },
      });
    }
    return {
      ...prepared,
      tools,
      confirmed: () => {
        prepared.confirmed();
        this.#publishedSequence = commit.seq;
        for (const notify of afterCommit ?? []) notify();
      },
    };
  }
  async #publishRecovery(
    taskId: number,
    command: CandidateControlToolCommand,
    recovery: NonNullable<CandidateControlToolCommand["recovery"]>,
  ): Promise<void> {
    const runId = parseExecutionReference(command.executionReference).runId;
    const binding = this.#bindings.get(command.conversationId);
    if (!binding || executionWorkId(binding) !== runId)
      throw new Error("Native recovery invocation has ended");
    await binding.assertCurrent();
    if (this.#controlPublications.has(command.operationId))
      throw new Error("Native recovery is already publishing");
    this.#controlPublications.set(command.operationId, { taskId, command, recovery });
    try {
      await this.#harness.commit(async (tx) => {
        const task = await tx.task(taskId as TaskId);
        const tool = durableToolState(task);
        if (!tool?.intent || !tool.running || tool.conversationId !== command.conversationId)
          throw new Error("Native recovery invocation has ended");
        const seed = { sequence: recovery.sequence, operationId: recovery.operationId };
        const value = await tx.doc(
          ControlRecoveryDocument,
          taskId as TaskId,
          command.operationId,
          seed,
        );
        if (!isDeepStrictEqual(JSON.parse(JSON.stringify(value)), seed))
          throw new Error("Native recovery identity changed");
      }, BACKGROUND_CONTEXT);
    } finally {
      this.#controlPublications.delete(command.operationId);
    }
  }
  async #awaitRun(
    runId: string,
    conversationId: number,
    signal?: AbortSignal,
  ): Promise<DurableRunConfiguration> {
    const id = `${runId}:${conversationId}`;
    while (true) {
      const bound = this.#bindings.get(conversationId);
      this.#abort.signal.throwIfAborted();
      if (bound && executionWorkId(bound) === runId) return bound;
      const context = withAbortSignal(
        signal ? AbortSignal.any([signal, this.#abort.signal]) : this.#abort.signal,
        BACKGROUND_CONTEXT,
      );
      let wake!: () => void;
      const ready = new Promise<void>((resolve) => {
        wake = resolve;
      });
      const waiters = this.#waiters.get(id) ?? new Set<() => void>();
      waiters.add(wake);
      this.#waiters.set(id, waiters);
      try {
        await awaitWithContext(ready, context);
      } finally {
        waiters.delete(wake);
        if (!waiters.size) this.#waiters.delete(id);
      }
    }
  }
  async close(): Promise<void> {
    this.#unsubscribeTools?.();
    this.#abort.abort(new Error("Native Session owner closed"));
    try {
      await this.#selectionUpdate.catch(() => {});
      await this.#harness.close(BACKGROUND_CONTEXT);
    } finally {
      this.remote.close();
      this.#bindings.clear();
      this.#conversations.clear();
    }
  }
}
