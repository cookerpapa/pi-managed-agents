import { displaySections } from "@pi-cloud/protocol";
import { parseDelegatedAgentDirectory, parseDelegatedAgentHistory } from "@pi-cloud/protocol";
import {
  type ConversationHistoryQuery,
  parseConversationSearchResult,
  type ConversationSearchResult,
} from "@pi-cloud/protocol";
import {
  parseConversationStatusResource,
  type ConversationStatusResource,
  parseConversationCompactResource,
  type ConversationCompactResource,
} from "@pi-cloud/protocol";

import {
  parseInputQueueResource,
  parseQueuedInputActionResult,
  type InputQueueResource,
  type QueuedInputAction,
  type QueuedInputActionResult,
  parseReturnedInputsResource,
  type ReturnedInputsResource,
  parseAcceptedTurnCancellationResource,
  parseSessionStopReceipt,
  parseSessionManagementReceipt,
  type SessionManagementRequest,
  type SessionPosition,
  parseSessionWorkStatus,
  parseAcceptedConversationInputResource,
  parseConversationDetailResource,
  parseConversationListResource,
  parseConversationTreeResource,
  parseNavigationChildren,
  parseConversationForkResource,
  parseConversationPruneResource,
  parseModelCatalogResource,
  parseSessionModelResource,
  parseRunResource,
  parseSessionResource,
  parseTenantIdentityResource,
  parseConversationWorkspaceBindingResource,
  type ConversationDetailResource,
  type ConversationListResource,
  type ConversationTreeResource,
  type ConversationTreeView,
  type ConversationForkResource,
  type ConversationPruneResource,
  type AcceptedTurnCancellationResource,
  type AcceptedConversationInputResource,
  type RunResource,
  type SessionModelSelection,
  type ModelCatalogResource,
  type SessionModelResource,
  type ExecutionMode,
  type SessionResource,
  type TenantIdentityResource,
  type TurnThinkingLevel,
  type ConversationWorkspaceBindingResource,
} from "@pi-cloud/protocol";
import { request, jsonRequest, type FetchImplementation } from "./http.ts";
import { streamSessionEvents, type StreamSessionEventsOptions } from "./sse.ts";
export class SessionApi {
  readonly #fetch: FetchImplementation;
  readonly #authorizationToken: string | undefined;
  constructor(
    fetchImplementation: FetchImplementation = globalThis.fetch.bind(globalThis),
    authorizationToken?: string,
    baseUrl?: string,
  ) {
    if (baseUrl !== undefined && !["http:", "https:"].includes(new URL(baseUrl).protocol))
      throw new TypeError("Invalid Session API origin");
    this.#fetch =
      baseUrl === undefined
        ? fetchImplementation
        : (input, init) =>
            fetchImplementation(typeof input === "string" ? new URL(input, baseUrl) : input, init);
    if (
      authorizationToken !== undefined &&
      (!/^[A-Za-z0-9._~+/=-]{32,4096}$/.test(authorizationToken) ||
        /[\r\n]/.test(authorizationToken))
    ) {
      throw new TypeError("authorizationToken is invalid");
    }
    this.#authorizationToken = authorizationToken;
  }
  async getIdentity(): Promise<TenantIdentityResource> {
    return parseTenantIdentityResource(
      await request(this.#fetch, "/v1/identity", { method: "GET" }, this.#authorizationToken),
    );
  }
  async getModelCatalog(): Promise<ModelCatalogResource> {
    return parseModelCatalogResource(
      await request(this.#fetch, "/v1/models", { method: "GET" }, this.#authorizationToken),
    );
  }
  async getSessionModel(sessionId: string): Promise<SessionModelResource> {
    return parseSessionModelResource(
      await request(
        this.#fetch,
        `/v1/sessions/${encodeURIComponent(sessionId)}/model`,
        { method: "GET" },
        this.#authorizationToken,
      ),
    );
  }
  async getRun(runId: string): Promise<RunResource> {
    return parseRunResource(
      await request(
        this.#fetch,
        `/v1/runs/${encodeURIComponent(runId)}`,
        { method: "GET" },
        this.#authorizationToken,
      ),
    );
  }
  async updateSessionModel(
    sessionId: string,
    selection: SessionModelSelection,
  ): Promise<SessionModelResource> {
    return parseSessionModelResource(
      await request(
        this.#fetch,
        `/v1/sessions/${encodeURIComponent(sessionId)}/model`,
        jsonRequest(selection, undefined, "PUT"),
        this.#authorizationToken,
      ),
    );
  }
  async listConversations(cursor?: string): Promise<ConversationListResource> {
    return parseConversationListResource(
      await request(
        this.#fetch,
        `/v1/conversations${cursor === undefined ? "" : `?cursor=${encodeURIComponent(cursor)}`}`,
        { method: "GET" },
        this.#authorizationToken,
      ),
    );
  }
  async deleteConversation(sessionId: string): Promise<void> {
    await request(
      this.#fetch,
      `/v1/conversations/${encodeURIComponent(sessionId)}`,
      { method: "DELETE" },
      this.#authorizationToken,
    );
  }
  async rebindConversationWorkspace(
    sessionId: string,
    workspaceId: string,
    idempotencyKey: string,
    workingDirectory?: string,
  ): Promise<ConversationWorkspaceBindingResource> {
    return parseConversationWorkspaceBindingResource(
      await request(
        this.#fetch,
        `/v1/conversations/${encodeURIComponent(sessionId)}/workspace`,
        jsonRequest(
          { workspaceId, ...(workingDirectory === undefined ? {} : { workingDirectory }) },
          idempotencyKey,
          "PUT",
        ),
        this.#authorizationToken,
      ),
    );
  }
  async getConversationStatus(
    sessionId: string,
    signal?: AbortSignal,
  ): Promise<ConversationStatusResource> {
    return parseConversationStatusResource(
      await request(
        this.#fetch,
        `/v1/conversations/${encodeURIComponent(sessionId)}/status`,
        { method: "GET", ...(signal ? { signal } : {}) },
        this.#authorizationToken,
      ),
    );
  }

  async compactConversation(
    sessionId: string,
    instructions: string,
    key: string,
  ): Promise<ConversationCompactResource> {
    return parseConversationCompactResource(
      await request(
        this.#fetch,
        `/v1/conversations/${encodeURIComponent(sessionId)}/compact`,
        jsonRequest(instructions ? { instructions } : {}, key),
        this.#authorizationToken,
      ),
    );
  }
  async withdrawUnclaimedCompact(
    sessionId: string,
    commandId: string,
  ): Promise<ConversationCompactResource> {
    return parseConversationCompactResource(
      await request(
        this.#fetch,
        `/v1/conversations/${encodeURIComponent(sessionId)}/compact/${encodeURIComponent(commandId)}/withdrawal`,
        { method: "POST" },
        this.#authorizationToken,
      ),
    );
  }
  async getCompaction(
    sessionId: string,
    commandId?: string,
    signal?: AbortSignal,
  ): Promise<ConversationCompactResource | null> {
    const value = await request(
      this.#fetch,
      `/v1/conversations/${encodeURIComponent(sessionId)}/compact${commandId ? "/" + encodeURIComponent(commandId) : ""}`,
      { method: "GET", ...(signal ? { signal } : {}) },
      this.#authorizationToken,
    );
    return value === null ? null : parseConversationCompactResource(value);
  }
  async listDelegatedAgents(root: string, cursor?: string, signal?: AbortSignal) {
    const url =
      `/v1/conversations/${encodeURIComponent(root)}/agents` +
      (cursor ? "?cursor=" + encodeURIComponent(cursor) : "");
    return parseDelegatedAgentDirectory(
      await request(
        this.#fetch,
        url,
        { method: "GET", ...(signal ? { signal } : {}) },
        this.#authorizationToken,
      ),
    );
  }

  async delegatedAgentHistory(root: string, agent: string, before?: string, signal?: AbortSignal) {
    const url =
      `/v1/conversations/${encodeURIComponent(root)}/agents/${encodeURIComponent(agent)}/history` +
      (before ? "?before=" + encodeURIComponent(before) : "");
    return parseDelegatedAgentHistory(
      await request(
        this.#fetch,
        url,
        { method: "GET", ...(signal ? { signal } : {}) },
        this.#authorizationToken,
      ),
    );
  }
  async getConversation(
    sessionId: string,
    query: ConversationHistoryQuery = {},
    signal?: AbortSignal,
  ): Promise<ConversationDetailResource> {
    const page = parseConversationDetailResource(
      await request(
        this.#fetch,
        `/v1/conversations/${encodeURIComponent(sessionId)}?${new URLSearchParams(Object.entries(query).filter((pair): pair is [string, string] => typeof pair[1] === "string"))}`,
        { method: "GET", ...(signal ? { signal } : {}) },
        this.#authorizationToken,
      ),
    );
    return page.timeline ? { ...page, turns: displaySections(page) } : page;
  }
  async searchConversation(
    sessionId: string,
    text: string,
    before?: string,
    signal?: AbortSignal,
  ): Promise<ConversationSearchResult> {
    const params = new URLSearchParams({ q: text, ...(before ? { before } : {}) });
    return parseConversationSearchResult(
      await request(
        this.#fetch,
        `/v1/conversations/${encodeURIComponent(sessionId)}/search?${params}`,
        { method: "GET", ...(signal ? { signal } : {}) },
        this.#authorizationToken,
      ),
    );
  }
  conversationExportUrl(sessionId: string): string {
    return `/v1/conversations/${encodeURIComponent(sessionId)}/export`;
  }
  async getNavigationChildren(sessionId: string, entryId: string, after: string) {
    return parseNavigationChildren(
      await request(
        this.#fetch,
        `/v1/conversations/${encodeURIComponent(sessionId)}/tree/children?${new URLSearchParams({ entryId, after })}`,
        { method: "GET" },
        this.#authorizationToken,
      ),
    );
  }

  async getConversationTree(
    sessionId: string,
    view: ConversationTreeView,
    navigation: {
      branchSessionId?: string;
      beforeEntryId?: string;
      aroundTurnId?: string;
      aroundEntryId?: string;
      aroundPosition?: string;
      beforePosition?: string;
      afterPosition?: string;
      afterEntryId?: string;
      flowId?: string;
    } = {},
  ): Promise<ConversationTreeResource> {
    return parseConversationTreeResource(
      await request(
        this.#fetch,
        `/v1/conversations/${encodeURIComponent(sessionId)}/tree?${new URLSearchParams({ view, ...navigation })}`,
        { method: "GET" },
        this.#authorizationToken,
      ),
    );
  }
  async forkAtPosition(
    sessionId: string,
    position: string,
    title: string | undefined,
    idempotencyKey: string,
  ): Promise<ConversationForkResource> {
    return parseConversationForkResource(
      await request(
        this.#fetch,
        `/v1/conversations/${encodeURIComponent(sessionId)}/forks`,
        jsonRequest({ position, ...(title === undefined ? {} : { title }) }, idempotencyKey),
        this.#authorizationToken,
      ),
    );
  }
  async pruneAtPosition(
    sessionId: string,
    position: string,
    idempotencyKey: string,
  ): Promise<ConversationPruneResource> {
    return parseConversationPruneResource(
      await request(
        this.#fetch,
        `/v1/conversations/${encodeURIComponent(sessionId)}/prunes`,
        jsonRequest({ position }, idempotencyKey),
        this.#authorizationToken,
      ),
    );
  }
  async forkConversation(
    sessionId: string,
    turnId: string,
    entryId: string,
    title: string | undefined,
    idempotencyKey: string,
  ): Promise<ConversationForkResource> {
    return parseConversationForkResource(
      await request(
        this.#fetch,
        `/v1/conversations/${encodeURIComponent(sessionId)}/forks`,
        jsonRequest({ turnId, entryId, ...(title === undefined ? {} : { title }) }, idempotencyKey),
        this.#authorizationToken,
      ),
    );
  }
  async pruneConversation(
    sessionId: string,
    turnId: string,
    entryId: string,
    idempotencyKey: string,
  ): Promise<ConversationPruneResource> {
    return parseConversationPruneResource(
      await request(
        this.#fetch,
        `/v1/conversations/${encodeURIComponent(sessionId)}/prunes`,
        jsonRequest({ turnId, entryId }, idempotencyKey),
        this.#authorizationToken,
      ),
    );
  }
  async createSession(
    projectId: string,
    workspaceId: string,
    title: string,
    executionMode: ExecutionMode,
    sandboxProfileKey:
      import("@pi-cloud/protocol").DevelopmentEnvironmentProfileKey | undefined = executionMode ===
    "development_environment"
      ? undefined
      : "standard",
    workingDirectory = executionMode === "development_environment" ? "/home/user" : "/workspace",
    model?: SessionModelSelection,
  ): Promise<SessionResource> {
    return parseSessionResource(
      await request(
        this.#fetch,
        `/v1/projects/${encodeURIComponent(projectId)}/sessions`,
        jsonRequest({
          workspaceId,
          title,
          ...(model === undefined ? {} : { model }),
          executionMode,
          ...(sandboxProfileKey === undefined ? {} : { sandboxProfileKey }),
          workingDirectory,
        }),
        this.#authorizationToken,
      ),
    );
  }
  async inputReceipt(
    sessionId: string,
    key: string,
  ): Promise<{ status: "accepted" | "unconfirmed" }> {
    const value = (await request(
      this.#fetch,
      `/v1/sessions/${encodeURIComponent(sessionId)}/input-receipt?key=${encodeURIComponent(key)}`,
      { method: "GET" },
      this.#authorizationToken,
    )) as { status?: unknown };
    if (value.status !== "accepted" && value.status !== "unconfirmed")
      throw new Error("Invalid input receipt");
    return { status: value.status };
  }
  async acceptTurn(
    sessionId: string,
    prompt: string,
    idempotencyKey: string,
    thinkingLevel?: TurnThinkingLevel,
    uploadIds?: string[],
    whenBusy?: "follow_up" | "steer",
  ): Promise<AcceptedConversationInputResource> {
    return parseAcceptedConversationInputResource(
      await request(
        this.#fetch,
        `/v1/sessions/${encodeURIComponent(sessionId)}/turns`,
        jsonRequest(
          {
            prompt,
            ...(uploadIds?.length ? { uploadIds } : {}),
            ...(thinkingLevel === undefined ? {} : { thinkingLevel }),
            ...(whenBusy === undefined ? {} : { whenBusy }),
          },
          idempotencyKey,
        ),
        this.#authorizationToken,
      ),
    );
  }
  async getInputQueue(
    sessionId: string,
    signal?: AbortSignal,
    page?: { afterPosition: number; revision: string },
  ): Promise<InputQueueResource> {
    const query = page
      ? `?${new URLSearchParams({ afterPosition: String(page.afterPosition), revision: page.revision })}`
      : "";
    return parseInputQueueResource(
      await request(
        this.#fetch,
        `/v1/sessions/${encodeURIComponent(sessionId)}/queued-inputs${query}`,
        {
          method: "GET",
          signal: signal
            ? AbortSignal.any([signal, AbortSignal.timeout(10_000)])
            : AbortSignal.timeout(10_000),
        },
        this.#authorizationToken,
      ),
    );
  }
  async mutateQueuedInput(
    sessionId: string,
    inputId: string,
    action: QueuedInputAction,
    idempotencyKey: string,
  ): Promise<QueuedInputActionResult> {
    return parseQueuedInputActionResult(
      await request(
        this.#fetch,
        `/v1/sessions/${encodeURIComponent(sessionId)}/queued-inputs/${encodeURIComponent(inputId)}/actions`,
        { ...jsonRequest(action, idempotencyKey), signal: AbortSignal.timeout(10_000) },
        this.#authorizationToken,
      ),
    );
  }
  async getReturnedInputs(
    sessionId: string,
    signal?: AbortSignal,
    page: { requestId?: string; afterPosition?: number } = {},
  ): Promise<ReturnedInputsResource> {
    const params = new URLSearchParams();
    if (page.requestId) params.set("requestId", page.requestId);
    if (page.afterPosition) params.set("afterPosition", String(page.afterPosition));
    const query = params.size ? `?${params.toString()}` : "";
    return parseReturnedInputsResource(
      await request(
        this.#fetch,
        `/v1/sessions/${encodeURIComponent(sessionId)}/returned-inputs${query}`,
        {
          signal: signal
            ? AbortSignal.any([signal, AbortSignal.timeout(10_000)])
            : AbortSignal.timeout(10_000),
        },
        this.#authorizationToken,
      ),
    );
  }
  async acknowledgeReturnedInputs(
    sessionId: string,
    requestId: string,
    signal?: AbortSignal,
  ): Promise<void> {
    await request(
      this.#fetch,
      `/v1/sessions/${encodeURIComponent(sessionId)}/returned-inputs/acknowledgements`,
      {
        ...jsonRequest({ requestId }),
        signal: signal
          ? AbortSignal.any([signal, AbortSignal.timeout(10_000)])
          : AbortSignal.timeout(10_000),
      },
      this.#authorizationToken,
    );
  }
  async getSessionWorkStatus(sessionId: string) {
    return parseSessionWorkStatus(
      await request(
        this.#fetch,
        `/v1/sessions/${encodeURIComponent(sessionId)}/work-status`,
        {},
        this.#authorizationToken,
      ),
    );
  }
  async manageSessions(sessionId: string, command: SessionManagementRequest) {
    return parseSessionManagementReceipt(
      await request(
        this.#fetch,
        `/v1/sessions/${encodeURIComponent(sessionId)}/management-actions`,
        jsonRequest(command),
        this.#authorizationToken,
      ),
    );
  }
  async stopSession(
    sessionId: string,
    position: SessionPosition,
    options: { scheduleId?: string } = {},
  ) {
    return parseSessionStopReceipt(
      await request(
        this.#fetch,
        `/v1/sessions/${encodeURIComponent(sessionId)}/stop`,
        jsonRequest({ position, ...options }),
        this.#authorizationToken,
      ),
    );
  }
  async cancelTurn(
    sessionId: string,
    turnId: string,
    idempotencyKey: string,
    options: number | { scheduleId: string; gracePeriodMs?: number } = 2_000,
  ): Promise<AcceptedTurnCancellationResource> {
    const cancellation =
      typeof options === "number"
        ? { gracePeriodMs: options }
        : { scheduleId: options.scheduleId, gracePeriodMs: options.gracePeriodMs ?? 2_000 };
    return parseAcceptedTurnCancellationResource(
      await request(
        this.#fetch,
        `/v1/sessions/${encodeURIComponent(sessionId)}/turns/${encodeURIComponent(turnId)}/cancellations`,
        jsonRequest(cancellation, idempotencyKey),
        this.#authorizationToken,
      ),
    );
  }
  streamSession(
    options: Omit<StreamSessionEventsOptions, "fetchImplementation" | "authorizationToken">,
  ) {
    return streamSessionEvents({
      ...options,
      fetchImplementation: this.#fetch,
      ...(this.#authorizationToken ? { authorizationToken: this.#authorizationToken } : {}),
    });
  }
}
