import { SessionPositionSchema } from "./protocol-primitives.ts";
import { ResourceBackendSelectionSchema } from "./resource-backend.ts";
import { WorkspaceCapacityGiBSchema } from "./workspace-capacity.ts";
import { ScheduledOriginSchema } from "./scheduled-origin.ts";
import { CompactStateSchema, ConversationCompactResourceSchema } from "./conversation-commands.ts";
import { MAX_AGENT_INPUT_CHARACTERS, assertUserInputBudget } from "./agent-input-budget.ts";
import { NativeInputAcceptedSchema } from "./native-inputs.ts";
import {
  MAX_INHERITED_CONTEXT_ENTRIES,
  MAX_INHERITED_CONTEXT_TEXT_CHARACTERS,
} from "./inherited-context.ts";
import { Type, type Static, type TSchema } from "typebox";
import { Value } from "typebox/value";
import { ModelIdSchema } from "./model-catalog.ts";
import { AgentThinkingLevelSchema } from "./agent-profile.ts";
import {
  NonNegativeSafeIntegerSchema,
  OpaqueIdSchema,
  PositiveSafeIntegerSchema,
  ExecutionModeSchema,
  UtcTimestampSchema,
  UuidSchema,
} from "./protocol-primitives.ts";
import {
  AssistantMessagePhaseSchema,
  ProviderHostedWebSearchActionSchema,
  SessionStateSchema,
  TurnCancellationReasonSchema,
} from "./event-envelope.ts";
import {
  EnvironmentRuntimeSnapshotSchema,
  ProjectEnvironmentResourceSchema,
} from "./environment.ts";
import { DevelopmentEnvironmentProfileKeySchema } from "./development-environment-profile.ts";
import { UserUploadIdsSchema, UserUploadsSchema } from "./user-upload.ts";
// Pi's native Entry identity is opaque; product Session/Run IDs remain UUIDs.
const PiEntryIdSchema = Type.String({ minLength: 1, maxLength: 512 });

export const TurnThinkingLevelSchema = AgentThinkingLevelSchema;

export const IdempotencyKeySchema = Type.String({
  minLength: 1,
  maxLength: 256,
  pattern: "^[A-Za-z0-9][A-Za-z0-9._:-]*$",
});

export const TenantApiRoleSchema = Type.Union([
  Type.Literal("owner"),
  Type.Literal("member"),
  Type.Literal("viewer"),
]);

export const DeepSeekModelIdSchema = ModelIdSchema;

export const OpenAICodexModelIdSchema = ModelIdSchema;

export const ProviderModelSelectionSchema = Type.Union([
  Type.Object(
    { provider: Type.Literal("deepseek"), modelId: DeepSeekModelIdSchema },
    { additionalProperties: false },
  ),
  Type.Object(
    { provider: Type.Literal("openai-codex"), modelId: OpenAICodexModelIdSchema },
    { additionalProperties: false },
  ),
]);

export const SessionModelSelectionSchema = Type.Union([
  Type.Object(
    {
      provider: Type.Literal("deepseek"),
      modelId: DeepSeekModelIdSchema,
      thinkingLevel: TurnThinkingLevelSchema,
      fastMode: Type.Literal(false),
    },
    { additionalProperties: false },
  ),
  Type.Object(
    {
      provider: Type.Literal("openai-codex"),
      modelId: OpenAICodexModelIdSchema,
      thinkingLevel: TurnThinkingLevelSchema,
      fastMode: Type.Boolean(),
    },
    { additionalProperties: false },
  ),
]);

export const ReplaceModelConfigurationRequestSchema = ProviderModelSelectionSchema;

export const ModelCatalogEntryResourceSchema = Type.Union([
  Type.Object(
    {
      provider: Type.Literal("deepseek"),
      modelId: DeepSeekModelIdSchema,
      displayName: Type.String({ minLength: 1, maxLength: 128 }),
      default: Type.Boolean(),
      thinkingLevels: Type.Array(TurnThinkingLevelSchema, {
        minItems: 1,
        maxItems: 8,
        uniqueItems: true,
      }),
      defaultThinkingLevel: TurnThinkingLevelSchema,
      fastModeAvailable: Type.Literal(false),
    },
    { additionalProperties: false },
  ),
  Type.Object(
    {
      provider: Type.Literal("openai-codex"),
      modelId: OpenAICodexModelIdSchema,
      displayName: Type.String({ minLength: 1, maxLength: 128 }),
      default: Type.Boolean(),
      thinkingLevels: Type.Array(TurnThinkingLevelSchema, {
        minItems: 1,
        maxItems: 8,
        uniqueItems: true,
      }),
      defaultThinkingLevel: TurnThinkingLevelSchema,
      fastModeAvailable: Type.Boolean(),
    },
    { additionalProperties: false },
  ),
]);

export const ModelCatalogResourceSchema = Type.Object(
  {
    revision: Type.String({ pattern: "^[a-f0-9]{64}$" }),
    defaultModel: ProviderModelSelectionSchema,
    reloadFailed: Type.Boolean(),
    models: Type.Array(ModelCatalogEntryResourceSchema, { minItems: 1 }),
  },
  { additionalProperties: false },
);

export const UpdateSessionModelRequestSchema = SessionModelSelectionSchema;

export const SessionModelResourceSchema = Type.Union([
  Type.Object(
    {
      sessionId: UuidSchema,
      modelProfileId: UuidSchema,
      provider: Type.Literal("deepseek"),
      modelId: DeepSeekModelIdSchema,
      displayName: Type.String({ minLength: 1, maxLength: 128 }),
      thinkingLevel: TurnThinkingLevelSchema,
      fastMode: Type.Literal(false),
    },
    { additionalProperties: false },
  ),
  Type.Object(
    {
      sessionId: UuidSchema,
      modelProfileId: UuidSchema,
      provider: Type.Literal("openai-codex"),
      modelId: OpenAICodexModelIdSchema,
      displayName: Type.String({ minLength: 1, maxLength: 128 }),
      thinkingLevel: TurnThinkingLevelSchema,
      fastMode: Type.Boolean(),
    },
    { additionalProperties: false },
  ),
]);

export const ModelConfigurationResourceSchema = Type.Union([
  Type.Object(
    {
      mode: Type.Literal("deterministic"),
      provider: Type.Literal("pi-cloud-fake"),
      modelId: Type.Literal("pi-cloud-fake"),
      configured: Type.Literal(false),
      routeVersion: PositiveSafeIntegerSchema,
      updatedAt: UtcTimestampSchema,
    },
    { additionalProperties: false },
  ),
  Type.Object(
    {
      mode: Type.Literal("real"),
      provider: Type.Literal("deepseek"),
      modelId: DeepSeekModelIdSchema,
      configured: Type.Literal(true),
      routeVersion: PositiveSafeIntegerSchema,
      updatedAt: UtcTimestampSchema,
    },
    { additionalProperties: false },
  ),
  Type.Object(
    {
      mode: Type.Literal("real"),
      provider: Type.Literal("openai-codex"),
      modelId: OpenAICodexModelIdSchema,
      configured: Type.Literal(true),
      routeVersion: PositiveSafeIntegerSchema,
      updatedAt: UtcTimestampSchema,
    },
    { additionalProperties: false },
  ),
]);

export const ReplaceCubeProxyConfigurationRequestSchema = Type.Object(
  {
    enabled: Type.Boolean(),
    proxyUrl: Type.Optional(
      Type.String({
        minLength: 9,
        maxLength: 2_048,
        pattern: "^https?://[^\\s\\u0000-\\u001f\\u007f]+$",
      }),
    ),
  },
  { additionalProperties: false },
);

export const CubeProxyConfigurationResourceSchema = Type.Object(
  {
    enabled: Type.Boolean(),
    configured: Type.Boolean(),
    proxyUrl: Type.Optional(Type.String({ minLength: 9, maxLength: 2_048 })),
    revision: NonNegativeSafeIntegerSchema,
    updatedAt: Type.Optional(UtcTimestampSchema),
  },
  { additionalProperties: false },
);

export const InternalCubeProxyConfigurationResourceSchema = Type.Object(
  {
    enabled: Type.Boolean(),
    upstreamProxyUrl: Type.Optional(Type.String({ minLength: 9, maxLength: 2_048 })),
    revision: NonNegativeSafeIntegerSchema,
  },
  { additionalProperties: false },
);

export const AccountUsernameSchema = Type.String({
  minLength: 3,
  maxLength: 48,
  pattern: "^[A-Za-z0-9][A-Za-z0-9._-]{2,47}$",
});

const IdentityUsernameSchema = Type.String({
  minLength: 1,
  maxLength: 255,
  pattern: "^[A-Za-z0-9][A-Za-z0-9._-]{0,254}$",
});

export const TenantIdentityResourceSchema = Type.Object(
  {
    tenantId: UuidSchema,
    tenantSlug: Type.String({ minLength: 1, maxLength: 256 }),
    userId: UuidSchema,
    username: Type.Optional(IdentityUsernameSchema),
    displayName: Type.String({ minLength: 1, maxLength: 256 }),
    role: TenantApiRoleSchema,
    authenticationKind: Type.Union([
      Type.Literal("local"),
      Type.Literal("api"),
      Type.Literal("system"),
    ]),
    platformAdministrator: Type.Boolean(),
  },
  { additionalProperties: false },
);

export const AuthenticationConfigurationResourceSchema = Type.Object(
  {
    local: Type.Object(
      { login: Type.Boolean(), registration: Type.Boolean() },
      { additionalProperties: false },
    ),
  },
  { additionalProperties: false },
);

const AccountPasswordSchema = Type.String({ minLength: 10, maxLength: 128 });

export const RegisterAccountRequestSchema = Type.Object(
  {
    username: AccountUsernameSchema,
    displayName: Type.String({ minLength: 1, maxLength: 256 }),
    password: AccountPasswordSchema,
  },
  { additionalProperties: false },
);

export const LoginAccountRequestSchema = Type.Object(
  {
    username: AccountUsernameSchema,
    password: AccountPasswordSchema,
  },
  { additionalProperties: false },
);

export const AuthSessionResourceSchema = Type.Object(
  {
    identity: TenantIdentityResourceSchema,
    expiresAt: UtcTimestampSchema,
  },
  { additionalProperties: false },
);

export const LogoutResourceSchema = Type.Object(
  { loggedOut: Type.Literal(true) },
  { additionalProperties: false },
);

export const CreateTenantRegistrationRequestSchema = Type.Object(
  {
    tenantSlug: Type.String({ minLength: 1, maxLength: 128 }),
    displayName: Type.String({ minLength: 1, maxLength: 256 }),
  },
  { additionalProperties: false },
);

export const TenantRegistrationResourceSchema = Type.Object(
  {
    tenantId: UuidSchema,
    tenantSlug: Type.String({ minLength: 1, maxLength: 64 }),
    userId: UuidSchema,
    displayName: Type.String({ minLength: 1, maxLength: 256 }),
    role: Type.Literal("owner"),
    apiToken: Type.String({
      minLength: 84,
      maxLength: 297,
      pattern:
        "^pck_[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[1-8][0-9a-fA-F]{3}-[89abAB][0-9a-fA-F]{3}-[0-9a-fA-F]{12}\\.[A-Za-z0-9_-]{43,256}$",
    }),
  },
  { additionalProperties: false },
);

export const WorkspaceSourceRequestSchema = Type.Union([
  Type.Object({ kind: Type.Literal("empty") }, { additionalProperties: false }),
  Type.Object({ kind: Type.Literal("sample_java") }, { additionalProperties: false }),
]);

export const WorkspaceSourceResourceSchema = Type.Union([
  Type.Object(
    { kind: Type.Literal("empty"), status: Type.Literal("ready") },
    { additionalProperties: false },
  ),
  Type.Object(
    { kind: Type.Literal("sample_java"), status: Type.Literal("ready") },
    { additionalProperties: false },
  ),
]);

export const CreateProjectRequestSchema = Type.Object(
  {
    name: Type.String({ minLength: 1, maxLength: 256 }),
    source: Type.Optional(WorkspaceSourceRequestSchema),
    backend: Type.Optional(ResourceBackendSelectionSchema),
  },
  { additionalProperties: false },
);

export const ProjectResourceSchema = Type.Object(
  {
    projectId: UuidSchema,
    workspaceId: UuidSchema,
    name: Type.String({ minLength: 1, maxLength: 256 }),
    createdAt: UtcTimestampSchema,
    source: WorkspaceSourceResourceSchema,
    environment: ProjectEnvironmentResourceSchema,
  },
  { additionalProperties: false },
);

export const CreateSessionRequestSchema = Type.Object(
  {
    workspaceId: UuidSchema,
    title: Type.String({ minLength: 1, maxLength: 256 }),
    model: Type.Optional(SessionModelSelectionSchema),
    executionMode: Type.Optional(ExecutionModeSchema),
    sandboxProfileKey: Type.Optional(DevelopmentEnvironmentProfileKeySchema),
    workingDirectory: Type.Optional(
      Type.String({
        minLength: 1,
        maxLength: 4_096,
        pattern: "^/",
      }),
    ),
  },
  { additionalProperties: false },
);

export const ConversationWorkspaceStateSchema = Type.Union([
  Type.Literal("unassigned"),
  Type.Literal("attached"),
  Type.Literal("missing"),
]);

export const SessionResourceSchema = Type.Object(
  {
    sessionId: UuidSchema,
    title: Type.String({ minLength: 1, maxLength: 256 }),
    projectId: UuidSchema,
    workspaceId: UuidSchema,
    developmentEnvironmentId: Type.Optional(UuidSchema),
    workspaceState: ConversationWorkspaceStateSchema,
    workingDirectoryMissing: Type.Optional(Type.Literal(true)),
    state: Type.Literal("cold"),
    executionMode: ExecutionModeSchema,
    sandboxProfileKey: DevelopmentEnvironmentProfileKeySchema,
    workingDirectory: Type.Union([
      Type.String({ minLength: 1, maxLength: 4_096, pattern: "^/" }),
      Type.Null(),
    ]),
    modelProfileId: UuidSchema,
    createdAt: UtcTimestampSchema,
  },
  { additionalProperties: false },
);

export const ConversationTurnStateSchema = Type.Union([
  Type.Literal("queued"),
  Type.Literal("running"),
  Type.Literal("cancelling"),
  Type.Literal("completed"),
  Type.Literal("failed"),
  Type.Literal("cancelled"),
]);

export const ConversationSummaryResourceSchema = Type.Object(
  {
    sessionId: UuidSchema,
    title: Type.String({ minLength: 1, maxLength: 256 }),
    projectId: UuidSchema,
    workspaceId: UuidSchema,
    developmentEnvironmentId: Type.Optional(UuidSchema),
    workspaceName: Type.String({ minLength: 1, maxLength: 256 }),
    workspaceState: ConversationWorkspaceStateSchema,
    workingDirectoryMissing: Type.Optional(Type.Literal(true)),
    developmentMachineFaulted: Type.Optional(Type.Literal(true)),
    state: SessionStateSchema,
    executionMode: ExecutionModeSchema,
    sandboxProfileKey: DevelopmentEnvironmentProfileKeySchema,
    workingDirectory: Type.Union([
      Type.String({ minLength: 1, maxLength: 4_096, pattern: "^/" }),
      Type.Null(),
    ]),
    managementActions: Type.Optional(Type.Literal(true)),
    turnCount: NonNegativeSafeIntegerSchema,
    createdAt: UtcTimestampSchema,
    updatedAt: UtcTimestampSchema,
    lastActiveAt: UtcTimestampSchema,
  },
  { additionalProperties: false },
);

export const DelegatedSessionContextModeSchema = Type.Union([
  Type.Literal("fresh"),
  Type.Literal("branch"),
]);

export const DelegatedSessionSandboxModeSchema = Type.Union([
  Type.Literal("none"),
  Type.Literal("shared"),
  Type.Literal("ephemeral"),
]);

export const DelegatedSessionStateSchema = Type.Union([
  Type.Literal("preparing"),
  Type.Literal("running"),
  Type.Literal("completed"),
  Type.Literal("failed"),
  Type.Literal("cancelled"),
  Type.Literal("unknown"),
]);

/**
 * An independently addressable view of a delegated Agent lane. Its product
 * Session ID scopes queueing, events and inspection; the canonical Pi context
 * remains a lane in the parent's physical Pi Session. It is never a human
 * conversation Fork.
 */
export const DelegatedSessionSummaryResourceSchema = Type.Object(
  {
    executionId: UuidSchema,
    sessionId: UuidSchema,
    parentSessionId: UuidSchema,
    rootSessionId: UuidSchema,
    parentExecutionId: Type.Optional(UuidSchema),
    depth: PositiveSafeIntegerSchema,
    parentTurnId: UuidSchema,
    parentToolCallId: Type.String({ minLength: 1, maxLength: 128 }),
    turnId: UuidSchema,
    title: Type.String({ minLength: 1, maxLength: 256 }),
    contextMode: DelegatedSessionContextModeSchema,
    sandboxMode: DelegatedSessionSandboxModeSchema,
    state: DelegatedSessionStateSchema,
    workspaceName: Type.String({ minLength: 1, maxLength: 256 }),
    createdAt: UtcTimestampSchema,
    settledAt: Type.Optional(UtcTimestampSchema),
  },
  { additionalProperties: false },
);

export const ConversationListResourceSchema = Type.Object(
  {
    conversations: Type.Array(ConversationSummaryResourceSchema, { maxItems: 100 }),
    delegatedSessions: Type.Array(DelegatedSessionSummaryResourceSchema, { maxItems: 500 }),
    truncated: Type.Boolean(),
    nextCursor: Type.Optional(
      Type.String({ minLength: 1, maxLength: 256, pattern: "^[A-Za-z0-9_-]+$" }),
    ),
  },
  { additionalProperties: false },
);

export const ConversationSessionResourceSchema = Type.Object(
  {
    sessionId: UuidSchema,
    title: Type.String({ minLength: 1, maxLength: 256 }),
    projectId: UuidSchema,
    workspaceId: UuidSchema,
    developmentEnvironmentId: Type.Optional(UuidSchema),
    workspaceState: ConversationWorkspaceStateSchema,
    workingDirectoryMissing: Type.Optional(Type.Literal(true)),
    developmentMachineFaulted: Type.Optional(Type.Literal(true)),
    state: SessionStateSchema,
    executionMode: ExecutionModeSchema,
    sandboxProfileKey: DevelopmentEnvironmentProfileKeySchema,
    workingDirectory: Type.Union([
      Type.String({ minLength: 1, maxLength: 4_096, pattern: "^/" }),
      Type.Null(),
    ]),
    previousWorkingDirectory: Type.Optional(
      Type.String({ minLength: 1, maxLength: 4_096, pattern: "^/" }),
    ),
    modelProfileId: UuidSchema,
    createdAt: UtcTimestampSchema,
    updatedAt: UtcTimestampSchema,
    lastActiveAt: UtcTimestampSchema,
    forkSource: Type.Optional(
      Type.Object(
        {
          sessionId: UuidSchema,
          turnId: Type.Optional(UuidSchema),
          entryId: Type.Optional(PiEntryIdSchema),
          position: Type.Optional(HistoryCursorSchema),
          title: Type.Union([Type.String({ minLength: 1, maxLength: 256 }), Type.Null()]),
        },
        { additionalProperties: false },
      ),
    ),
  },
  { additionalProperties: false },
);

export const WorkspaceSummaryResourceSchema = Type.Object(
  {
    workspaceId: UuidSchema,
    projectId: UuidSchema,
    name: Type.String({ minLength: 1, maxLength: 256 }),
    sessionCount: NonNegativeSafeIntegerSchema,
    createdAt: UtcTimestampSchema,
    lastActiveAt: UtcTimestampSchema,
  },
  { additionalProperties: false },
);

export const WorkspaceListResourceSchema = Type.Object(
  {
    workspaces: Type.Array(WorkspaceSummaryResourceSchema, { maxItems: 100 }),
    truncated: Type.Boolean(),
  },
  { additionalProperties: false },
);

export const WorkspaceDeletionResourceSchema = Type.Object(
  {
    operationId: UuidSchema,
    workspaceId: UuidSchema,
    storageState: Type.Union([Type.Literal("pending"), Type.Literal("purged")]),
    detachedSessionCount: NonNegativeSafeIntegerSchema,
    replayed: Type.Boolean(),
    deletedAt: UtcTimestampSchema,
  },
  { additionalProperties: false },
);

export const RebindConversationWorkspaceRequestSchema = Type.Object(
  {
    workspaceId: UuidSchema,
    workingDirectory: Type.Optional(Type.String({ minLength: 1, maxLength: 4096, pattern: "^/" })),
  },
  { additionalProperties: false },
);

export const ConversationWorkspaceBindingResourceSchema = Type.Object(
  {
    operationId: UuidSchema,
    sessionId: UuidSchema,
    projectId: UuidSchema,
    workspaceId: UuidSchema,
    workspaceName: Type.String({ minLength: 1, maxLength: 256 }),
    workspaceState: Type.Literal("attached"),
    replayed: Type.Boolean(),
    boundAt: UtcTimestampSchema,
  },
  { additionalProperties: false },
);

export const DevelopmentEnvironmentStateSchema = Type.Union([
  Type.Literal("recovering"),
  Type.Literal("requested"),
  Type.Literal("provisioning"),
  Type.Literal("running"),
  Type.Literal("paused"),
  Type.Literal("releasing"),
  Type.Literal("released"),
  Type.Literal("failed"),
  Type.Literal("unknown"),
]);

export const DevelopmentEnvironmentActionSchema = Type.Union([
  Type.Literal("pause"),
  Type.Literal("resume"),
  Type.Literal("release"),
]);

export const CreateDevelopmentEnvironmentRequestSchema = Type.Object(
  {
    name: Type.String({
      minLength: 1,
      maxLength: 64,
      pattern: "^(?!\\s)(?!.*\\s$)[^\\u0000-\\u001f\\u007f]+$",
    }),
    profileKey: DevelopmentEnvironmentProfileKeySchema,
    backend: Type.Optional(ResourceBackendSelectionSchema),
    workspaceCapacityGiB: Type.Optional(WorkspaceCapacityGiBSchema),
  },
  { additionalProperties: false },
);

export const DevelopmentEnvironmentActionRequestSchema = Type.Object(
  { action: DevelopmentEnvironmentActionSchema },
  { additionalProperties: false },
);

export const DevelopmentEnvironmentResourceSchema = Type.Object(
  {
    environmentId: UuidSchema,
    projectId: UuidSchema,
    workspaceId: UuidSchema,
    workspaceName: Type.String({ minLength: 1, maxLength: 256 }),
    state: DevelopmentEnvironmentStateSchema,
    creationPending: Type.Boolean(),
    desiredState: Type.Union([
      Type.Literal("running"),
      Type.Literal("paused"),
      Type.Literal("released"),
    ]),
    profileKey: DevelopmentEnvironmentProfileKeySchema,
    cpuCount: PositiveSafeIntegerSchema,
    memoryMiB: PositiveSafeIntegerSchema,
    systemDiskGiB: PositiveSafeIntegerSchema,
    ipAddress: Type.Optional(Type.String({ minLength: 7, maxLength: 45 })),
    failureCode: Type.Optional(Type.String({ minLength: 1, maxLength: 128 })),
    createdAt: UtcTimestampSchema,
    updatedAt: UtcTimestampSchema,
    releasedAt: Type.Optional(UtcTimestampSchema),
  },
  { additionalProperties: false },
);

export const DevelopmentEnvironmentListResourceSchema = Type.Object(
  {
    environments: Type.Array(DevelopmentEnvironmentResourceSchema, { maxItems: 100 }),
    profiles: Type.Array(
      Type.Object(
        {
          key: DevelopmentEnvironmentProfileKeySchema,
          label: Type.String({ minLength: 1, maxLength: 64 }),
          cpuCount: PositiveSafeIntegerSchema,
          memoryMiB: PositiveSafeIntegerSchema,
          systemDiskGiB: PositiveSafeIntegerSchema,
          recommended: Type.Boolean(),
        },
        { additionalProperties: false },
      ),
      { minItems: 1, maxItems: 8 },
    ),
    truncated: Type.Boolean(),
  },
  { additionalProperties: false },
);

export const ConversationTranscriptItemResourceSchema = Type.Union([
  Type.Object(
    {
      historyCursor: Type.Optional(HistoryCursorSchema),
      kind: Type.Literal("user"),
      source: Type.Optional(Type.Literal("agent")),
      scheduledOrigin: Type.Optional(ScheduledOriginSchema),
      messageId: OpaqueIdSchema,
      inputId: Type.String({ minLength: 1, maxLength: 128 }),
      text: Type.String({ maxLength: MAX_AGENT_INPUT_CHARACTERS }),
      uploads: Type.Optional(UserUploadsSchema),
      firstSequence: NonNegativeSafeIntegerSchema,
      lastSequence: NonNegativeSafeIntegerSchema,
    },
    { additionalProperties: false },
  ),
  Type.Object(
    {
      historyCursor: Type.Optional(HistoryCursorSchema),
      kind: Type.Literal("tool_preparing"),
      toolCallId: Type.String({ minLength: 1, maxLength: 1024 }),
      toolName: Type.String({ minLength: 1, maxLength: 1024 }),
      firstSequence: PositiveSafeIntegerSchema,
      startedAt: UtcTimestampSchema,
    },
    { additionalProperties: false },
  ),
  Type.Object(
    {
      historyCursor: Type.Optional(HistoryCursorSchema),
      kind: Type.Literal("hosted_search"),
      activityId: Type.String({ minLength: 1, maxLength: 256 }),
      status: Type.Union([
        Type.Literal("running"),
        Type.Literal("completed"),
        Type.Literal("failed"),
      ]),
      action: Type.Optional(ProviderHostedWebSearchActionSchema),
      firstSequence: PositiveSafeIntegerSchema,
      lastSequence: Type.Optional(PositiveSafeIntegerSchema),
    },
    { additionalProperties: false },
  ),
  Type.Object(
    {
      historyCursor: Type.Optional(HistoryCursorSchema),
      kind: Type.Literal("text"),
      interrupted: Type.Optional(Type.Literal(true)),
      messageId: Type.Optional(OpaqueIdSchema),
      text: Type.String(),
      phase: Type.Optional(AssistantMessagePhaseSchema),
      firstSequence: PositiveSafeIntegerSchema,
      lastSequence: PositiveSafeIntegerSchema,
    },
    { additionalProperties: false },
  ),
  Type.Object(
    {
      historyCursor: Type.Optional(HistoryCursorSchema),
      kind: Type.Literal("tool"),
      toolCallId: Type.String({ minLength: 1, maxLength: 1_024 }),
      toolName: Type.String({ minLength: 1, maxLength: 1_024 }),
      input: Type.Unknown(),
      output: Type.Optional(Type.Unknown()),
      status: Type.Union([
        Type.Literal("running"),
        Type.Literal("completed"),
        Type.Literal("failed"),
        Type.Literal("unknown"),
      ]),
      firstSequence: PositiveSafeIntegerSchema,
      lastSequence: Type.Optional(PositiveSafeIntegerSchema),
      startedAt: UtcTimestampSchema,
      completedAt: Type.Optional(UtcTimestampSchema),
    },
    { additionalProperties: false },
  ),
  Type.Object(
    {
      historyCursor: Type.Optional(HistoryCursorSchema),
      kind: Type.Literal("notification"),
      level: Type.Union([Type.Literal("info"), Type.Literal("warning"), Type.Literal("error")]),
      message: Type.String({ maxLength: 16_384 }),
      sequence: PositiveSafeIntegerSchema,
    },
    { additionalProperties: false },
  ),
  Type.Object(
    {
      historyCursor: Type.Optional(HistoryCursorSchema),
      kind: Type.Literal("compaction"),
      reason: Type.Union([
        Type.Literal("manual"),
        Type.Literal("threshold"),
        Type.Literal("overflow"),
      ]),
      status: Type.Union([
        Type.Literal("running"),
        Type.Literal("completed"),
        Type.Literal("aborted"),
        Type.Literal("failed"),
      ]),
      willRetry: Type.Boolean(),
      tokensBefore: Type.Optional(Type.Integer({ minimum: 0 })),
      estimatedTokensAfter: Type.Optional(Type.Integer({ minimum: 0 })),
      firstSequence: PositiveSafeIntegerSchema,
      lastSequence: Type.Optional(PositiveSafeIntegerSchema),
    },
    { additionalProperties: false },
  ),
  Type.Object(
    {
      historyCursor: Type.Optional(HistoryCursorSchema),
      kind: Type.Literal("retry"),
      nextSamplingAttempt: PositiveSafeIntegerSchema,
      maximumSamplingAttempts: Type.Optional(PositiveSafeIntegerSchema),
      delayMs: Type.Optional(Type.Integer({ minimum: 0, maximum: 300_000 })),
      sequence: PositiveSafeIntegerSchema,
    },
    { additionalProperties: false },
  ),
]);

export const DelegatedAgentDirectorySchema = Type.Object(
  {
    agents: Type.Array(
      Type.Object(
        {
          agentId: UuidSchema,
          name: Type.Optional(Type.String()),
          task: Type.String(),
          state: DelegatedSessionStateSchema,
        },
        { additionalProperties: false },
      ),
      { maxItems: 24 },
    ),
    nextCursor: Type.Optional(UuidSchema),
  },
  { additionalProperties: false },
);
export const DelegatedAgentHistorySchema = Type.Object(
  {
    entries: Type.Array(
      Type.Object(
        {
          entryId: PositiveSafeIntegerSchema,
          runId: UuidSchema,
          items: Type.Array(ConversationTranscriptItemResourceSchema),
          calls: Type.Optional(
            Type.Array(
              Type.Object(
                { name: Type.String(), input: Type.Unknown() },
                { additionalProperties: false },
              ),
            ),
          ),
        },
        { additionalProperties: false },
      ),
      { maxItems: 32 },
    ),
    before: Type.Optional(Type.String({ maxLength: 256 })),
  },
  { additionalProperties: false },
);
export type DelegatedAgentDirectory = Static<typeof DelegatedAgentDirectorySchema>;
export type DelegatedAgentHistory = Static<typeof DelegatedAgentHistorySchema>;
export function parseDelegatedAgentDirectory(value: unknown): DelegatedAgentDirectory {
  return parseSchema(DelegatedAgentDirectorySchema, value, "delegated agent directory");
}
export function parseDelegatedAgentHistory(value: unknown): DelegatedAgentHistory {
  return parseSchema(DelegatedAgentHistorySchema, value, "delegated agent history");
}
export const ConversationTurnTranscriptResourceSchema = Type.Object(
  {
    schemaVersion: Type.Literal(1),
    throughSequence: NonNegativeSafeIntegerSchema,
    items: Type.Array(ConversationTranscriptItemResourceSchema, { maxItems: 10_000 }),
    startedSequence: Type.Union([PositiveSafeIntegerSchema, Type.Null()]),
    terminalSequence: Type.Union([PositiveSafeIntegerSchema, Type.Null()]),
    stopReason: Type.Union([Type.String({ minLength: 1, maxLength: 256 }), Type.Null()]),
    failure: Type.Union([
      Type.Object(
        {
          code: Type.String({ minLength: 1, maxLength: 256 }),
          message: Type.String({ maxLength: 16_384 }),
          retryable: Type.Boolean(),
        },
        { additionalProperties: false },
      ),
      Type.Null(),
    ]),
    cancellation: Type.Union([
      Type.Object(
        {
          reason: TurnCancellationReasonSchema,
          forced: Type.Boolean(),
        },
        { additionalProperties: false },
      ),
      Type.Null(),
    ]),
  },
  { additionalProperties: false },
);

export const ConversationTurnResourceSchema = Type.Object(
  {
    openingInputId: Type.Optional(UuidSchema),
    openingSource: Type.Optional(Type.Literal("agent")),
    operation: Type.Optional(
      Type.Object(
        {
          kind: Type.Literal("compact"),
          state: CompactStateSchema,
          instructions: Type.Optional(Type.String({ maxLength: MAX_AGENT_INPUT_CHARACTERS })),
        },
        { additionalProperties: false },
      ),
    ),
    continuesBefore: Type.Optional(Type.Literal(true)),
    continuesAfter: Type.Optional(Type.Literal(true)),
    historyCursor: Type.Optional(HistoryCursorSchema),
    runId: Type.Optional(UuidSchema),
    scheduledOrigin: Type.Optional(ScheduledOriginSchema),
    turnId: Type.Optional(UuidSchema),
    mailboxPosition: PositiveSafeIntegerSchema,
    prompt: Type.String({ maxLength: MAX_AGENT_INPUT_CHARACTERS }),
    uploads: Type.Optional(UserUploadsSchema),
    state: ConversationTurnStateSchema,
    transcript: Type.Optional(ConversationTurnTranscriptResourceSchema),
    acceptedAt: UtcTimestampSchema,
    originSessionId: Type.Optional(UuidSchema),
    forkEntryId: Type.Optional(PiEntryIdSchema),
  },
  { additionalProperties: false },
);

// Independent history has one ordered stream of entries. Headers describe visual
// sections on this page; their identities are adopted input IDs.
const SessionTimelineSchema = Type.Object(
  {
    sections: Type.Array(
      Type.Object(
        {
          inputId: UuidSchema,
          ...Type.Omit(ConversationTurnResourceSchema, [
            "turnId",
            "runId",
            "openingInputId",
            "prompt",
            "uploads",
            "scheduledOrigin",
            "transcript",
          ]).properties,
          metadata: Type.Omit(ConversationTurnTranscriptResourceSchema, ["items"]),
        },
        { additionalProperties: false },
      ),
    ),
    records: Type.Array(
      Type.Object(
        {
          section: UuidSchema,
          opening: Type.Optional(Type.Literal(true)),
          item: ConversationTranscriptItemResourceSchema,
        },
        { additionalProperties: false },
      ),
    ),
  },
  { additionalProperties: false },
);
export type SessionTimeline = Static<typeof SessionTimelineSchema>;
const ConversationDetails = Type.Object(
  {
    project: ProjectResourceSchema,
    session: ConversationSessionResourceSchema,
    inheritedMessages: Type.Array(
      Type.Object(
        {
          entryId: Type.String({ minLength: 1, maxLength: 512 }),
          messageIndex: Type.Optional(NonNegativeSafeIntegerSchema),
          role: Type.Union([Type.Literal("user"), Type.Literal("assistant")]),
          text: Type.String({ maxLength: MAX_INHERITED_CONTEXT_TEXT_CHARACTERS }),
          createdAt: UtcTimestampSchema,
        },
        { additionalProperties: false },
      ),
      { maxItems: MAX_INHERITED_CONTEXT_ENTRIES },
    ),
    inheritedContextSummary: Type.Optional(
      Type.Object(
        {
          entryId: PiEntryIdSchema,
          text: Type.String({ maxLength: MAX_INHERITED_CONTEXT_TEXT_CHARACTERS }),
          createdAt: UtcTimestampSchema,
        },
        { additionalProperties: false },
      ),
    ),
    inheritedMessagesTruncated: Type.Optional(Type.Literal(true)),
    timeline: Type.Optional(SessionTimelineSchema),
    turns: Type.Array(ConversationTurnResourceSchema, { maxItems: 200 }),
    history: ConversationHistoryBoundarySchema,
  },
  { additionalProperties: false },
);

export const ConversationDetailResourceSchema = Type.Union([
  Type.Omit(ConversationDetails, ["timeline"]),
  Type.Object(
    {
      ...Type.Omit(ConversationDetails, ["turns", "timeline"]).properties,
      timeline: SessionTimelineSchema,
    },
    { additionalProperties: false },
  ),
]);
export type ConversationDetailWire = Static<typeof ConversationDetailResourceSchema>;
export function conversationOnWire(detail: ConversationDetailResource): ConversationDetailWire {
  if (detail.timeline) {
    const { turns: _displaySections, timeline, ...rest } = detail;
    return { ...rest, timeline };
  }
  const { timeline: _positions, ...family } = detail;
  return family;
}
function decodedConversation(detail: ConversationDetailWire): ConversationDetailResource {
  return "timeline" in detail ? { ...detail, turns: [] } : detail;
}
const SessionManagementRequestSchema = Type.Object(
  {
    operationId: UuidSchema,
    action: Type.Union([Type.Literal("stop"), Type.Literal("resume")]),
    scope: Type.Union([Type.Literal("session"), Type.Literal("subtree")]),
  },
  { additionalProperties: false },
);
export type SessionManagementRequest = Static<typeof SessionManagementRequestSchema>;
export const parseSessionManagementRequest = (value: unknown) => {
  const command = parseSchema(SessionManagementRequestSchema, value, "Session management request");
  if (command.action === "stop" && command.scope === "session")
    throw new ControlPlaneApiValidationError(
      "Use the observed Session position for an individual Stop",
    );
  return command;
};
const SessionManagementReceiptSchema = Type.Object(
  {
    ...SessionManagementRequestSchema.properties,
    sessionId: UuidSchema,
    targets: Type.Array(
      Type.Object(
        {
          sessionId: UuidSchema,
          result: Type.Union([
            Type.Literal("accepted"),
            Type.Literal("resumed"),
            Type.Literal("finished"),
          ]),
          commandId: Type.Optional(UuidSchema),
        },
        { additionalProperties: false },
      ),
    ),
  },
  { additionalProperties: false },
);
export const parseSessionManagementReceipt = (value: unknown) =>
  parseSchema(SessionManagementReceiptSchema, value, "Session management receipt");
export const SessionStopRequestSchema = Type.Object(
  {
    position: SessionPositionSchema,
    scheduleId: Type.Optional(UuidSchema),
  },
  { additionalProperties: false },
);
export const parseSessionStopRequest = (v: unknown) =>
  parseSchema(SessionStopRequestSchema, v, "Session Stop request");
export const SessionStopReceiptSchema = Type.Object(
  {
    controlRequestId: UuidSchema,
    sessionId: UuidSchema,
    acceptedAt: UtcTimestampSchema,
    state: Type.Literal("pending"),
    replayed: Type.Boolean(),
  },
  { additionalProperties: false },
);
export const parseSessionStopReceipt = (v: unknown) =>
  parseSchema(SessionStopReceiptSchema, v, "Session Stop receipt");
const SessionWorkStatusSchema = Type.Object(
  {
    sessionId: UuidSchema,
    historyFlow: UuidSchema,
    revision: Type.String({ pattern: "^(0|[1-9][0-9]{0,18})$" }),
    position: SessionPositionSchema.properties.offset,
    phase: Type.Union([
      Type.Literal("idle"),
      Type.Literal("waiting"),
      Type.Literal("running"),
      Type.Literal("settling"),
      Type.Literal("closed"),
    ]),
  },
  { additionalProperties: false },
);
export type SessionWorkStatus = Static<typeof SessionWorkStatusSchema>;
export const parseSessionWorkStatus = (value: unknown) =>
  parseSchema(SessionWorkStatusSchema, value, "Session work status");
export const SessionViewSnapshotResourceSchema = Type.Object(
  {
    schemaVersion: Type.Literal(3),
    work: Type.Optional(SessionWorkStatusSchema),
    compact: Type.Optional(Type.Union([ConversationCompactResourceSchema, Type.Null()])),
    conversation: ConversationDetailResourceSchema,
  },
  { additionalProperties: false },
);

export const ConversationTreeViewSchema = Type.Union([Type.Literal("focus"), Type.Literal("full")]);

export const NavigationChildrenSchema = Type.Object(
  {
    items: Type.Array(
      Type.Object(
        { sessionId: UuidSchema, name: Type.String({ minLength: 1, maxLength: 256 }) },
        { additionalProperties: false },
      ),
      { maxItems: 32 },
    ),
    next: Type.Optional(
      Type.String({ pattern: "^[1-9][0-9]{0,15}[.][1-9][0-9]{0,15}[.][1-9][0-9]{0,15}$" }),
    ),
  },
  { additionalProperties: false },
);
export type NavigationChildren = Static<typeof NavigationChildrenSchema>;
export function parseNavigationChildren(value: unknown): NavigationChildren {
  return parseSchema(NavigationChildrenSchema, value, "navigation children");
}
export const ConversationTreeEntryResourceSchema = Type.Object(
  {
    entryId: PiEntryIdSchema,
    position: Type.Optional(HistoryCursorSchema),
    openingInputId: Type.Optional(UuidSchema),
    children: Type.Optional(NavigationChildrenSchema),
    parentEntryId: Type.Union([PiEntryIdSchema, Type.Null()]),
    turnId: Type.Optional(UuidSchema),
    role: Type.Union([Type.Literal("user"), Type.Literal("assistant")]),
    source: Type.Optional(
      Type.Union([Type.Literal("user"), Type.Literal("agent"), Type.Literal("schedule")]),
    ),
    text: Type.String({ maxLength: MAX_AGENT_INPUT_CHARACTERS }),
    finalAssistant: Type.Boolean(),
    createdAt: UtcTimestampSchema,
  },
  { additionalProperties: false },
);

export const ConversationTreeBranchResourceSchema = Type.Object(
  {
    kind: Type.Union([Type.Literal("conversation"), Type.Literal("subagent")]),
    sessionId: UuidSchema,
    title: Type.String({ minLength: 1, maxLength: 256 }),
    parentSessionId: Type.Union([UuidSchema, Type.Null()]),
    parentPosition: Type.Optional(HistoryCursorSchema),
    forkedFromTurnId: Type.Union([UuidSchema, Type.Null()]),
    forkedFromEntryId: Type.Union([PiEntryIdSchema, Type.Null()]),
    current: Type.Boolean(),
    contextMode: Type.Optional(DelegatedSessionContextModeSchema),
    sandboxMode: Type.Optional(DelegatedSessionSandboxModeSchema),
    delegatedState: Type.Optional(DelegatedSessionStateSchema),
    earlierEntryId: Type.Optional(PiEntryIdSchema),
    earlierPosition: Type.Optional(HistoryCursorSchema),
    laterPosition: Type.Optional(HistoryCursorSchema),
    laterEntryId: Type.Optional(PiEntryIdSchema),
    flowId: Type.Optional(UuidSchema),
    hasLaterEntries: Type.Optional(Type.Literal(true)),
    entries: Type.Array(ConversationTreeEntryResourceSchema, { maxItems: 10_000 }),
    answerAnchors: Type.Optional(
      Type.Array(
        Type.Object(
          {
            turnId: Type.Optional(UuidSchema),
            openingInputId: Type.Optional(UuidSchema),
            entryId: Type.Optional(PiEntryIdSchema),
            position: Type.Optional(HistoryCursorSchema),
          },
          { additionalProperties: false },
        ),
        { maxItems: 10_000 },
      ),
    ),
  },
  { additionalProperties: false },
);

export const ConversationTreeResourceSchema = Type.Object(
  {
    inputPath: Type.Optional(Type.Literal(true)),
    rootSessionId: UuidSchema,
    currentSessionId: UuidSchema,
    view: ConversationTreeViewSchema,
    branches: Type.Array(ConversationTreeBranchResourceSchema, { maxItems: 100 }),
    delegatedSessions: Type.Array(DelegatedSessionSummaryResourceSchema, { maxItems: 500 }),
  },
  { additionalProperties: false },
);

export const CreateConversationForkRequestSchema = Type.Union([
  Type.Object(
    {
      turnId: UuidSchema,
      entryId: PiEntryIdSchema,
      title: Type.Optional(Type.String({ minLength: 1, maxLength: 256 })),
    },
    { additionalProperties: false },
  ),
  Type.Object(
    {
      position: HistoryCursorSchema,
      title: Type.Optional(Type.String({ minLength: 1, maxLength: 256 })),
    },
    { additionalProperties: false },
  ),
]);

export const ConversationForkResourceSchema = Type.Object(
  {
    session: SessionResourceSchema,
    parentSessionId: UuidSchema,
    forkedFromTurnId: Type.Optional(UuidSchema),
    forkedFromEntryId: Type.Optional(PiEntryIdSchema),
    forkedFromPosition: Type.Optional(HistoryCursorSchema),
    replayed: Type.Boolean(),
  },
  { additionalProperties: false },
);

export const CreateConversationPruneRequestSchema = Type.Union([
  Type.Object(
    {
      turnId: UuidSchema,
      entryId: PiEntryIdSchema,
    },
    { additionalProperties: false },
  ),
  Type.Object({ position: HistoryCursorSchema }, { additionalProperties: false }),
]);

export const ConversationPruneResourceSchema = Type.Object(
  {
    sessionId: UuidSchema,
    anchorTurnId: Type.Optional(UuidSchema),
    anchorEntryId: Type.Optional(PiEntryIdSchema),
    prunedTurnCount: NonNegativeSafeIntegerSchema,
    prunedSessionCount: NonNegativeSafeIntegerSchema,
    anchorPosition: Type.Optional(HistoryCursorSchema),
    replayed: Type.Boolean(),
    createdAt: UtcTimestampSchema,
  },
  { additionalProperties: false },
);

export const AcceptTurnRequestSchema = Type.Object(
  {
    whenBusy: Type.Optional(Type.Union([Type.Literal("follow_up"), Type.Literal("steer")])),
    prompt: Type.String({ maxLength: MAX_AGENT_INPUT_CHARACTERS }),
    uploadIds: Type.Optional(UserUploadIdsSchema),
    thinkingLevel: Type.Optional(TurnThinkingLevelSchema),
  },
  { additionalProperties: false },
);

export const AcceptedTurnResourceSchema = Type.Object(
  {
    kind: Type.Literal("run"),
    runId: UuidSchema,
    turnId: UuidSchema,
    sessionId: UuidSchema,
    mailboxPosition: PositiveSafeIntegerSchema,
    state: Type.Literal("queued"),
    acceptedAt: UtcTimestampSchema,
    replayed: Type.Boolean(),
  },
  { additionalProperties: false },
);

export const AcceptedConversationInputResourceSchema = Type.Union([
  AcceptedTurnResourceSchema,
  NativeInputAcceptedSchema,
  Type.Object(
    {
      ...NativeInputAcceptedSchema.properties,
      inputId: UuidSchema,
      runId: Type.Optional(Type.Never()),
      turnId: Type.Union([UuidSchema, Type.Null()]),
      delivery: Type.Union([
        Type.Literal("input"),
        Type.Literal("steer"),
        Type.Literal("follow_up"),
      ]),
    },
    { additionalProperties: false },
  ),
]);

export const RunStateSchema = Type.Union([
  Type.Literal("queued"),
  Type.Literal("running"),
  Type.Literal("settling"),
  Type.Literal("cancel_requested"),
  Type.Literal("completed"),
  Type.Literal("failed"),
  Type.Literal("cancelled"),
  Type.Literal("timed_out"),
]);

const RunFailureResourceSchema = Type.Object(
  {
    code: Type.String({ minLength: 1, maxLength: 128 }),
    message: Type.Optional(Type.String({ minLength: 1, maxLength: 1_024 })),
    retryable: Type.Boolean(),
  },
  { additionalProperties: false },
);

export const RunTransitionResourceSchema = Type.Object(
  {
    fromState: Type.Union([RunStateSchema, Type.Null()]),
    toState: RunStateSchema,
    reason: Type.String({ minLength: 1, maxLength: 256 }),
    occurredAt: UtcTimestampSchema,
  },
  { additionalProperties: false },
);

export const RunResourceSchema = Type.Object(
  {
    runId: UuidSchema,
    scheduledOrigin: Type.Optional(ScheduledOriginSchema),
    traceId: Type.String({ pattern: "^[0-9a-f]{32}$" }),
    projectId: UuidSchema,
    workspaceId: UuidSchema,
    sessionId: UuidSchema,
    turnId: UuidSchema,
    environment: EnvironmentRuntimeSnapshotSchema,
    state: RunStateSchema,
    workerId: Type.Optional(UuidSchema),
    stopReason: Type.Optional(Type.String({ minLength: 1, maxLength: 256 })),
    failure: Type.Optional(RunFailureResourceSchema),
    queuedAt: UtcTimestampSchema,
    startedAt: Type.Optional(UtcTimestampSchema),
    settledAt: Type.Optional(UtcTimestampSchema),
    updatedAt: UtcTimestampSchema,
    transitions: Type.Array(RunTransitionResourceSchema),
  },
  { additionalProperties: false },
);

export const WorkspaceDirectoryEntryResourceSchema = Type.Object(
  {
    name: Type.String({ minLength: 1, maxLength: 255 }),
    path: Type.String({ minLength: 1, maxLength: 4_096 }),
    kind: Type.Union([Type.Literal("directory"), Type.Literal("file"), Type.Literal("symlink")]),
    sizeBytes: Type.Optional(NonNegativeSafeIntegerSchema),
    executable: Type.Optional(Type.Boolean()),
  },
  { additionalProperties: false },
);

export const WorkspaceDirectoryResourceSchema = Type.Object(
  {
    sessionId: Type.Optional(UuidSchema),
    workspaceId: UuidSchema,
    path: Type.String({ minLength: 0, maxLength: 4_096 }),
    entries: Type.Array(WorkspaceDirectoryEntryResourceSchema, { maxItems: 4_096 }),
    truncated: Type.Boolean(),
  },
  { additionalProperties: false },
);

export const CreateTurnCancellationRequestSchema = Type.Object(
  {
    scheduleId: Type.Optional(UuidSchema),
    gracePeriodMs: Type.Optional(Type.Integer({ minimum: 0, maximum: 30_000 })),
  },
  { additionalProperties: false },
);

export const AcceptedTurnCancellationResourceSchema = Type.Object(
  {
    controlRequestId: UuidSchema,
    targetRunId: Type.Optional(UuidSchema),
    turnId: UuidSchema,
    sessionId: UuidSchema,
    state: Type.Literal("pending"),
    acceptedAt: UtcTimestampSchema,
    replayed: Type.Boolean(),
  },
  { additionalProperties: false },
);

export const ControlPlaneApiErrorSchema = Type.Object(
  {
    error: Type.Object(
      {
        code: Type.String({ minLength: 1, maxLength: 128 }),
        message: Type.String({ minLength: 1, maxLength: 1_024 }),
      },
      { additionalProperties: false },
    ),
  },
  { additionalProperties: false },
);

export type TurnThinkingLevel = Static<typeof TurnThinkingLevelSchema>;
export type TenantApiRole = Static<typeof TenantApiRoleSchema>;
export type TenantIdentityResource = Static<typeof TenantIdentityResourceSchema>;
export type AuthenticationConfigurationResource = Static<
  typeof AuthenticationConfigurationResourceSchema
>;
export type RegisterAccountRequest = Static<typeof RegisterAccountRequestSchema>;
export type LoginAccountRequest = Static<typeof LoginAccountRequestSchema>;
export type AuthSessionResource = Static<typeof AuthSessionResourceSchema>;
export type LogoutResource = Static<typeof LogoutResourceSchema>;
export type DeepSeekModelId = Static<typeof DeepSeekModelIdSchema>;
export type OpenAICodexModelId = Static<typeof OpenAICodexModelIdSchema>;
export type ProviderModelSelection = Static<typeof ProviderModelSelectionSchema>;
export type SessionModelSelection = Static<typeof SessionModelSelectionSchema>;
export type ModelCatalogEntryResource = Static<typeof ModelCatalogEntryResourceSchema>;
export type ModelCatalogResource = Static<typeof ModelCatalogResourceSchema>;
export type UpdateSessionModelRequest = Static<typeof UpdateSessionModelRequestSchema>;
export type SessionModelResource = Static<typeof SessionModelResourceSchema>;
export type ReplaceModelConfigurationRequest = Static<
  typeof ReplaceModelConfigurationRequestSchema
>;
export type ModelConfigurationResource = Static<typeof ModelConfigurationResourceSchema>;
export type ReplaceCubeProxyConfigurationRequest = Static<
  typeof ReplaceCubeProxyConfigurationRequestSchema
>;
export type CubeProxyConfigurationResource = Static<typeof CubeProxyConfigurationResourceSchema>;
export type InternalCubeProxyConfigurationResource = Static<
  typeof InternalCubeProxyConfigurationResourceSchema
>;
export type CreateTenantRegistrationRequest = Static<typeof CreateTenantRegistrationRequestSchema>;
export type TenantRegistrationResource = Static<typeof TenantRegistrationResourceSchema>;
export type WorkspaceSourceRequest = Static<typeof WorkspaceSourceRequestSchema>;
export type WorkspaceSourceResource = Static<typeof WorkspaceSourceResourceSchema>;
export type CreateProjectRequest = Static<typeof CreateProjectRequestSchema>;
export type ProjectResource = Static<typeof ProjectResourceSchema>;
export type { ExecutionMode } from "./protocol-primitives.ts";
export type CreateSessionRequest = Static<typeof CreateSessionRequestSchema>;
export type SessionResource = Static<typeof SessionResourceSchema>;
export type WorkspaceSummaryResource = Static<typeof WorkspaceSummaryResourceSchema>;
export type WorkspaceListResource = Static<typeof WorkspaceListResourceSchema>;
export type WorkspaceDeletionResource = Static<typeof WorkspaceDeletionResourceSchema>;
export type ConversationWorkspaceState = Static<typeof ConversationWorkspaceStateSchema>;
export type RebindConversationWorkspaceRequest = Static<
  typeof RebindConversationWorkspaceRequestSchema
>;
export type ConversationWorkspaceBindingResource = Static<
  typeof ConversationWorkspaceBindingResourceSchema
>;
export type DevelopmentEnvironmentState = Static<typeof DevelopmentEnvironmentStateSchema>;
export type DevelopmentEnvironmentProfileKey = Static<
  typeof DevelopmentEnvironmentProfileKeySchema
>;
export type DevelopmentEnvironmentAction = Static<typeof DevelopmentEnvironmentActionSchema>;
export type CreateDevelopmentEnvironmentRequest = Static<
  typeof CreateDevelopmentEnvironmentRequestSchema
>;
export type DevelopmentEnvironmentActionRequest = Static<
  typeof DevelopmentEnvironmentActionRequestSchema
>;
export type DevelopmentEnvironmentResource = Static<typeof DevelopmentEnvironmentResourceSchema>;
export type DevelopmentEnvironmentListResource = Static<
  typeof DevelopmentEnvironmentListResourceSchema
>;
export type ConversationTurnState = Static<typeof ConversationTurnStateSchema>;
export type ConversationSummaryResource = Static<typeof ConversationSummaryResourceSchema>;
export type DelegatedSessionContextMode = Static<typeof DelegatedSessionContextModeSchema>;
export type DelegatedSessionSandboxMode = Static<typeof DelegatedSessionSandboxModeSchema>;
export type DelegatedSessionState = Static<typeof DelegatedSessionStateSchema>;
export type DelegatedSessionSummaryResource = Static<typeof DelegatedSessionSummaryResourceSchema>;
export type ConversationListResource = Static<typeof ConversationListResourceSchema>;
export type ConversationSessionResource = Static<typeof ConversationSessionResourceSchema>;
export type ConversationTranscriptItemResource = Static<
  typeof ConversationTranscriptItemResourceSchema
>;
export type ConversationTurnTranscriptResource = Static<
  typeof ConversationTurnTranscriptResourceSchema
>;
export type ConversationTurnResource = Static<typeof ConversationTurnResourceSchema>;
export type ConversationDetailResource = Static<typeof ConversationDetails>;
export type SessionViewSnapshotResource = Omit<
  Static<typeof SessionViewSnapshotResourceSchema>,
  "conversation"
> & { conversation: ConversationDetailResource };
export type ConversationTreeView = Static<typeof ConversationTreeViewSchema>;
export type ConversationTreeEntryResource = Static<typeof ConversationTreeEntryResourceSchema>;
export type ConversationTreeBranchResource = Static<typeof ConversationTreeBranchResourceSchema>;
export type ConversationTreeResource = Static<typeof ConversationTreeResourceSchema>;
export type CreateConversationForkRequest = Static<typeof CreateConversationForkRequestSchema>;
export type ConversationForkResource = Static<typeof ConversationForkResourceSchema>;
export type CreateConversationPruneRequest = Static<typeof CreateConversationPruneRequestSchema>;
export type ConversationPruneResource = Static<typeof ConversationPruneResourceSchema>;
export type AcceptTurnRequest = Static<typeof AcceptTurnRequestSchema>;
export type AcceptedTurnResource = Static<typeof AcceptedTurnResourceSchema>;
export type AcceptedConversationInputResource = Static<
  typeof AcceptedConversationInputResourceSchema
>;
export type RunState = Static<typeof RunStateSchema>;
export type RunTransitionResource = Static<typeof RunTransitionResourceSchema>;
export type RunResource = Static<typeof RunResourceSchema>;
export type WorkspaceDirectoryEntryResource = Static<typeof WorkspaceDirectoryEntryResourceSchema>;
export type WorkspaceDirectoryResource = Static<typeof WorkspaceDirectoryResourceSchema>;
export type CreateTurnCancellationRequest = Static<typeof CreateTurnCancellationRequestSchema>;
export type AcceptedTurnCancellationResource = Static<
  typeof AcceptedTurnCancellationResourceSchema
>;
export type ControlPlaneApiError = Static<typeof ControlPlaneApiErrorSchema>;

export class ControlPlaneApiValidationError extends Error {
  constructor(message: string) {
    super(message);
    this.name = "ControlPlaneApiValidationError";
  }
}

function parseSchema<Schema extends TSchema>(
  schema: Schema,
  value: unknown,
  description: string,
): Static<Schema> {
  if (!Value.Check(schema, value)) {
    const issue = [...Value.Errors(schema, value)][0];
    const location = issue?.instancePath.length ? issue.instancePath : "/";
    throw new ControlPlaneApiValidationError(
      `Invalid ${description} at ${location}: ${issue?.message ?? "schema validation failed"}`,
    );
  }
  return value as Static<Schema>;
}

export function parseCreateProjectRequest(value: unknown): CreateProjectRequest {
  const request = parseSchema(CreateProjectRequestSchema, value, "create-project request");
  const name = request.name.trim();
  if (name.length === 0) {
    throw new ControlPlaneApiValidationError(
      "Project name must contain a non-whitespace character",
    );
  }
  return {
    name,
    source: request.source ?? { kind: "empty" },
    ...(request.backend ? { backend: request.backend } : {}),
  };
}

export function parseTenantIdentityResource(value: unknown): TenantIdentityResource {
  return parseSchema(TenantIdentityResourceSchema, value, "tenant identity resource");
}

export function parseAuthenticationConfigurationResource(
  value: unknown,
): AuthenticationConfigurationResource {
  return parseSchema(
    AuthenticationConfigurationResourceSchema,
    value,
    "authentication configuration resource",
  );
}

function normalizedAccountPassword(value: string): string {
  const byteLength = new TextEncoder().encode(value).length;
  if (byteLength < 10 || byteLength > 256 || /[\u0000-\u001f\u007f]/.test(value)) {
    throw new ControlPlaneApiValidationError(
      "Password must contain 10-128 characters and at most 256 safe UTF-8 bytes",
    );
  }
  return value;
}

export function parseRegisterAccountRequest(value: unknown): RegisterAccountRequest {
  const request = parseSchema(RegisterAccountRequestSchema, value, "account registration request");
  const username = request.username.trim().toLowerCase();
  const displayName = request.displayName.trim();
  if (!/^[a-z0-9][a-z0-9._-]{2,47}$/.test(username)) {
    throw new ControlPlaneApiValidationError(
      "Username must contain 3-48 lowercase letters, digits, dots, underscores, or hyphens",
    );
  }
  if (
    displayName.length === 0 ||
    new TextEncoder().encode(displayName).length > 256 ||
    /[\u0000-\u001f\u007f]/.test(displayName)
  ) {
    throw new ControlPlaneApiValidationError("Display name must contain 1-256 safe UTF-8 bytes");
  }
  return { username, displayName, password: normalizedAccountPassword(request.password) };
}

export function parseLoginAccountRequest(value: unknown): LoginAccountRequest {
  const request = parseSchema(LoginAccountRequestSchema, value, "account login request");
  return {
    username: request.username.trim().toLowerCase(),
    password: normalizedAccountPassword(request.password),
  };
}

export function parseAuthSessionResource(value: unknown): AuthSessionResource {
  return parseSchema(AuthSessionResourceSchema, value, "authenticated web session resource");
}

export function parseLogoutResource(value: unknown): LogoutResource {
  return parseSchema(LogoutResourceSchema, value, "logout resource");
}

export function parseReplaceModelConfigurationRequest(
  value: unknown,
): ReplaceModelConfigurationRequest {
  return parseSchema(
    ReplaceModelConfigurationRequestSchema,
    value,
    "replace-model-configuration request",
  );
}

export function parseModelConfigurationResource(value: unknown): ModelConfigurationResource {
  return parseSchema(ModelConfigurationResourceSchema, value, "model configuration resource");
}

export function parseModelCatalogResource(value: unknown): ModelCatalogResource {
  return parseSchema(ModelCatalogResourceSchema, value, "model catalog resource");
}

export function parseUpdateSessionModelRequest(value: unknown): UpdateSessionModelRequest {
  return parseSchema(UpdateSessionModelRequestSchema, value, "update-session-model request");
}

export function parseSessionModelResource(value: unknown): SessionModelResource {
  return parseSchema(SessionModelResourceSchema, value, "session model resource");
}

export function parseReplaceCubeProxyConfigurationRequest(
  value: unknown,
): ReplaceCubeProxyConfigurationRequest {
  return parseSchema(
    ReplaceCubeProxyConfigurationRequestSchema,
    value,
    "replace Cube proxy configuration request",
  );
}

export function parseCubeProxyConfigurationResource(
  value: unknown,
): CubeProxyConfigurationResource {
  return parseSchema(
    CubeProxyConfigurationResourceSchema,
    value,
    "Cube proxy configuration resource",
  );
}

export function parseCreateTenantRegistrationRequest(
  value: unknown,
): CreateTenantRegistrationRequest {
  const request = parseSchema(
    CreateTenantRegistrationRequestSchema,
    value,
    "tenant registration request",
  );
  const tenantSlug = request.tenantSlug.trim().toLowerCase();
  const displayName = request.displayName.trim();
  if (!/^[a-z0-9](?:[a-z0-9-]{0,62}[a-z0-9])?$/.test(tenantSlug)) {
    throw new ControlPlaneApiValidationError(
      "Tenant slug must contain 1-64 lowercase letters, digits, or hyphens",
    );
  }
  if (
    displayName.length === 0 ||
    new TextEncoder().encode(displayName).length > 256 ||
    /[\u0000-\u001f\u007f]/.test(displayName)
  ) {
    throw new ControlPlaneApiValidationError("Display name must contain 1-256 safe UTF-8 bytes");
  }
  return { tenantSlug, displayName };
}

export function parseTenantRegistrationResource(value: unknown): TenantRegistrationResource {
  return parseSchema(TenantRegistrationResourceSchema, value, "tenant registration resource");
}

export function parseCreateSessionRequest(
  value: unknown,
): CreateSessionRequest & { executionMode: Static<typeof ExecutionModeSchema> } {
  const request = parseSchema(CreateSessionRequestSchema, value, "create-session request");
  const title = request.title.trim();
  if (
    title.length === 0 ||
    new TextEncoder().encode(title).length > 256 ||
    /[\u0000-\u001f\u007f]/.test(title)
  ) {
    throw new ControlPlaneApiValidationError(
      "Conversation title must contain 1-256 safe UTF-8 bytes",
    );
  }
  return { ...request, title, executionMode: request.executionMode ?? "elastic" };
}

export function parseAcceptTurnRequest(value: unknown): AcceptTurnRequest {
  const request = parseSchema(AcceptTurnRequestSchema, value, "accept-turn request");
  if (request.prompt.trim().length === 0 && !request.uploadIds?.length) {
    throw new ControlPlaneApiValidationError("Turn prompt must contain a non-whitespace character");
  }
  try {
    assertUserInputBudget(request.prompt);
  } catch (error) {
    throw new ControlPlaneApiValidationError((error as Error).message);
  }
  return request;
}

export function parseCreateTurnCancellationRequest(value: unknown): CreateTurnCancellationRequest {
  return parseSchema(
    CreateTurnCancellationRequestSchema,
    value,
    "create-turn-cancellation request",
  );
}

export function parseProjectResource(value: unknown): ProjectResource {
  return parseSchema(ProjectResourceSchema, value, "project resource");
}

export function parseSessionResource(value: unknown): SessionResource {
  return parseSchema(SessionResourceSchema, value, "session resource");
}

export function parseWorkspaceListResource(value: unknown): WorkspaceListResource {
  return parseSchema(WorkspaceListResourceSchema, value, "workspace list resource");
}

export function parseWorkspaceDeletionResource(value: unknown): WorkspaceDeletionResource {
  return parseSchema(WorkspaceDeletionResourceSchema, value, "workspace deletion resource");
}

export function parseRebindConversationWorkspaceRequest(
  value: unknown,
): RebindConversationWorkspaceRequest {
  return parseSchema(
    RebindConversationWorkspaceRequestSchema,
    value,
    "conversation Workspace rebind request",
  );
}

export function parseConversationWorkspaceBindingResource(
  value: unknown,
): ConversationWorkspaceBindingResource {
  return parseSchema(
    ConversationWorkspaceBindingResourceSchema,
    value,
    "conversation Workspace binding resource",
  );
}

export function parseCreateDevelopmentEnvironmentRequest(
  value: unknown,
): CreateDevelopmentEnvironmentRequest {
  return parseSchema(
    CreateDevelopmentEnvironmentRequestSchema,
    value,
    "create development environment request",
  );
}

export function parseDevelopmentEnvironmentActionRequest(
  value: unknown,
): DevelopmentEnvironmentActionRequest {
  return parseSchema(
    DevelopmentEnvironmentActionRequestSchema,
    value,
    "development environment action request",
  );
}

export function parseDevelopmentEnvironmentResource(
  value: unknown,
): DevelopmentEnvironmentResource {
  return parseSchema(
    DevelopmentEnvironmentResourceSchema,
    value,
    "development environment resource",
  );
}

export function parseDevelopmentEnvironmentListResource(
  value: unknown,
): DevelopmentEnvironmentListResource {
  return parseSchema(
    DevelopmentEnvironmentListResourceSchema,
    value,
    "development environment list resource",
  );
}

export function parseConversationListResource(value: unknown): ConversationListResource {
  return parseSchema(ConversationListResourceSchema, value, "conversation list resource");
}

export function parseConversationDetailResource(value: unknown): ConversationDetailResource {
  return decodedConversation(
    parseSchema(ConversationDetailResourceSchema, value, "conversation detail resource"),
  );
}

export function parseConversationTreeView(value: unknown): ConversationTreeView {
  return value === undefined
    ? "focus"
    : parseSchema(ConversationTreeViewSchema, value, "conversation tree view");
}

export function parseConversationTreeResource(value: unknown): ConversationTreeResource {
  return parseSchema(ConversationTreeResourceSchema, value, "conversation tree resource");
}

export function parseCreateConversationForkRequest(value: unknown): CreateConversationForkRequest {
  const request = parseSchema(
    CreateConversationForkRequestSchema,
    value,
    "create-conversation-fork request",
  );
  if (request.title === undefined) return request;
  const title = request.title.trim();
  if (
    title.length === 0 ||
    new TextEncoder().encode(title).length > 256 ||
    /[\u0000-\u001f\u007f]/.test(title)
  ) {
    throw new ControlPlaneApiValidationError("Fork title must contain 1-256 safe UTF-8 bytes");
  }
  return { ...request, title };
}

export function parseConversationForkResource(value: unknown): ConversationForkResource {
  return parseSchema(ConversationForkResourceSchema, value, "conversation fork resource");
}

export function parseCreateConversationPruneRequest(
  value: unknown,
): CreateConversationPruneRequest {
  return parseSchema(CreateConversationPruneRequestSchema, value, "conversation prune request");
}

export function parseConversationPruneResource(value: unknown): ConversationPruneResource {
  return parseSchema(ConversationPruneResourceSchema, value, "conversation prune resource");
}

export function parseSessionViewSnapshotResource(value: unknown): SessionViewSnapshotResource {
  const s = parseSchema(SessionViewSnapshotResourceSchema, value, "Session view snapshot resource");
  return { ...s, conversation: decodedConversation(s.conversation) };
}

export function parseConversationTurnTranscriptResource(
  value: unknown,
): ConversationTurnTranscriptResource {
  return parseSchema(
    ConversationTurnTranscriptResourceSchema,
    value,
    "conversation turn transcript resource",
  );
}

export function parseAcceptedTurnResource(value: unknown): AcceptedTurnResource {
  return parseSchema(AcceptedTurnResourceSchema, value, "accepted-turn resource");
}
export function parseAcceptedConversationInputResource(
  value: unknown,
): AcceptedConversationInputResource {
  return parseSchema(
    AcceptedConversationInputResourceSchema,
    value,
    "accepted-conversation-input resource",
  );
}

export function parseRunResource(value: unknown): RunResource {
  return parseSchema(RunResourceSchema, value, "run resource");
}

export function parseWorkspaceDirectoryResource(value: unknown): WorkspaceDirectoryResource {
  return parseSchema(WorkspaceDirectoryResourceSchema, value, "Workspace directory resource");
}

export function parseAcceptedTurnCancellationResource(
  value: unknown,
): AcceptedTurnCancellationResource {
  return parseSchema(
    AcceptedTurnCancellationResourceSchema,
    value,
    "accepted-turn-cancellation resource",
  );
}

export function parseControlPlaneApiError(value: unknown): ControlPlaneApiError {
  return parseSchema(ControlPlaneApiErrorSchema, value, "control-plane API error");
}

export function parseIdempotencyKey(value: unknown): string {
  return parseSchema(IdempotencyKeySchema, value, "Idempotency-Key header");
}

export function parseUuidPathParameter(value: unknown, name: string): string {
  return parseSchema(UuidSchema, value, `${name} path parameter`);
}
import { ConversationHistoryBoundarySchema, HistoryCursorSchema } from "./conversation-history.ts";
