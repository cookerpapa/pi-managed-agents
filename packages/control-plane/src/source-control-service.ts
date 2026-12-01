import type {
  Database,
  SourceControlInstallationTable,
  SourceControlIssueJobState,
  SourceControlProvider,
  SourceControlRepositoryTable,
} from "@pi-cloud/database";
import type {
  CodeHostConnectionListResource,
  ConnectCodeHostRequest,
  SourceControlConfigurationResource,
  SourceControlIssueJobListResource,
  SourceControlIssueJobResource,
  StartSourceControlIssueJobRequest,
} from "@pi-cloud/protocol";
import { SandboxControlClient } from "@pi-cloud/sandbox-control/client";
import { validMachineDirectory } from "@pi-cloud/protocol";
import { createHash, randomUUID } from "node:crypto";
import { setTimeout as delay } from "node:timers/promises";
import { sql, type Kysely, type Selectable, type Transaction } from "kysely";
import { GitHubAppClient, GitHubAppClientError } from "./github-app-client.ts";
import type { TenantRequestIdentity } from "./tenant-identity.ts";

const TRUSTED_ISSUE_ASSOCIATIONS = new Set(["OWNER", "MEMBER", "COLLABORATOR"]);

export class SourceControlServiceError extends Error {
  readonly code:
    | "source_control_unavailable"
    | "source_control_not_found"
    | "source_control_conflict"
    | "source_control_authorization_denied"
    | "source_control_webhook_invalid"
    | "source_control_operation_failed";
  readonly retryable: boolean;

  constructor(code: SourceControlServiceError["code"], message: string, retryable = false) {
    super(message);
    this.name = "SourceControlServiceError";
    this.code = code;
    this.retryable = retryable;
  }
}

export type GitHubAppRuntime = Readonly<{
  client: GitHubAppClient;
  issueLabel: string;
}>;

function cloneUrlAtOrigin(cloneUrl: string, origin: string): string {
  const source = new URL(cloneUrl);
  const target = new URL(origin);
  target.pathname = source.pathname;
  target.search = source.search;
  return target.toString();
}

type GitHubWebhookInput = Readonly<{
  deliveryId: string | undefined;
  eventName: string | undefined;
  signature: string | undefined;
  rawBody: Uint8Array;
}>;

type IssueTrigger = Readonly<{
  kind: "label" | "comment";
  issueNumber: number;
  title: string;
  body: string;
  url: string;
  actor: string;
}>;

function iso(value: Date | string): string {
  const date = value instanceof Date ? value : new Date(value);
  if (Number.isNaN(date.valueOf())) {
    throw new SourceControlServiceError(
      "source_control_operation_failed",
      "Source-control timestamp was invalid",
    );
  }
  return date.toISOString();
}

function record(value: unknown): Record<string, unknown> | undefined {
  return typeof value === "object" && value !== null && !Array.isArray(value)
    ? (value as Record<string, unknown>)
    : undefined;
}

function decimalId(value: unknown): string | undefined {
  const text = typeof value === "number" ? String(value) : value;
  return typeof text === "string" && /^[1-9][0-9]{0,30}$/.test(text) ? text : undefined;
}

function boundedText(value: unknown, maximum: number): string | undefined {
  if (typeof value !== "string" || value.length < 1) return undefined;
  const bytes = Buffer.from(value, "utf8");
  if (bytes.byteLength <= maximum) return value;
  return bytes
    .subarray(0, maximum)
    .toString("utf8")
    .replace(/\uFFFD$/u, "");
}

function issueJobResource(
  row: {
    id: string;
    repository_id: string;
    repository_provider: SourceControlProvider;
    repository_provider_base_url: string;
    repository_full_name: string;
    issue_number: number;
    issue_title: string;
    issue_url: string;
    state: SourceControlIssueJobState;
    session_id: string | null;
    run_id: string | null;
    failure_message: string | null;
    created_at: Date | string;
    updated_at: Date | string;
  },
  claims: readonly {
    userId: string;
    username: string;
    displayName: string;
    claimedAt: Date | string;
  }[],
  identity: TenantRequestIdentity,
  claimEligible: boolean,
  codeHostOrigin: string,
) {
  return {
    jobId: row.id,
    repositoryId: row.repository_id,
    repositoryProvider: "github",
    providerBaseUrl: row.repository_provider_base_url,
    codeHostOrigin,
    repositoryFullName: row.repository_full_name,
    issueNumber: row.issue_number,
    issueTitle: row.issue_title,
    issueUrl: row.issue_url,
    state: row.state,
    claimEligible,
    claimedByCurrentUser: claims.some((claim) => claim.userId === identity.userId),
    claims: claims.map((claim) => ({
      userId: claim.userId,
      username: claim.username,
      displayName: claim.displayName,
      claimedAt: iso(claim.claimedAt),
    })),
    ...(row.session_id === null ? {} : { sessionId: row.session_id }),
    ...(row.run_id === null ? {} : { runId: row.run_id }),
    ...(row.failure_message === null ? {} : { failure: row.failure_message }),
    createdAt: iso(row.created_at),
    updatedAt: iso(row.updated_at),
  } as const;
}

export class SourceControlService {
  readonly #database: Kysely<Database>;
  readonly #github: GitHubAppRuntime | undefined;
  readonly #workspaceServiceToken: string | undefined;
  readonly #allowInsecureInternalHttp: boolean;
  readonly #clock: () => Date;
  readonly #idGenerator: () => string;

  constructor(options: {
    database: Kysely<Database>;
    github?: GitHubAppRuntime;
    workspaceServiceToken?: string;
    allowInsecureInternalHttp?: boolean;
    clock?: () => Date;
    idGenerator?: () => string;
  }) {
    this.#database = options.database;
    this.#github = options.github;
    this.#workspaceServiceToken = options.workspaceServiceToken;
    this.#allowInsecureInternalHttp = options.allowInsecureInternalHttp ?? false;
    this.#clock = options.clock ?? (() => new Date());
    this.#idGenerator = options.idGenerator ?? randomUUID;
  }

  get configured(): boolean {
    return this.#github !== undefined;
  }

  async configuration(
    identity: TenantRequestIdentity,
  ): Promise<SourceControlConfigurationResource> {
    const installations = await this.#database
      .selectFrom("source_control_installations")
      .selectAll()
      .where("tenant_id", "=", identity.tenantId)
      .where("provider", "=", "github")
      .where("state", "!=", "deleted")
      .orderBy("account_login", "asc")
      .execute();
    const repositories = await this.#database
      .selectFrom("source_control_repositories")
      .selectAll()
      .where("tenant_id", "=", identity.tenantId)
      .where("provider", "=", "github")
      .orderBy("full_name", "asc")
      .execute();
    return {
      githubConfigured: this.#github !== undefined,
      installations: installations.map((installation) => ({
        installationId: installation.id,
        provider: "github" as const,
        providerBaseUrl: installation.provider_base_url,
        accountLogin: installation.account_login,
        accountType: installation.account_type,
        repositorySelection: installation.repository_selection,
        state: installation.state,
        installedAt: iso(installation.installed_at),
        updatedAt: iso(installation.updated_at),
        repositories: repositories
          .filter((repository) => repository.installation_id === installation.id)
          .map((repository) => ({
            repositoryId: repository.id,
            installationId: installation.id,
            provider: "github" as const,
            providerBaseUrl: repository.provider_base_url,
            fullName: repository.full_name,
            private: repository.private,
            defaultBranch: repository.default_branch,
            state: repository.state,
          })),
      })),
    };
  }

  async refreshInstallation(
    identity: TenantRequestIdentity,
    installationId: string,
  ): Promise<void> {
    const row = await this.#database
      .selectFrom("source_control_installations")
      .selectAll()
      .where("tenant_id", "=", identity.tenantId)
      .where("id", "=", installationId)
      .where("provider", "=", "github")
      .where("state", "!=", "deleted")
      .executeTakeFirst();
    if (row === undefined) {
      throw new SourceControlServiceError(
        "source_control_not_found",
        "Source-control connection was not found",
      );
    }
    const github = this.#requireGitHub();
    try {
      const [installation, repositories] = await Promise.all([
        github.client.installation(row.provider_installation_id),
        github.client.repositories(row.provider_installation_id),
      ]);
      await this.#database
        .transaction()
        .execute((transaction) =>
          this.#upsertInstallation(
            transaction,
            identity,
            installation,
            repositories,
            this.#clock(),
          ),
        );
    } catch (error: unknown) {
      throw this.#githubFailure(error);
    }
  }

  async listIssueJobs(
    identity: TenantRequestIdentity,
    jobId?: string,
  ): Promise<SourceControlIssueJobListResource> {
    const rows = await this.#database
      .selectFrom("source_control_issue_jobs as job")
      .innerJoin("source_control_repositories as repository", (join) =>
        join
          .onRef("repository.tenant_id", "=", "job.tenant_id")
          .onRef("repository.id", "=", "job.repository_id"),
      )
      .select([
        "job.id",
        "job.repository_id",
        "job.issue_number",
        "job.issue_title",
        "job.issue_url",
        "job.state",
        "job.session_id",
        "job.run_id",
        "job.failure_message",
        "job.created_at",
        "job.updated_at",
        "repository.full_name as repository_full_name",
        "repository.provider as repository_provider",
        "repository.provider_base_url as repository_provider_base_url",
      ])
      .where("job.provider", "=", "github")
      .where("job.tenant_id", "=", identity.tenantId)
      .$if(jobId !== undefined, (query) => query.where("job.id", "=", jobId!))
      .orderBy("job.created_at", "desc")
      .orderBy("job.id", "desc")
      .limit(100)
      .execute();
    const claims =
      rows.length === 0
        ? []
        : await this.#database
            .selectFrom("source_control_issue_claims as claim")
            .select([
              "claim.issue_job_id as issueJobId",
              "claim.user_id as userId",
              "claim.claimed_at as claimedAt",
              "claim.username",
              "claim.display_name as displayName",
            ])
            .where(
              "claim.issue_job_id",
              "in",
              rows.map((row) => row.id),
            )
            .orderBy("claim.claimed_at", "asc")
            .execute();
    return {
      jobs: rows.map((row) =>
        issueJobResource(
          row,
          claims.filter((claim) => claim.issueJobId === row.id),
          identity,
          row.repository_provider === "github",
          row.repository_provider_base_url,
        ),
      ),
    };
  }

  async claimIssueJob(
    identity: TenantRequestIdentity,
    jobId: string,
  ): Promise<SourceControlIssueJobResource> {
    await this.#assertIssueClaimable(identity, jobId);
    const now = this.#clock();
    await this.#database.transaction().execute(async (transaction) => {
      const job = await transaction
        .selectFrom("source_control_issue_jobs")
        .select("state")
        .where("tenant_id", "=", identity.tenantId)
        .where("id", "=", jobId)
        .forUpdate()
        .executeTakeFirst();
      if (job?.state !== "awaiting_claim") {
        throw new SourceControlServiceError(
          "source_control_conflict",
          "Issue request is no longer awaiting claims",
        );
      }
      await transaction
        .insertInto("source_control_issue_claims")
        .values({
          tenant_id: identity.tenantId,
          issue_job_id: jobId,
          user_id: identity.userId,
          username: identity.username ?? identity.displayName.slice(0, 255),
          display_name: identity.displayName,
          claimed_at: now,
        })
        .onConflict((conflict) => conflict.columns(["issue_job_id", "user_id"]).doNothing())
        .execute();
      await transaction
        .updateTable("source_control_issue_jobs")
        .set({ updated_at: now })
        .where("id", "=", jobId)
        .executeTakeFirstOrThrow();
    });
    return this.#issueJob(identity, jobId);
  }

  async unclaimIssueJob(
    identity: TenantRequestIdentity,
    jobId: string,
  ): Promise<SourceControlIssueJobResource> {
    const now = this.#clock();
    await this.#database.transaction().execute(async (transaction) => {
      const job = await transaction
        .selectFrom("source_control_issue_jobs")
        .select("state")
        .where("tenant_id", "=", identity.tenantId)
        .where("id", "=", jobId)
        .forUpdate()
        .executeTakeFirst();
      if (job === undefined) {
        throw new SourceControlServiceError(
          "source_control_not_found",
          "Issue request was not found",
        );
      }
      if (job.state !== "awaiting_claim") {
        throw new SourceControlServiceError(
          "source_control_conflict",
          "Issue request is no longer awaiting claims",
        );
      }
      await transaction
        .deleteFrom("source_control_issue_claims")
        .where("tenant_id", "=", identity.tenantId)
        .where("issue_job_id", "=", jobId)
        .where("user_id", "=", identity.userId)
        .execute();
      await transaction
        .updateTable("source_control_issue_jobs")
        .set({ updated_at: now })
        .where("id", "=", jobId)
        .executeTakeFirstOrThrow();
    });
    return this.#issueJob(identity, jobId);
  }

  async startIssueJob(
    identity: TenantRequestIdentity,
    jobId: string,
    request: StartSourceControlIssueJobRequest,
  ): Promise<SourceControlIssueJobResource> {
    await this.#assertIssueClaimed(identity, jobId);
    const credentialWorkspaceId =
      request.executionMode === "elastic"
        ? request.workspaceId
        : (
            await this.#database
              .selectFrom("development_environments")
              .select("workspace_id")
              .where("tenant_id", "=", identity.tenantId)
              .where("id", "=", request.developmentEnvironmentId)
              .where("owner_user_id", "=", identity.userId)
              .where("state", "=", "ready")
              .where("desired_state", "=", "running")
              .executeTakeFirst()
          )?.workspace_id;
    if (credentialWorkspaceId === undefined) {
      throw new SourceControlServiceError(
        "source_control_conflict",
        "Selected Issue execution environment is unavailable",
      );
    }
    const credential = await this.preflightIssueGitCredential(
      identity,
      jobId,
      credentialWorkspaceId,
    );
    if (!credential.authorized) {
      throw new SourceControlServiceError(
        "source_control_authorization_denied",
        "Selected environment is not authorized to clone the Issue repository",
      );
    }
    const now = this.#clock();
    await this.#database.transaction().execute(async (transaction) => {
      const job = await transaction
        .selectFrom("source_control_issue_jobs")
        .select(["state", "repository_id"])
        .where("tenant_id", "=", identity.tenantId)
        .where("id", "=", jobId)
        .forUpdate()
        .executeTakeFirst();
      if (job?.state !== "awaiting_claim") {
        throw new SourceControlServiceError(
          "source_control_conflict",
          "Issue request has already started or settled",
        );
      }
      const claim = await transaction
        .selectFrom("source_control_issue_claims")
        .select("user_id")
        .where("issue_job_id", "=", jobId)
        .where("tenant_id", "=", identity.tenantId)
        .where("user_id", "=", identity.userId)
        .executeTakeFirst();
      if (claim === undefined) {
        throw new SourceControlServiceError(
          "source_control_authorization_denied",
          "Claim the Issue before starting its Agent",
        );
      }
      let projectId: string | null = null;
      let workspaceId: string | null = null;
      let profileKey: "starter" | "standard" | "performance" | null = null;
      let developmentEnvironmentId: string | null = null;
      let workingDirectory = "/workspace";
      if (request.executionMode === "elastic") {
        profileKey = request.sandboxProfileKey;
        const workspace = await transaction
          .selectFrom("workspaces")
          .select(["project_id as projectId", "workspace_kind as workspaceKind"])
          .where("tenant_id", "=", identity.tenantId)
          .where("id", "=", request.workspaceId)
          .where("deleted_at", "is", null)
          .forUpdate()
          .executeTakeFirst();
        if (workspace === undefined || workspace.workspaceKind !== "user") {
          throw new SourceControlServiceError(
            "source_control_conflict",
            "Selected elastic Workspace is unavailable",
          );
        }
        projectId = workspace.projectId;
        workspaceId = request.workspaceId;
      } else {
        if (!validMachineDirectory(request.workingDirectory)) {
          throw new SourceControlServiceError(
            "source_control_conflict",
            "Choose an absolute directory in the cloud development machine",
          );
        }
        const environment = await transaction
          .selectFrom("development_environments")
          .select(["id", "project_id", "workspace_id", "profile_key", "state", "desired_state"])
          .where("tenant_id", "=", identity.tenantId)
          .where("id", "=", request.developmentEnvironmentId)
          .where("owner_user_id", "=", identity.userId)
          .forUpdate()
          .executeTakeFirst();
        if (
          environment === undefined ||
          environment.state !== "ready" ||
          environment.desired_state !== "running"
        ) {
          throw new SourceControlServiceError(
            "source_control_conflict",
            "Selected cloud development machine is not running or is not owned by this user",
          );
        }
        projectId = environment.project_id;
        workspaceId = environment.workspace_id;
        developmentEnvironmentId = environment.id;
        workingDirectory = request.workingDirectory;
        if (
          environment.profile_key !== "starter" &&
          environment.profile_key !== "standard" &&
          environment.profile_key !== "performance"
        ) {
          throw new SourceControlServiceError(
            "source_control_operation_failed",
            "Cloud development machine profile is invalid",
          );
        }
        profileKey = environment.profile_key;
      }
      await transaction
        .updateTable("source_control_issue_jobs")
        .set({
          state: "received",
          session_title: request.sessionTitle,
          started_by_user_id: identity.userId,
          execution_mode: request.executionMode,
          sandbox_profile_key: profileKey,
          development_environment_id: developmentEnvironmentId,
          working_directory: workingDirectory,
          project_id: projectId,
          workspace_id: workspaceId,
          available_at: now,
          settled_at: null,
          failure_code: null,
          failure_message: null,
          updated_at: now,
        })
        .where("id", "=", jobId)
        .executeTakeFirstOrThrow();
    });
    return this.#issueJob(identity, jobId);
  }

  async acceptGitHubWebhook(
    input: GitHubWebhookInput,
  ): Promise<{ accepted: boolean; replayed: boolean }> {
    try {
      return await this.#acceptGitHubWebhook(input);
    } catch (error: unknown) {
      if (
        input.deliveryId === undefined ||
        typeof error !== "object" ||
        error === null ||
        !("code" in error) ||
        error.code !== "23505"
      ) {
        throw error;
      }
      const payloadSha256 = createHash("sha256").update(input.rawBody).digest("hex");
      for (let attempt = 0; attempt < 8; attempt += 1) {
        const existing = await this.#database
          .selectFrom("source_control_webhook_deliveries")
          .select(["payload_sha256", "state"])
          .where("provider", "=", "github")
          .where("delivery_id", "=", input.deliveryId)
          .executeTakeFirst();
        if (existing !== undefined) {
          if (existing.payload_sha256 !== payloadSha256) {
            throw new SourceControlServiceError(
              "source_control_webhook_invalid",
              "GitHub delivery identity was reused for another payload",
            );
          }
          return { accepted: existing.state === "accepted", replayed: true };
        }
        await delay(10 * (attempt + 1));
      }
      throw error;
    }
  }

  async #acceptGitHubWebhook(
    input: GitHubWebhookInput,
  ): Promise<{ accepted: boolean; replayed: boolean }> {
    const github = this.#requireGitHub();
    if (
      input.deliveryId === undefined ||
      input.eventName === undefined ||
      input.deliveryId.length > 128 ||
      input.eventName.length > 64 ||
      !github.client.verifyWebhook(input.rawBody, input.signature)
    ) {
      throw new SourceControlServiceError(
        "source_control_webhook_invalid",
        "GitHub Webhook signature or identity is invalid",
      );
    }
    const payloadSha256 = createHash("sha256").update(input.rawBody).digest("hex");
    await this.#database
      .deleteFrom("source_control_webhook_deliveries")
      .where("issue_job_id", "is", null)
      .where("settled_at", "<", new Date(this.#clock().valueOf() - 30 * 24 * 60 * 60_000))
      .execute();
    const existing = await this.#database
      .selectFrom("source_control_webhook_deliveries")
      .select(["payload_sha256", "state"])
      .where("provider", "=", "github")
      .where("delivery_id", "=", input.deliveryId)
      .executeTakeFirst();
    if (existing !== undefined) {
      if (existing.payload_sha256 !== payloadSha256) {
        throw new SourceControlServiceError(
          "source_control_webhook_invalid",
          "GitHub delivery identity was reused for another payload",
        );
      }
      return { accepted: existing.state === "accepted", replayed: true };
    }
    let payload: Record<string, unknown>;
    try {
      payload = record(JSON.parse(Buffer.from(input.rawBody).toString("utf8")))!;
    } catch {
      throw new SourceControlServiceError(
        "source_control_webhook_invalid",
        "GitHub Webhook payload is invalid",
      );
    }
    if (payload === undefined) {
      throw new SourceControlServiceError(
        "source_control_webhook_invalid",
        "GitHub Webhook payload is invalid",
      );
    }
    const action = typeof payload.action === "string" ? payload.action.slice(0, 64) : null;
    const providerInstallationId = decimalId(record(payload.installation)?.id);
    const providerRepositoryId = decimalId(record(payload.repository)?.id);
    const installation =
      providerInstallationId === undefined
        ? undefined
        : await this.#database
            .selectFrom("source_control_installations")
            .selectAll()
            .where("provider", "=", "github")
            .where("provider_installation_id", "=", providerInstallationId)
            .executeTakeFirst();
    const repository =
      installation === undefined ||
      installation.state !== "active" ||
      providerRepositoryId === undefined
        ? undefined
        : await this.#database
            .selectFrom("source_control_repositories")
            .selectAll()
            .where("tenant_id", "=", installation.tenant_id)
            .where("provider", "=", "github")
            .where("provider_repository_id", "=", providerRepositoryId)
            .where("state", "=", "active")
            .executeTakeFirst();
    const trigger = this.#issueTrigger(input.eventName, payload, github.issueLabel);
    const now = this.#clock();
    if (installation !== undefined && input.eventName === "installation") {
      const nextState =
        action === "deleted"
          ? "deleted"
          : action === "suspend"
            ? "suspended"
            : action === "unsuspend"
              ? "active"
              : undefined;
      if (nextState !== undefined) {
        await this.#database.transaction().execute(async (transaction) => {
          await transaction
            .updateTable("source_control_installations")
            .set({
              state: nextState,
              suspended_at: nextState === "suspended" ? now : null,
              updated_at: now,
            })
            .where("id", "=", installation.id)
            .executeTakeFirstOrThrow();
          if (nextState === "deleted") {
            await transaction
              .updateTable("source_control_repositories")
              .set({ state: "removed", updated_at: now })
              .where("installation_id", "=", installation.id)
              .execute();
          }
          await transaction
            .insertInto("source_control_webhook_deliveries")
            .values({
              provider: "github",
              delivery_id: input.deliveryId!,
              event_name: input.eventName!,
              action,
              payload_sha256: payloadSha256,
              installation_id: installation.id,
              repository_id: null,
              state: "completed",
              issue_job_id: null,
              failure_code: null,
              received_at: now,
              settled_at: now,
            })
            .executeTakeFirstOrThrow();
        });
        return { accepted: false, replayed: false };
      }
    }
    return this.#acceptIssueTrigger({
      provider: "github",
      deliveryId: input.deliveryId,
      eventName: input.eventName,
      action,
      payloadSha256,
      installation,
      repository,
      trigger,
      now,
    });
  }

  async #acceptIssueTrigger(input: {
    provider: SourceControlProvider;
    deliveryId: string;
    eventName: string;
    action: string | null;
    payloadSha256: string;
    installation: Selectable<SourceControlInstallationTable> | undefined;
    repository: Selectable<SourceControlRepositoryTable> | undefined;
    trigger: IssueTrigger | undefined;
    now: Date;
  }): Promise<{ accepted: boolean; replayed: boolean }> {
    if (
      input.installation === undefined ||
      input.repository === undefined ||
      input.trigger === undefined
    ) {
      await this.#database
        .insertInto("source_control_webhook_deliveries")
        .values({
          provider: input.provider,
          delivery_id: input.deliveryId,
          event_name: input.eventName,
          action: input.action,
          payload_sha256: input.payloadSha256,
          installation_id: input.installation?.id ?? null,
          repository_id: input.repository?.id ?? null,
          state: "ignored",
          issue_job_id: null,
          failure_code: null,
          received_at: input.now,
          settled_at: input.now,
        })
        .executeTakeFirstOrThrow();
      return { accepted: false, replayed: false };
    }
    const installation = input.installation;
    const repository = input.repository;
    const trigger = input.trigger;
    const previous = await this.#database
      .selectFrom("source_control_issue_jobs")
      .select("id")
      .where("repository_id", "=", repository.id)
      .where("issue_number", "=", trigger.issueNumber)
      .where("state", "in", [
        "awaiting_claim",
        "received",
        "provisioning",
        "queued",
        "running",
        "completed",
      ])
      .limit(1)
      .executeTakeFirst();
    if (previous !== undefined) {
      await this.#database
        .insertInto("source_control_webhook_deliveries")
        .values({
          provider: input.provider,
          delivery_id: input.deliveryId,
          event_name: input.eventName,
          action: input.action,
          payload_sha256: input.payloadSha256,
          installation_id: installation.id,
          repository_id: repository.id,
          state: "ignored",
          issue_job_id: null,
          failure_code: null,
          received_at: input.now,
          settled_at: input.now,
        })
        .executeTakeFirstOrThrow();
      return { accepted: false, replayed: false };
    }
    const jobId = this.#idGenerator();
    const branchName = `picloud/issue-${String(trigger.issueNumber)}-${jobId.slice(0, 8)}`;
    let accepted = true;
    await this.#database.transaction().execute(async (transaction) => {
      await sql`select pg_advisory_xact_lock(hashtextextended(${`${repository.id}:${String(trigger.issueNumber)}`}, 0))`.execute(
        transaction,
      );
      const concurrent = await transaction
        .selectFrom("source_control_issue_jobs")
        .select("id")
        .where("repository_id", "=", repository.id)
        .where("issue_number", "=", trigger.issueNumber)
        .where("state", "in", [
          "awaiting_claim",
          "received",
          "provisioning",
          "queued",
          "running",
          "completed",
        ])
        .limit(1)
        .executeTakeFirst();
      if (concurrent !== undefined) {
        accepted = false;
        await transaction
          .insertInto("source_control_webhook_deliveries")
          .values({
            provider: input.provider,
            delivery_id: input.deliveryId,
            event_name: input.eventName,
            action: input.action,
            payload_sha256: input.payloadSha256,
            installation_id: installation.id,
            repository_id: repository.id,
            state: "ignored",
            issue_job_id: null,
            failure_code: null,
            received_at: input.now,
            settled_at: input.now,
          })
          .executeTakeFirstOrThrow();
        return;
      }
      await transaction
        .insertInto("source_control_webhook_deliveries")
        .values({
          provider: input.provider,
          delivery_id: input.deliveryId,
          event_name: input.eventName,
          action: input.action,
          payload_sha256: input.payloadSha256,
          installation_id: installation.id,
          repository_id: repository.id,
          state: "accepted",
          issue_job_id: null,
          failure_code: null,
          received_at: input.now,
          settled_at: null,
        })
        .executeTakeFirstOrThrow();
      await transaction
        .insertInto("source_control_issue_jobs")
        .values({
          id: jobId,
          tenant_id: installation.tenant_id,
          provider: input.provider,
          webhook_delivery_id: input.deliveryId,
          repository_id: repository.id,
          issue_number: trigger.issueNumber,
          issue_title: trigger.title,
          session_title: trigger.title.slice(0, 256),
          issue_body: trigger.body,
          issue_url: trigger.url,
          trigger_kind: trigger.kind,
          trigger_actor: trigger.actor,
          state: "awaiting_claim",
          project_id: null,
          workspace_id: null,
          session_id: null,
          run_id: null,
          branch_name: branchName,
          owner_id: null,
          lease_expires_at: null,
          started_by_user_id: null,
          execution_mode: null,
          sandbox_profile_key: null,
          development_environment_id: null,
          working_directory: null,
          failure_code: null,
          failure_message: null,
          available_at: input.now,
          created_at: input.now,
          updated_at: input.now,
          settled_at: null,
        })
        .executeTakeFirstOrThrow();
      await transaction
        .updateTable("source_control_webhook_deliveries")
        .set({ issue_job_id: jobId })
        .where("provider", "=", input.provider)
        .where("delivery_id", "=", input.deliveryId)
        .executeTakeFirstOrThrow();
    });
    return { accepted, replayed: false };
  }

  async preflightIssueGitCredential(
    identity: TenantRequestIdentity,
    jobId: string,
    workspaceId: string,
  ) {
    const context = await this.#issueGitCredentialContext(identity, jobId, workspaceId);
    const result = await this.#sandboxControl(
      await this.#workspaceSandboxControl(identity.tenantId, workspaceId),
    ).preflightSourceCredential({
      sourceControlProtocolVersion: 1,
      type: "source_control.workspace_credential_preflight",
      requestId: this.#idGenerator(),
      tenantId: identity.tenantId,
      workspaceId,
      provider: "github",
      origin: new URL(context.userCloneUrl).origin,
      verificationCloneUrl: context.verificationCloneUrl,
      credentialMountPath: context.credentialMountPath,
    });
    return {
      authorized: result.authorized,
      ...(result.reason === undefined ? {} : { reason: result.reason }),
    };
  }

  async authorizeIssueGitCredential(
    identity: TenantRequestIdentity,
    jobId: string,
    workspaceId: string,
    accessToken: string,
  ) {
    const context = await this.#issueGitCredentialContext(identity, jobId, workspaceId);
    const broker = this.#sandboxControl(
      await this.#workspaceSandboxControl(identity.tenantId, workspaceId),
    );
    return broker.authorizeSourceCredential({
      sourceControlProtocolVersion: 1,
      type: "source_control.workspace_credential_authorize",
      requestId: this.#idGenerator(),
      tenantId: identity.tenantId,
      workspaceId,
      provider: "github",
      origin: new URL(context.userCloneUrl).origin,
      credentialMountPath: context.credentialMountPath,
      accessToken,
    });
  }

  async listCodeHostConnections(
    identity: TenantRequestIdentity,
    workspaceId: string,
  ): Promise<CodeHostConnectionListResource> {
    const context = await this.#codeHostWorkspace(identity, workspaceId);
    const response = await this.#sandboxControl(
      context.sandboxControlBaseUrl,
    ).listSourceCredentials({
      sourceControlProtocolVersion: 1,
      type: "source_control.workspace_credential_list",
      requestId: this.#idGenerator(),
      tenantId: identity.tenantId,
      workspaceId,
      credentialMountPath: context.credentialMountPath,
    });
    return { connections: response.connections };
  }

  async connectCodeHost(
    identity: TenantRequestIdentity,
    workspaceId: string,
    request: ConnectCodeHostRequest,
  ): Promise<CodeHostConnectionListResource> {
    const context = await this.#codeHostWorkspace(identity, workspaceId);
    const origin = this.#codeHostOrigin(request.origin);
    await this.#sandboxControl(context.sandboxControlBaseUrl).authorizeSourceCredential({
      sourceControlProtocolVersion: 1,
      type: "source_control.workspace_credential_authorize",
      requestId: this.#idGenerator(),
      tenantId: identity.tenantId,
      workspaceId,
      provider: request.provider,
      origin,
      credentialMountPath: context.credentialMountPath,
      accessToken: request.accessToken,
    });
    return this.listCodeHostConnections(identity, workspaceId);
  }

  async disconnectCodeHost(
    identity: TenantRequestIdentity,
    workspaceId: string,
    provider: "github",
    originValue: string,
  ): Promise<CodeHostConnectionListResource> {
    const context = await this.#codeHostWorkspace(identity, workspaceId);
    const origin = this.#codeHostOrigin(originValue);
    await this.#sandboxControl(context.sandboxControlBaseUrl).disconnectSourceCredential({
      sourceControlProtocolVersion: 1,
      type: "source_control.workspace_credential_disconnect",
      requestId: this.#idGenerator(),
      tenantId: identity.tenantId,
      workspaceId,
      provider,
      origin,
      credentialMountPath: context.credentialMountPath,
    });
    return this.listCodeHostConnections(identity, workspaceId);
  }

  async repositoryForJob(repositoryId: string) {
    return this.#database
      .selectFrom("source_control_repositories as repository")
      .innerJoin("source_control_installations as installation", (join) =>
        join
          .onRef("installation.tenant_id", "=", "repository.tenant_id")
          .onRef("installation.id", "=", "repository.installation_id"),
      )
      .select([
        "repository.id",
        "repository.provider",
        "repository.provider_base_url",
        "repository.installation_id",
        "repository.tenant_id",
        "repository.owner",
        "repository.name",
        "repository.full_name",
        "repository.clone_url",
        "repository.default_branch",
        "repository.provider_repository_id",
        "installation.provider_installation_id",
      ])
      .where("repository.provider", "=", "github")
      .where("repository.id", "=", repositoryId)
      .where("repository.state", "=", "active")
      .where("installation.state", "=", "active")
      .executeTakeFirst();
  }

  async workspaceCloneUrlForJob(repositoryId: string): Promise<string> {
    const repository = await this.repositoryForJob(repositoryId);
    if (repository === undefined) {
      throw new SourceControlServiceError(
        "source_control_not_found",
        "Issue source repository is no longer connected",
      );
    }
    return cloneUrlAtOrigin(repository.clone_url, repository.provider_base_url);
  }

  async #issueGitCredentialContext(
    identity: TenantRequestIdentity,
    jobId: string,
    workspaceId: string,
  ) {
    const row = await this.#database
      .selectFrom("source_control_issue_jobs as job")
      .innerJoin("source_control_repositories as repository", (join) =>
        join
          .onRef("repository.tenant_id", "=", "job.tenant_id")
          .onRef("repository.id", "=", "job.repository_id"),
      )
      .innerJoin("workspaces as workspace", (join) =>
        join
          .onRef("workspace.tenant_id", "=", "job.tenant_id")
          .on("workspace.id", "=", workspaceId),
      )
      .innerJoin("source_control_issue_claims as claim", (join) =>
        join
          .onRef("claim.tenant_id", "=", "job.tenant_id")
          .onRef("claim.issue_job_id", "=", "job.id")
          .on("claim.user_id", "=", identity.userId),
      )
      .select([
        "repository.id",
        "repository.provider",
        "repository.provider_base_url",
        "repository.clone_url",
        "workspace.workspace_kind as workspaceKind",
      ])
      .where("job.provider", "=", "github")
      .where("job.tenant_id", "=", identity.tenantId)
      .where("job.id", "=", jobId)
      .where("job.state", "in", ["awaiting_claim", "received", "provisioning"])
      .where("workspace.deleted_at", "is", null)
      .executeTakeFirst();
    if (row === undefined || row.provider !== "github") {
      throw new SourceControlServiceError(
        "source_control_authorization_denied",
        "Selected Workspace cannot be authorized for this Issue repository",
      );
    }
    if (row.workspaceKind === "development_environment") {
      await this.#assertMachineOwner(identity, workspaceId);
    }
    return {
      repository: row,
      userCloneUrl: cloneUrlAtOrigin(row.clone_url, row.provider_base_url),
      verificationCloneUrl: row.clone_url,
      credentialMountPath:
        row.workspaceKind === "development_environment"
          ? ("/home/user" as const)
          : ("/workspace" as const),
    };
  }

  async #workspaceSandboxControl(tenantId: string, workspaceId: string): Promise<string> {
    const activationOwner = await this.#database
      .selectFrom("workspace_runtimes")
      .select("owner_base_url as sandboxControlBaseUrl")
      .where("tenant_id", "=", tenantId)
      .where("workspace_id", "=", workspaceId)
      .where("state", "in", ["reserved", "materializing", "allocated", "cleaning", "unknown"])
      .orderBy("updated_at", "desc")
      .limit(1)
      .executeTakeFirst();
    if (activationOwner !== undefined) return activationOwner.sandboxControlBaseUrl;
    const terminalOwner = await this.#database
      .selectFrom("workspace_terminal_sessions")
      .select("owner_base_url as sandboxControlBaseUrl")
      .where("tenant_id", "=", tenantId)
      .where("workspace_id", "=", workspaceId)
      .where("state", "in", ["reserved", "materializing", "active", "cleaning", "unknown"])
      .orderBy("updated_at", "desc")
      .limit(1)
      .executeTakeFirst();
    if (terminalOwner !== undefined) return terminalOwner.sandboxControlBaseUrl;
    const route = await this.#database
      .selectFrom("workspaces as workspace")
      .innerJoin("sandbox_domains as domain", "domain.id", "workspace.sandbox_domain_id")
      .select("domain.sandbox_control_base_url as sandboxControlBaseUrl")
      .where("workspace.tenant_id", "=", tenantId)
      .where("workspace.id", "=", workspaceId)
      .where("workspace.deleted_at", "is", null)
      .executeTakeFirst();
    if (route === undefined) {
      throw new SourceControlServiceError(
        "source_control_not_found",
        "Workspace source-control route was not found",
      );
    }
    return route.sandboxControlBaseUrl;
  }

  #sandboxControl(baseUrl: string): SandboxControlClient {
    if (this.#workspaceServiceToken === undefined) {
      throw new SourceControlServiceError(
        "source_control_unavailable",
        "Workspace credential service is not configured",
      );
    }
    return new SandboxControlClient({
      baseUrl,
      serviceToken: this.#workspaceServiceToken,
      allowInsecureHttp: this.#allowInsecureInternalHttp,
      requestTimeoutMs: 10 * 60_000,
    });
  }

  async #codeHostWorkspace(identity: TenantRequestIdentity, workspaceId: string) {
    const workspace = await this.#database
      .selectFrom("workspaces")
      .select("workspace_kind as workspaceKind")
      .where("tenant_id", "=", identity.tenantId)
      .where("id", "=", workspaceId)
      .where("deleted_at", "is", null)
      .executeTakeFirst();
    if (workspace === undefined) {
      throw new SourceControlServiceError(
        "source_control_not_found",
        "Code Host environment was not found",
      );
    }
    if (workspace.workspaceKind === "development_environment") {
      await this.#assertMachineOwner(identity, workspaceId);
    }
    return {
      sandboxControlBaseUrl: await this.#workspaceSandboxControl(identity.tenantId, workspaceId),
      credentialMountPath:
        workspace.workspaceKind === "development_environment"
          ? ("/home/user" as const)
          : ("/workspace" as const),
    };
  }

  async #assertMachineOwner(identity: TenantRequestIdentity, workspaceId: string): Promise<void> {
    const environment = await this.#database
      .selectFrom("development_environments")
      .select("owner_user_id as ownerUserId")
      .where("tenant_id", "=", identity.tenantId)
      .where("workspace_id", "=", workspaceId)
      .where("state", "!=", "released")
      .executeTakeFirst();
    if (environment?.ownerUserId !== identity.userId) {
      throw new SourceControlServiceError(
        "source_control_authorization_denied",
        "Code Host environment does not belong to this user",
      );
    }
  }

  #codeHostOrigin(value: string): string {
    let origin: URL;
    try {
      origin = new URL(value);
    } catch {
      throw new SourceControlServiceError(
        "source_control_authorization_denied",
        "Code Host origin is invalid",
      );
    }
    if (
      (origin.protocol !== "https:" && origin.protocol !== "http:") ||
      origin.username.length > 0 ||
      origin.password.length > 0 ||
      origin.pathname !== "/" ||
      origin.search.length > 0 ||
      origin.hash.length > 0 ||
      (origin.protocol === "http:" && !this.#allowInsecureInternalHttp) ||
      origin.hostname !== "github.com"
    ) {
      throw new SourceControlServiceError(
        "source_control_authorization_denied",
        "Code Host origin is invalid",
      );
    }
    return origin.origin;
  }

  async #upsertInstallation(
    transaction: Transaction<Database>,
    identity: TenantRequestIdentity,
    installation: Awaited<ReturnType<GitHubAppClient["installation"]>>,
    repositories: Awaited<ReturnType<GitHubAppClient["repositories"]>>,
    now: Date,
  ): Promise<void> {
    const existing = await transaction
      .selectFrom("source_control_installations")
      .select(["id", "tenant_id"])
      .where("provider", "=", "github")
      .where("provider_base_url", "=", "https://github.com")
      .where("provider_installation_id", "=", installation.id)
      .forUpdate()
      .executeTakeFirst();
    if (existing !== undefined && existing.tenant_id !== identity.tenantId) {
      throw new SourceControlServiceError(
        "source_control_conflict",
        "GitHub installation is already connected to another tenant",
      );
    }
    const id = existing?.id ?? this.#idGenerator();
    await transaction
      .insertInto("source_control_installations")
      .values({
        id,
        tenant_id: identity.tenantId,
        connected_by_user_id: identity.userId,
        provider: "github",
        provider_base_url: "https://github.com",
        provider_installation_id: installation.id,
        account_id: installation.account.id,
        account_login: installation.account.login,
        account_type: installation.account.type,
        repository_selection: installation.repositorySelection,
        state: installation.suspendedAt === undefined ? "active" : "suspended",
        suspended_at: installation.suspendedAt ?? null,
        installed_at: now,
        updated_at: now,
      })
      .onConflict((conflict) =>
        conflict.column("id").doUpdateSet({
          connected_by_user_id: identity.userId,
          account_id: installation.account.id,
          account_login: installation.account.login,
          account_type: installation.account.type,
          repository_selection: installation.repositorySelection,
          state: installation.suspendedAt === undefined ? "active" : "suspended",
          suspended_at: installation.suspendedAt ?? null,
          updated_at: now,
        }),
      )
      .executeTakeFirstOrThrow();
    await transaction
      .updateTable("source_control_repositories")
      .set({ state: "removed", updated_at: now })
      .where("installation_id", "=", id)
      .execute();
    for (const repository of repositories) {
      const existingRepository = await transaction
        .selectFrom("source_control_repositories")
        .select(["id", "tenant_id"])
        .where("provider", "=", "github")
        .where("provider_base_url", "=", "https://github.com")
        .where("provider_repository_id", "=", repository.id)
        .executeTakeFirst();
      if (existingRepository !== undefined && existingRepository.tenant_id !== identity.tenantId) {
        throw new SourceControlServiceError(
          "source_control_conflict",
          "GitHub repository is already connected to another tenant",
        );
      }
      await transaction
        .insertInto("source_control_repositories")
        .values({
          id: existingRepository?.id ?? this.#idGenerator(),
          tenant_id: identity.tenantId,
          installation_id: id,
          provider: "github",
          provider_base_url: "https://github.com",
          provider_repository_id: repository.id,
          owner: repository.owner,
          name: repository.name,
          full_name: repository.fullName,
          private: repository.private,
          default_branch: repository.defaultBranch,
          clone_url: repository.cloneUrl,
          state: "active",
          created_at: now,
          updated_at: now,
        })
        .onConflict((conflict) =>
          conflict.column("id").doUpdateSet({
            installation_id: id,
            owner: repository.owner,
            name: repository.name,
            full_name: repository.fullName,
            private: repository.private,
            default_branch: repository.defaultBranch,
            clone_url: repository.cloneUrl,
            state: "active",
            updated_at: now,
          }),
        )
        .executeTakeFirstOrThrow();
    }
  }

  #issueTrigger(eventName: string, payload: Record<string, unknown>, issueLabel: string) {
    const issue = record(payload.issue);
    const repository = record(payload.repository);
    const sender = record(payload.sender);
    const action = payload.action;
    if (issue === undefined || repository === undefined || sender === undefined) return undefined;
    if (record(issue.pull_request) !== undefined) return undefined;
    const issueNumber = Number(issue.number);
    const title = boundedText(issue.title, 512);
    const body = typeof issue.body === "string" ? (boundedText(issue.body, 90_000) ?? "") : "";
    const url = boundedText(issue.html_url, 2_048);
    const actor = boundedText(sender.login, 255);
    if (
      !Number.isSafeInteger(issueNumber) ||
      issueNumber < 1 ||
      title === undefined ||
      url === undefined ||
      actor === undefined
    ) {
      return undefined;
    }
    if (
      eventName === "issues" &&
      action === "labeled" &&
      boundedText(record(payload.label)?.name, 255)?.toLowerCase() === issueLabel.toLowerCase()
    ) {
      return { kind: "label" as const, issueNumber, title, body, url, actor };
    }
    const comment = record(payload.comment);
    if (
      eventName === "issue_comment" &&
      action === "created" &&
      comment?.body === "/picloud solve" &&
      typeof comment.author_association === "string" &&
      TRUSTED_ISSUE_ASSOCIATIONS.has(comment.author_association)
    ) {
      return { kind: "comment" as const, issueNumber, title, body, url, actor };
    }
    return undefined;
  }

  async #assertIssueClaimable(identity: TenantRequestIdentity, jobId: string): Promise<void> {
    const context = await this.#database
      .selectFrom("source_control_issue_jobs")
      .select("provider")
      .where("tenant_id", "=", identity.tenantId)
      .where("id", "=", jobId)
      .executeTakeFirst();
    if (context === undefined) {
      throw new SourceControlServiceError(
        "source_control_not_found",
        "Issue request was not found",
      );
    }
    if (context.provider !== "github") {
      throw new SourceControlServiceError(
        "source_control_authorization_denied",
        "Issue request cannot be claimed",
      );
    }
  }

  async #assertIssueClaimed(identity: TenantRequestIdentity, jobId: string): Promise<void> {
    await this.#assertIssueClaimable(identity, jobId);
    const claim = await this.#database
      .selectFrom("source_control_issue_claims")
      .select("user_id")
      .where("tenant_id", "=", identity.tenantId)
      .where("issue_job_id", "=", jobId)
      .where("user_id", "=", identity.userId)
      .executeTakeFirst();
    if (claim === undefined) {
      throw new SourceControlServiceError(
        "source_control_authorization_denied",
        "Claim this Issue in PiCloud before starting it",
      );
    }
  }

  async #issueJob(
    identity: TenantRequestIdentity,
    jobId: string,
  ): Promise<SourceControlIssueJobResource> {
    const job = (await this.listIssueJobs(identity, jobId)).jobs[0];
    if (job === undefined) {
      throw new SourceControlServiceError(
        "source_control_not_found",
        "Issue request was not found",
      );
    }
    return job;
  }

  #requireGitHub(): GitHubAppRuntime {
    if (this.#github === undefined) {
      throw new SourceControlServiceError(
        "source_control_unavailable",
        "GitHub App integration is not configured",
      );
    }
    return this.#github;
  }

  #githubFailure(error: unknown): SourceControlServiceError {
    if (error instanceof SourceControlServiceError) return error;
    if (error instanceof GitHubAppClientError) {
      return new SourceControlServiceError(
        "source_control_operation_failed",
        error.message,
        error.retryable,
      );
    }
    return new SourceControlServiceError(
      "source_control_operation_failed",
      "Source-control operation failed",
      true,
    );
  }
}
