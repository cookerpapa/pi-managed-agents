import { createDatabase, runMigrations, type Database } from "@pi-cloud/database";
import { PGlite } from "@electric-sql/pglite";
import { PGLiteSocketServer } from "@electric-sql/pglite-socket";
import { createHmac, generateKeyPairSync, randomUUID } from "node:crypto";
import type { Kysely } from "kysely";
import { Pool } from "pg";
import { afterAll, afterEach, beforeAll, describe, expect, it, vi } from "vitest";
import { SandboxControlClient } from "@pi-cloud/sandbox-control/client";
import { createPrivateTenant } from "../src/tenant-administration.ts";
import { GitHubAppClient } from "../src/github-app-client.ts";
import { SourceControlService, SourceControlServiceError } from "../src/source-control-service.ts";
import { SourceControlIssueCoordinator } from "../src/source-control-issue-coordinator.ts";
import type { TenantRequestIdentity } from "../src/tenant-identity.ts";
import { ControlPlaneStore } from "../src/control-plane-store.ts";

vi.setConfig({ hookTimeout: 30_000, testTimeout: 30_000 });
afterEach(() => vi.restoreAllMocks());

function stubCredentialBroker() {
  return vi
    .spyOn(SandboxControlClient.prototype, "preflightSourceCredential")
    .mockImplementation(async (request) => ({
      sourceControlProtocolVersion: 1,
      type: "source_control.workspace_credential_result",
      requestId: request.requestId,
      workspaceId: request.workspaceId,
      origin: request.origin,
      authorized: true,
    }));
}

let pglite: PGlite;
let socket: PGLiteSocketServer;
let database: Kysely<Database>;
const external = process.env.PI_CLOUD_PI_SESSION_CONFORMANCE_DATABASE_URL;
let administrator: Pool | undefined;
let testDatabase: string | undefined;

beforeAll(async () => {
  if (external) {
    administrator = new Pool({ connectionString: external, max: 1 });
    testDatabase = `pi_source_control_${randomUUID().replaceAll("-", "")}`;
    await administrator.query(`create database "${testDatabase}"`);
    const endpoint = new URL(external);
    endpoint.pathname = `/${testDatabase}`;
    database = createDatabase({ connectionString: endpoint.toString(), maxConnections: 4 });
  } else {
    pglite = await PGlite.create();
    socket = new PGLiteSocketServer({
      db: pglite,
      host: "127.0.0.1",
      port: 0,
      maxConnections: 4,
    });
    await socket.start();
    database = createDatabase({
      connectionString: `postgresql://postgres@${socket.getServerConn()}/postgres?sslmode=disable`,
      maxConnections: 2,
    });
  }
  await runMigrations(database, "up");
});

afterAll(async () => {
  await database.destroy();
  await socket?.stop();
  await pglite?.close();
  if (administrator && testDatabase) {
    await administrator.query(`drop database "${testDatabase}"`);
    await administrator.end();
  }
});

function identity(tenant: Awaited<ReturnType<typeof createPrivateTenant>>): TenantRequestIdentity {
  return {
    credentialId: tenant.credential.credentialId,
    tenantId: tenant.tenantId,
    tenantSlug: tenant.tenantSlug,
    userId: tenant.ownerUserId,
    displayName: "Owner",
    role: "owner",
    defaultModelProfileId: tenant.defaultModelProfileId,
  };
}

describe.sequential("source-control App boundary", () => {
  it("binds one GitHub installation to one tenant and turns an explicit label into one durable job", async () => {
    const tenant = await createPrivateTenant(database, {
      slug: "source-control-owner",
      ownerDisplayName: "Source Control Owner",
    });
    const other = await createPrivateTenant(database, {
      slug: "source-control-other",
      ownerDisplayName: "Other Owner",
    });
    const { privateKey } = generateKeyPairSync("rsa", { modulusLength: 2048 });
    const fetchImplementation = vi.fn(async (input: string | URL | Request) => {
      const url = String(input);
      if (url.endsWith("/app/installations/77")) {
        return new Response(
          JSON.stringify({
            id: 77,
            account: { id: 88, login: "example", type: "Organization" },
            repository_selection: "selected",
            permissions: {
              metadata: "read",
              contents: "write",
              issues: "write",
              pull_requests: "write",
            },
            suspended_at: null,
          }),
          { status: 200 },
        );
      }
      if (url.endsWith("/app/installations/77/access_tokens")) {
        return new Response(
          JSON.stringify({
            token: "ghs_discovery_token_not_persisted",
            expires_at: "2026-08-29T01:00:00Z",
          }),
          { status: 201 },
        );
      }
      if (url.includes("/installation/repositories")) {
        return new Response(
          JSON.stringify({
            total_count: 1,
            repositories: [
              {
                id: 123456,
                name: "private-repo",
                full_name: "example/private-repo",
                private: true,
                default_branch: "main",
                clone_url: "https://github.com/example/private-repo.git",
                owner: { login: "example" },
              },
            ],
          }),
          { status: 200 },
        );
      }
      return new Response("{}", { status: 404 });
    });
    const webhookSecret = "github-source-control-test-webhook-secret";
    const service = new SourceControlService({
      database,
      workspaceServiceToken: "source-control-fixture-private-service-token-0000",
      allowInsecureInternalHttp: true,
      github: {
        issueLabel: "picloud",
        client: new GitHubAppClient({
          appId: "12345",
          privateKeyPem: privateKey.export({ type: "pkcs8", format: "pem" }).toString(),
          webhookSecret,
          fetch: fetchImplementation,
        }),
      },
    });
    // Existing authorized bindings are retained; there is no public App onboarding route.
    const installationId = randomUUID();
    await database
      .insertInto("source_control_installations")
      .values({
        id: installationId,
        tenant_id: tenant.tenantId,
        connected_by_user_id: identity(tenant).userId,
        provider: "github",
        provider_base_url: "https://github.com",
        provider_installation_id: "77",
        account_id: "456",
        account_login: "example",
        account_type: "Organization",
        repository_selection: "selected",
        state: "active",
        suspended_at: null,
        installed_at: new Date(),
        updated_at: new Date(),
      })
      .execute();
    await service.refreshInstallation(identity(tenant), installationId);
    const configured = await service.configuration(identity(tenant));
    expect(configured.installations).toHaveLength(1);
    expect(configured.installations[0]?.repositories[0]).toMatchObject({
      fullName: "example/private-repo",
      private: true,
      state: "active",
    });
    await expect(service.configuration(identity(other))).resolves.toMatchObject({
      installations: [],
    });
    await expect(
      new ControlPlaneStore({
        database,
        tenantId: other.tenantId,
        defaultModelProfileId: other.defaultModelProfileId,
      }).createProject({ name: "ordinary-empty-workspace", source: { kind: "empty" } }),
    ).resolves.toMatchObject({ source: { kind: "empty" } });

    const payload = Buffer.from(
      JSON.stringify({
        action: "labeled",
        installation: { id: 77 },
        repository: { id: 123456 },
        label: { name: "picloud" },
        issue: {
          number: 42,
          title: "Fix the insertion sort edge case",
          body: "The empty input fails.",
          html_url: "https://github.com/example/private-repo/issues/42",
        },
        sender: { login: "maintainer" },
      }),
    );
    const signature = `sha256=${createHmac("sha256", webhookSecret).update(payload).digest("hex")}`;
    await expect(
      service.acceptGitHubWebhook({
        deliveryId: "forged-delivery",
        eventName: "issues",
        signature: `sha256=${"0".repeat(64)}`,
        rawBody: payload,
      }),
    ).rejects.toMatchObject({ code: "source_control_webhook_invalid" });
    await expect(
      service.acceptGitHubWebhook({
        deliveryId: "delivery-1",
        eventName: "issues",
        signature,
        rawBody: payload,
      }),
    ).resolves.toEqual({ accepted: true, replayed: false });
    await expect(
      service.acceptGitHubWebhook({
        deliveryId: "delivery-1",
        eventName: "issues",
        signature,
        rawBody: payload,
      }),
    ).resolves.toEqual({ accepted: true, replayed: true });

    const jobs = await service.listIssueJobs(identity(tenant));
    expect(jobs.jobs).toHaveLength(1);
    expect(jobs.jobs[0]).toMatchObject({
      issueNumber: 42,
      repositoryFullName: "example/private-repo",
      state: "awaiting_claim",
    });
    const columns = await database
      .selectFrom("source_control_installations")
      .selectAll()
      .executeTakeFirstOrThrow();
    expect(JSON.stringify(columns)).not.toContain("ghs_discovery_token_not_persisted");

    await database
      .insertInto("user_password_credentials")
      .values({
        username: "source.control.owner",
        tenant_id: tenant.tenantId,
        user_id: tenant.ownerUserId,
        role: "owner",
        password_salt: "a".repeat(22),
        password_hash: "b".repeat(43),
        scrypt_n: 16_384,
        scrypt_r: 8,
        scrypt_p: 1,
      })
      .executeTakeFirstOrThrow();
    await database
      .insertInto("sandbox_domains")
      .values({
        id: "sandbox-domain-source-control",
        display_name: "Source Control Test",
        state: "active",
        sandbox_control_base_url: "http://sandbox-control.invalid:4300",
        workspace_storage_key: "source-control-test",
        maximum_active_sandboxes: 8,
      })
      .executeTakeFirstOrThrow();

    const selectedWorkspace = await new ControlPlaneStore({
      database,
      tenantId: tenant.tenantId,
      defaultModelProfileId: tenant.defaultModelProfileId,
    }).createProject({ name: "GitHub Issue Workspace", source: { kind: "empty" } });
    await service.claimIssueJob(
      { ...identity(tenant), username: "source.control.owner" },
      jobs.jobs[0]!.jobId,
    );
    const credentialBroker = stubCredentialBroker();
    await service.startIssueJob(
      { ...identity(tenant), username: "source.control.owner" },
      jobs.jobs[0]!.jobId,
      {
        executionMode: "elastic",
        sessionTitle: "Fix the insertion sort edge case",
        sandboxProfileKey: "standard",
        workspaceId: selectedWorkspace.workspaceId,
      },
    );
    expect.soft(credentialBroker).toHaveBeenCalledWith(
      expect.objectContaining({
        provider: "github",
        origin: "https://github.com",
        verificationCloneUrl: "https://github.com/example/private-repo.git",
      }),
    );

    const unrelatedSession = await new ControlPlaneStore({
      database,
      tenantId: tenant.tenantId,
      defaultModelProfileId: tenant.defaultModelProfileId,
    }).createSession(
      selectedWorkspace.projectId,
      selectedWorkspace.workspaceId,
      "Fix the insertion sort edge case",
      "elastic",
    );
    const acceptedTurn = vi.spyOn(ControlPlaneStore.prototype, "acceptTurn");
    const coordinatorA = new SourceControlIssueCoordinator({
      database,
      sourceControl: service,
      instanceId: "issue-coordinator-a",
      environmentImageRevision: "test",
    });
    const coordinatorB = new SourceControlIssueCoordinator({
      database,
      sourceControl: service,
      instanceId: "issue-coordinator-b",
      environmentImageRevision: "test",
    });
    const claimed = await Promise.all([coordinatorA.claimNext(), coordinatorB.claimNext()]);
    expect(claimed.filter((value) => value !== undefined)).toHaveLength(1);
    await Promise.all([coordinatorA.close(), coordinatorB.close()]);
    await database
      .updateTable("source_control_issue_jobs")
      .set({ owner_id: null, lease_expires_at: null, available_at: new Date() })
      .execute();

    const coordinator = new SourceControlIssueCoordinator({
      database,
      sourceControl: service,
      instanceId: "issue-coordinator-flow",
      environmentImageRevision: "test",
    });
    const clone = vi.spyOn(service, "workspaceCloneUrlForJob").mockImplementationOnce(async () => {
      await database
        .updateTable("source_control_issue_jobs")
        .set({ owner_id: "successor" })
        .where("id", "=", jobs.jobs[0]!.jobId)
        .execute();
      throw new SourceControlServiceError(
        "source_control_not_found",
        "Late error from retired owner",
      );
    });
    await coordinator.reconcileOnce();
    expect
      .soft(
        await database
          .selectFrom("source_control_webhook_deliveries")
          .select("state")
          .where("provider", "=", "github")
          .where("delivery_id", "=", "delivery-1")
          .executeTakeFirstOrThrow(),
      )
      .toEqual({ state: "accepted" });
    clone.mockRestore();
    await database
      .updateTable("source_control_issue_jobs")
      .set({ owner_id: null, lease_expires_at: null, available_at: new Date() })
      .where("id", "=", jobs.jobs[0]!.jobId)
      .execute();

    const createSession = ControlPlaneStore.prototype.createSession;
    const failCreation = vi
      .spyOn(ControlPlaneStore.prototype, "createSession")
      .mockImplementationOnce(async function (this: ControlPlaneStore, ...args) {
        await createSession.apply(this, args);
        throw new Error("Interrupted before job linking");
      });
    await coordinator.reconcileOnce();
    failCreation.mockRestore();
    expect(
      await database
        .selectFrom("sessions")
        .select("id")
        .where("tenant_id", "=", tenant.tenantId)
        .execute(),
    ).toEqual([{ id: unrelatedSession.sessionId }]);
    expect(
      await database
        .selectFrom("pi_sessions")
        .select("id")
        .where("tenant_id", "=", tenant.tenantId)
        .execute(),
    ).toEqual([{ id: unrelatedSession.sessionId }]);
    expect(
      await database
        .selectFrom("runs")
        .select("id")
        .where("tenant_id", "=", tenant.tenantId)
        .execute(),
    ).toEqual([]);
    await database
      .updateTable("source_control_issue_jobs")
      .set({ available_at: new Date() })
      .where("id", "=", jobs.jobs[0]!.jobId)
      .execute();
    await expect(coordinator.reconcileOnce()).resolves.toBe(true);
    const queued = await database
      .selectFrom("source_control_issue_jobs")
      .select(["id", "state", "run_id", "session_id"])
      .where("provider", "=", "github")
      .executeTakeFirstOrThrow();
    expect(queued).toMatchObject({ state: "queued" });
    expect.soft(queued.session_id).not.toBe(unrelatedSession.sessionId);
    expect.soft(acceptedTurn.mock.calls.at(-1)?.[2]).not.toHaveProperty("thinkingLevel");
    expect(queued.run_id).toMatch(/^[0-9a-f-]{36}$/);
    await database.transaction().execute(async (transaction) => {
      const run = await transaction
        .selectFrom("runs")
        .select(["turn_id", "session_id"])
        .where("id", "=", queued.run_id!)
        .executeTakeFirstOrThrow();
      const settled = new Date();
      await transaction
        .updateTable("runs")
        .set({ state: "completed", settled_at: settled, updated_at: settled })
        .where("id", "=", queued.run_id!)
        .executeTakeFirstOrThrow();
      await transaction
        .updateTable("runs")
        .set({ state: "completed", settled_at: settled })
        .where("turn_id", "=", run.turn_id)
        .executeTakeFirstOrThrow();
      await transaction
        .updateTable("sessions")
        .set({ state: "idle", updated_at: settled })
        .where("id", "=", run.session_id)
        .executeTakeFirstOrThrow();
      await transaction
        .updateTable("source_control_issue_jobs")
        .set({ available_at: settled })
        .where("id", "=", queued.id)
        .executeTakeFirstOrThrow();
    });
    await expect(coordinator.reconcileOnce()).resolves.toBe(true);
    await expect(
      database
        .selectFrom("source_control_issue_jobs")
        .select(["state", "session_title"])
        .where("id", "=", queued.id)
        .executeTakeFirstOrThrow(),
    ).resolves.toEqual({
      state: "completed",
      session_title: "Fix the insertion sort edge case",
    });
    await coordinator.close();
  });
});
