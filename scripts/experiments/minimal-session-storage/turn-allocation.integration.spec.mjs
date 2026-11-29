import { SandboxBindingView } from "../../../packages/sandbox-control/src/sandbox-binding-view.ts";
import { ToolEnvironmentCoordinator } from "../../../packages/sandbox-control/src/tool-environment-coordinator.ts";
import { SandboxControlClient } from "../../../packages/sandbox-control/src/sandbox-control-client.ts";
import { SandboxControlServer } from "../../../packages/sandbox-control/src/sandbox-control-server.ts";
import { ToolRetentionCache } from "../../../packages/sandbox-control/src/tool-retention-cache.ts";
import { FixedGuestToolExecutor } from "../../../packages/sandbox-control/src/fixed-guest-tool-executor.ts";
import { command as fixtureCommand } from "../../../packages/sandbox-supervisor/test/fixtures/durable-command.ts";
import { it, expect, vi } from "vitest";
import { randomUUID } from "node:crypto";
import pg from "pg";
import { createDatabase } from "@pi-cloud/database";
import { createExecutionReference } from "@pi-cloud/protocol";
import { migrate } from "../../serving/independent-session/migrate.mjs";
import { paths } from "../../serving/independent-session/config.mjs";
import { IndependentSessionRuntime } from "./independent-session-runtime.mjs";
import { createPrivateTenant } from "../../../packages/control-plane/src/tenant-administration.ts";
import { ControlPlaneStore } from "../../../packages/control-plane/src/control-plane-store.ts";
import { registerTestWorker } from "../../../packages/control-plane/test/fixtures/registered-worker.ts";
import { PostgresSandboxBindings } from "../../../packages/sandbox-control/src/sandbox-bindings.ts";
import { PostgresWorkspaceRuntimeStateRepository } from "../../../packages/sandbox-control/src/workspace-runtime-state-repository.ts";
import { confirmElasticToolUse } from "../../../packages/sandbox-control/src/resource-idle-expiry.ts";

const endpoint = process.env.PI_CLOUD_POSTGRES_INTEGRATION_URL;
it.skipIf(!endpoint)(
  "pins the real registration on its Turn and retains the historical identity after physical cleanup",
  async () => {
    const name = "turn_binding_" + randomUUID().replaceAll("-", "");
    const admin = new pg.Client({ connectionString: endpoint });
    const url = new URL(endpoint);
    url.pathname = "/" + name;
    const topic = "pma.segment.turn-binding-test",
      domain = "sandbox-domain-0001";
    let db, rt, worker, repo, job, server;
    await admin.connect();
    try {
      await admin.query("create database " + name);
      await migrate({ url: url.href, topic, partitions: 1 });
      await migrate({ url: url.href, topic, partitions: 1 });
      db = createDatabase({ connectionString: url.href });
      rt = new IndependentSessionRuntime({
        pool: new pg.Pool({ connectionString: paths(url.href).write }),
        topic,
      });
      const account = await createPrivateTenant(db, {
        slug: "binding-test",
        ownerDisplayName: "Test",
      });
      const control = new ControlPlaneStore({ database: db, ...account });
      const { projectId, workspaceId } = await control.createProject({
        name: "binding",
        source: { kind: "empty" },
      });
      const { sessionId } = await control.createSession(
        projectId,
        workspaceId,
        "binding",
        "elastic",
      );
      await rt.store.register(account.tenantId, [sessionId]);
      await rt.inputs.admit({
        id: randomUUID(),
        session: sessionId,
        tenant: account.tenantId,
        sender: account.ownerUserId,
        source: "user",
        mode: "input",
        text: "hello",
      });
      const workerId = randomUUID(),
        bootId = randomUUID(),
        owner = randomUUID(),
        allocation = randomUUID();
      await db
        .insertInto("workers")
        .values({
          id: workerId,
          supervisor_id: workerId,
          boot_id: bootId,
          state: "ready",
          max_concurrent_sessions: 1,
        })
        .execute();
      await registerTestWorker(db, workerId);
      worker = rt.worker({ workerId, bootId, capacity: 1, leaseDurationMs: 60000 });
      job = await worker.claimNext();
      const s = job.scope;
      const physical = async () =>
        (
          await rt.store.pool.query("select workspace_allocation_id as id from turns where id=$1", [
            s.runId,
          ])
        ).rows[0].id;
      expect(await physical()).toBeNull();
      repo = new PostgresWorkspaceRuntimeStateRepository({
        database: db,
        instanceId: owner,
        sandboxDomainId: domain,
        ownerBaseUrl: "http://binding.test",
      });
      await repo.start();
      await db
        .insertInto("workspace_runtimes")
        .values({
          workspace_runtime_id: allocation,
          tenant_id: s.tenantId,
          project_id: projectId,
          workspace_id: workspaceId,
          sandbox_domain_id: domain,
          owner_instance_id: owner,
          owner_base_url: "http://binding.test",
          supervisor_id: workerId,
          boot_id: bootId,
          sandbox_id: workerId,
          run_id: s.runId,
          session_id: sessionId,
          turn_id: s.turnId,
          lease_id: s.writerId,
          fencing_token: String(s.fencingToken),
          turn_context_sha256: "a".repeat(64),
          execution_context_sha256: "b".repeat(64),
          environment_sha256: "c".repeat(64),
          runtime_id: null,
          runtime_name: null,
          state: "materializing",
          failure_code: null,
        })
        .execute();
      // Emulate the positive provider observation; this exercises a real resource-owner registration without creating a VM.
      await rt.store.pool.query(
        "update public.workspace_runtimes set state='allocated',creation_spec=$2,idle_expires_at=now()-interval '1 second' where workspace_runtime_id=$1",
        [allocation, { retentionWindowMs: 1800000 }],
      );
      const bindings = new PostgresSandboxBindings(
        db,
        domain,
        owner,
        "http://binding.test",
        async () => {},
        async () => {},
      );
      const snapshot = {
        assignment: {
          tenantId: s.tenantId,
          projectId,
          workspaceId,
          supervisorId: workerId,
          sandboxId: workerId,
          bootId,
          runId: s.runId,
          sessionId,
          turnId: s.turnId,
          executionReference: createExecutionReference(s.writerId, s.runId, s.fencingToken),
        },
        physicalActivationId: allocation,
        allowedTools: ["bash"],
        turnContextSha256: "a".repeat(64),
        executionContextSha256: "b".repeat(64),
        sandboxProfileKey: "standard",
      };
      const binding = randomUUID();
      const descriptor = {
        version: 2,
        target: {
          apiUrl: "http://guest.test",
          nodeId: "node",
          sandboxId: allocation,
          bootId: randomUUID(),
        },
        attachment: { toolRoot: "/workspace" },
      };
      const view = new SandboxBindingView({
        source: bindings,
        partitionFor: () => 0,
        partitionCount: 1,
      });
      await view.load([0], () => true);
      const managerCreate = vi.fn(async () => {
        await bindings.register(binding, descriptor, snapshot);
        return { activationId: binding };
      });
      const coordinator = new ToolEnvironmentCoordinator({
        bindings: view,
        management: { create: managerCreate },
        registered: (scope, id, current) =>
          view.registered(scope, id, current, () => bindings.get(scope, id)),
      });
      const env = {
        toolBrokerProtocolVersion: 1,
        type: "tool_environment",
        piSessionId: sessionId,
        conversationId: 1,
        requestId: binding,
        assignment: snapshot.assignment,
        turnContextSha256: snapshot.turnContextSha256,
        executionContextSha256: snapshot.executionContextSha256,
        allowedTools: ["bash"],
        sandboxProfileKey: "standard",
        executionMode: "elastic",
        toolRoot: "/workspace",
        workspaceSeedKind: "empty",
        environment: fixtureCommand.payload.environment,
      };
      const [resolved, concurrent] = await Promise.all([
        coordinator.ensure(s, env, () => true),
        coordinator.ensure(s, env, () => true),
      ]);
      expect(resolved.bindingId).toBe(binding);
      expect(concurrent.bindingId).toBe(binding);
      expect(managerCreate).toHaveBeenCalledTimes(1);
      expect(await physical()).toBe(allocation);
      const row = await bindings.get(s, binding);
      expect(row.piSessionId).toBe(sessionId);
      expect(row.snapshot.toolDrivenRetention).toBe(true);
      expect(
        (
          await rt.store.pool.query(
            "select from public.outbox where aggregate_type='session_control_change' and payload->>'entityId'=$1",
            [binding],
          )
        ).rowCount,
      ).toBe(0);
      expect(
        await confirmElasticToolUse(db, [domain], [{ tenantId: s.tenantId, id: allocation }]),
      ).toHaveLength(1);
      const token = randomUUID() + randomUUID();
      const renew = vi.fn((targets) => confirmElasticToolUse(db, [domain], targets));
      server = new SandboxControlServer({
        host: "127.0.0.1",
        port: 0,
        serviceToken: token,
        broker: { checkHealth: async () => {}, close: async () => {} },
        confirmToolRetention: renew,
      });
      const baseUrl = await server.listen();
      const http = new SandboxControlClient({
        baseUrl,
        serviceToken: token,
        allowInsecureHttp: true,
      });
      const submitTool = vi.fn(async () => {}),
        prepare = () =>
          new FixedGuestToolExecutor(
            { submitTool },
            { issue: async () => ({}) },
            new ToolRetentionCache(
              (t) => http.confirmToolRetention(t),
              () => 1,
            ),
          );
      const executor = prepare();
      const call = () => ({
        scope: s,
        replyTopic: "fixture",
        toolCallId: "task:11",
        occurredAt: new Date().toISOString(),
        request: {
          toolName: "bash",
          operationId: randomUUID(),
          toolCallId: "pwd",
          timeoutMs: 1000,
        },
      });
      const position = { topic, partition: 0, offset: "101" };
      await executor.submit(resolved, call(), position);
      await executor.submit(resolved, call(), position);
      expect(renew).toHaveBeenCalledTimes(1);
      expect(submitTool).toHaveBeenCalledTimes(2);
      await expect(
        rt.store.pool.query("update turns set workspace_allocation_id=null where id=$1", [s.runId]),
      ).rejects.toThrow("immutable");
      // Two bindings can refer to the same allocation. Neither can switch this Turn to a different one.
      await bindings.register(randomUUID(), {}, snapshot);
      expect(await physical()).toBe(allocation);
      await expect(
        db
          .insertInto("sandbox_tool_bindings")
          .values({
            binding_id: randomUUID(),
            tenant_id: s.tenantId,
            run_id: s.runId,
            writer_id: s.writerId,
            sandbox_domain_id: domain,
            owner_instance_id: owner,
            descriptor: {},
            snapshot: { ...snapshot, physicalActivationId: randomUUID() },
          })
          .execute(),
      ).rejects.toThrow("Turn cannot admit");
      await repo.closeAllocation(allocation, "workspace");
      await expect(prepare().submit(resolved, call(), position)).rejects.toMatchObject({
        code: "execution_not_started",
      });
      expect(submitTool).toHaveBeenCalledTimes(2);
      await bindings.releaseAfterPhysicalAbsence(allocation);
      expect(await bindings.get(s, binding)).toBeUndefined();
      expect(await physical()).toBe(allocation);
    } finally {
      await server?.close();
      await job?.release();
      await worker?.close();
      await repo?.close();
      await rt?.store.db.destroy();
      await db?.destroy();
      await admin.query("drop database if exists " + name + " with (force)");
      await admin.end();
    }
  },
  120000,
);
