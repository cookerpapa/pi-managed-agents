import Fastify from "fastify";
import {
  GrantedWorkspaceExecution,
  workspaceToolBindingId,
} from "../../../packages/sandbox-control/src/granted-workspace-execution.ts";
import { grantedWorkspaceEnvironment } from "../../../packages/sandbox-control/src/granted-workspace-environment.ts";
import { installWorkspaceToolAdmission } from "../../../packages/control-plane/src/workspace-tool-admission.ts";
import { ToolHostResourceClient } from "../../../packages/control-plane/src/tool-host-resource-client.ts";
import { ToolHostClient } from "../../../packages/control-plane/src/tool-host-client.ts";
import { nativeBashTrace, nativeBashFact } from "./native-bash-trace.mjs";
import { encodeWorkspaceFact, decodeWorkspaceFact } from "./workspace-operations.mjs";
import { SandboxBindingView } from "../../../packages/sandbox-control/src/sandbox-binding-view.ts";
import { ToolEnvironmentCoordinator } from "../../../packages/sandbox-control/src/tool-environment-coordinator.ts";
import { SandboxControlClient } from "../../../packages/sandbox-control/src/sandbox-control-client.ts";
import { SandboxControlServer } from "../../../packages/sandbox-control/src/sandbox-control-server.ts";
import { ToolRetentionCache } from "../../../packages/sandbox-control/src/tool-retention-cache.ts";
import { FixedGuestToolExecutor } from "../../../packages/sandbox-control/src/fixed-guest-tool-executor.ts";
import { it, expect, vi } from "vitest";
import { createHash, randomUUID } from "node:crypto";
import pg from "pg";
import { createDatabase, environmentForImage } from "@pi-cloud/database";
import { observeFixtureSeal } from "./seal-observation-fixture.mjs";
import { createExecutionReference } from "@pi-cloud/protocol";
import { migrate } from "../../serving/independent-session/migrate.mjs";
import { openStore, paths } from "../../serving/independent-session/config.mjs";
import {
  SessionHistoryProjector,
  IndependentSessionRuntime,
} from "./independent-session-runtime.mjs";
import { createPrivateTenant } from "../../../packages/control-plane/src/tenant-administration.ts";
import { ControlPlaneStore } from "../../../packages/control-plane/src/control-plane-store.ts";
import { registerTestWorker } from "../../../packages/control-plane/test/fixtures/registered-worker.ts";
import { PostgresSandboxBindings } from "../../../packages/sandbox-control/src/sandbox-bindings.ts";
import { PostgresWorkspaceRuntimeStateRepository } from "../../../packages/sandbox-control/src/workspace-runtime-state-repository.ts";
import { confirmElasticToolUse } from "../../../packages/sandbox-control/src/resource-idle-expiry.ts";

const endpoint = process.env.PI_CLOUD_POSTGRES_INTEGRATION_URL;
it.skipIf(!endpoint).each([false, true])(
  "dispatches with the frozen workspace (take over before first VM creation: %s)",
  async (late) => {
    const name = "turn_binding_" + randomUUID().replaceAll("-", "");
    const admin = new pg.Client({ connectionString: endpoint });
    const url = new URL(endpoint);
    url.pathname = "/" + name;
    const topic = "pma.segment.turn-binding-test",
      domain = "sandbox-domain-0001";
    let db, rt, projector, worker, repo, job, server, host, hostClient, receiver;
    const allowCreate = Promise.withResolvers();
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
      const projectionPool = await openStore(
        { ...paths(url.href), topic, partitions: 1 },
        { historyProjection: true },
      );
      projector = new SessionHistoryProjector({ pool: projectionPool, topic });
      for (const table of ["turns", "public.session_leases"])
        for (const statement of [
          "select * from " + table + " limit 0",
          "delete from " + table + " where false",
          table === "turns"
            ? "update turns set state=state where false"
            : "update public.session_leases set valid_until=valid_until where false",
        ])
          await expect(projector.store.pool.query(statement)).rejects.toMatchObject({
            code: "42501",
          });
      const missingAsset = randomUUID();
      await expect(
        projectionPool.query(
          "insert into messages(tenant_id,flow_id,role,content,attachment_refs) values($1,$2,'user','{}',$3)",
          [
            randomUUID(),
            randomUUID(),
            { [missingAsset]: { sha256: "0".repeat(64), byteLength: 10, mimeType: "image/png" } },
          ],
        ),
      ).rejects.toThrow("Unretained or mismatched attachment");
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
          max_concurrent_sessions: 2,
        })
        .execute();
      await registerTestWorker(db, workerId);
      worker = rt.worker({ workerId, bootId, capacity: 2, leaseDurationMs: 120000 });
      job = await worker.claimNext();
      const s = job.scope;
      expect(Object.hasOwn(s, "runId")).toBe(false);
      expect(s.turnId).toBe(job.id);
      const v1 = job.workspace_grant.environmentVersionId;
      expect(v1).toMatch(/^[0-9a-f-]{36}$/);
      const published = await db.transaction().execute((tx) =>
        environmentForImage(tx, {
          tenantId: s.tenantId,
          projectId,
          imageRevision: "binding-v2",
          id: randomUUID,
        }),
      );
      expect(published.row.environmentVersionNumber).toBe(2);
      const v2 = published.row.environmentVersionId;
      expect(v2).not.toBe(v1);
      const { rowCount: obsolete } = await rt.store.pool.query(
        "select from information_schema.columns where table_schema='pma_segments' and ((table_name='turns' and column_name in ('workspace_allocation_id','projection_tools')) or (table_name='messages' and column_name='run_id'))",
      );
      expect(obsolete).toBe(0);
      repo = new PostgresWorkspaceRuntimeStateRepository({
        independentGrants: true,
        database: db,
        instanceId: owner,
        sandboxDomainId: domain,
        ownerBaseUrl: "http://binding.test",
      });
      await repo.start();
      const reservation = {
        environmentVersionId: v1,
        activationId: allocation,
        computeSessionId: job.workspace_grant.computeSessionId,
        assignment: {
          tenantId: s.tenantId,
          projectId,
          workspaceId,
          supervisorId: workerId,
          sandboxId: workerId,
          bootId,
          sessionId,
          turnId: s.turnId,
          executionReference: createExecutionReference(s.writerId, s.turnId, s.fencingToken),
        },
        sandboxProfileKey: "standard",
        turnContextSha256: "a".repeat(64),
        executionContextSha256: "b".repeat(64),
        environmentSha256: "c".repeat(64),
      };
      await expect(
        repo.reserve({ ...reservation, computeSessionId: randomUUID() }),
      ).rejects.toMatchObject({ code: "ownership_lost" });
      await expect(
        repo.reserve({ ...reservation, environmentVersionId: v2 }),
      ).rejects.toMatchObject({ code: "ownership_lost" });
      const bindings = new PostgresSandboxBindings(
        db,
        domain,
        owner,
        "http://binding.test",
        async () => {},
        async () => {},
        true,
      );
      const snapshot = {
        assignment: {
          tenantId: s.tenantId,
          projectId,
          workspaceId,
          supervisorId: workerId,
          sandboxId: workerId,
          bootId,
          sessionId,
          turnId: s.turnId,
          executionReference: createExecutionReference(s.writerId, s.turnId, s.fencingToken),
        },
        physicalActivationId: allocation,
        allowedTools: ["bash"],
        turnContextSha256: "a".repeat(64),
        executionContextSha256: "b".repeat(64),
        sandboxProfileKey: "standard",
      };
      const binding = workspaceToolBindingId(s);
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
      const managerCreate = vi.fn(async (request) => {
        expect(request.requestId).toBe(binding);
        expect(request.environment.environmentVersionId).toBe(v1);
        await allowCreate.promise;
        await expect(
          repo.reserve({
            ...reservation,
            assignment: request.assignment,
            computeSessionId: request.computeSessionId,
            environmentVersionId: request.environment.environmentVersionId,
            turnContextSha256: request.turnContextSha256,
            executionContextSha256: request.executionContextSha256,
          }),
        ).resolves.toMatchObject({ status: "reserved" });
        // Emulate the positive provider observation; this exercises a real resource-owner registration without creating a VM.
        await rt.store.pool.query(
          "update public.workspace_runtimes set state='allocated',creation_spec=$2,idle_expires_at=now()-interval '1 second' where workspace_runtime_id=$1",
          [allocation, { retentionWindowMs: 1800000 }],
        );

        await bindings.register(binding, descriptor, snapshot);
        return { activationId: binding };
      });
      const coordinator = new ToolEnvironmentCoordinator({
        bindings: view,
        management: { create: managerCreate },
        registered: (scope, id, current) =>
          view.registered(scope, id, current, () => bindings.get(scope, id)),
      });
      const env = await grantedWorkspaceEnvironment(
        db,
        { scope: s, reply: { toolName: "bash" }, conversationId: 1 },
        binding,
      );
      expect(Object.hasOwn(env.assignment, "runId")).toBe(false);
      const { sessionId: session, turnId, executionReference, ...prefix } = env.assignment;
      expect(env.executionContextSha256).toBe(
        createHash("sha256")
          .update(
            JSON.stringify([
              { ...prefix, runId: turnId, sessionId: session, turnId, executionReference },
              binding,
            ]),
          )
          .digest("hex"),
      );
      const token = randomUUID() + randomUUID(),
        dispatchToken = randomUUID() + randomUUID();
      const renew = vi.fn((targets) => confirmElasticToolUse(db, [domain], targets));
      server = new SandboxControlServer({
        host: "127.0.0.1",
        port: 0,
        serviceToken: token,
        dispatchToken,
        broker: { checkHealth: async () => {}, close: async () => {} },
        confirmToolRetention: renew,
        workspaceGrant: (grant, bytes) => receiver.offer(grant, bytes),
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
      const failures = [];
      receiver = new GrantedWorkspaceExecution({
        original: (scope, key) => bindings.get(scope, key),
        environment: async (op, id) => {
          const selected = await grantedWorkspaceEnvironment(db, op, id);
          expect(selected.computeSessionId).toBe(reservation.computeSessionId);
          expect(selected.environment.environmentVersionId).toBe(v1);
          expect(selected.environment.versionNumber).toBe(1);
          return selected;
        },
        ensure: (scope, request, current, signal) =>
          coordinator.ensure(scope, request, current, signal),
        executor,
        failed: async (_op, error) => {
          failures.push(error);
        },
      });
      const peer = new ToolHostResourceClient({ baseUrl, token, dispatchToken });
      host = Fastify();
      host.addHook("onRequest", async (req, res) => {
        if (req.headers.authorization !== "Bearer " + dispatchToken) return res.code(401).send();
      });
      installWorkspaceToolAdmission(
        host,
        () => true,
        (grant) => peer.offerWorkspace(grant),
      );
      const hostUrl = await host.listen({ port: 0, host: "127.0.0.1" });
      hostClient = new ToolHostClient({
        baseUrl: hostUrl,
        token,
        dispatchToken,
        catalog: () => undefined,
      });
      projector.workspaceHost = (grant) => hostClient.offerWorkspace(grant);
      await projector.replayOffsets([{ partition: 0, low: 0n, high: 0n }]);
      expect(
        (
          await rt.store.pool.query(
            "select to_regclass('pma_segments.workspace_route_spans') as spans",
          )
        ).rows[0].spans,
      ).toBeNull();
      const input = await rt.inputs.selectAt(s, "start"),
        opId = randomUUID(),
        originalTopic = "pi-cloud.tool-replies.v4." + randomUUID();
      const commits = await nativeBashTrace(s, undefined, { requestId: input.id });
      let offset = 0n,
        granted = 0,
        original;
      for (const commit of commits) {
        const raw = nativeBashFact(s, commit, [], opId, originalTopic);
        const fact = decodeWorkspaceFact(Buffer.from(encodeWorkspaceFact(raw))).fact;
        const record = { topic, partition: 0, offset: offset++, fact };
        await projector.consume(
          record,
          () => true,
          async () => {
            granted++;
            return true;
          },
        );
        if (raw.workspaceOperations.length) {
          original = record;
          break;
        }
      }
      expect(original).toBeDefined();
      expect(granted).toBe(1);
      await vi.waitFor(
        () => {
          if (failures.length) throw failures[0];
          expect(managerCreate).toHaveBeenCalledTimes(1);
        },
        { timeout: 5000 },
      );

      for (const [url, path] of [
        [hostUrl, "/internal/v1/session/granted-workspace-tool"],
        [baseUrl, "/internal/v1/execution/granted-workspace-tool"],
      ]) {
        expect(
          (
            await fetch(new URL(path, url), {
              method: "POST",
              headers: { authorization: "Bearer " + token, "content-type": "application/json" },
              body: "{}",
            })
          ).status,
        ).toBe(401);
      }
      expect(submitTool).toHaveBeenCalledTimes(0);
      // A different Session's native record in this same partition can project
      // while the physical environment for the first operation is still held.
      const { sessionId: other } = await control.createSession(
        projectId,
        workspaceId,
        "other",
        "elastic",
      );
      await rt.store.register(account.tenantId, [other]);
      await rt.inputs.admit({
        tenant: s.tenantId,
        session: other,
        sender: account.ownerUserId,
        id: randomUUID(),
        source: "user",
        mode: "input",
        text: "hello",
      });
      const next = await worker.claimNext();
      expect(next.scope.sessionId).toBe(other);
      expect(next.workspace_grant.environmentVersionId).toBe(v2);
      const otherFact = decodeWorkspaceFact(
        Buffer.from(
          encodeWorkspaceFact(
            nativeBashFact(next.scope, commits[0], [], randomUUID(), originalTopic),
          ),
        ),
      ).fact;
      expect(
        await projector.consume(
          { topic, partition: 0, offset: offset++, fact: otherFact },
          () => true,
          () => {
            throw Error("Unexpected dispatch");
          },
        ),
      ).toBe(true);
      expect(
        (
          await rt.store.pool.query("select count(*)::int as n from messages where flow_id=$1", [
            next.flow_id,
          ])
        ).rows[0].n,
      ).toBeGreaterThan(0);
      await next.release();
      await projector.consume(
        original,
        () => true,
        () => {
          throw Error("A replay obtained another dispatch");
        },
      );
      if (late) {
        await rt.store.pool.query(
          "update public.session_leases set valid_until=clock_timestamp() where lease_id=$1",
          [s.writerId],
        );
        const seal = (await rt.leases.expired()).find((item) => item.scope.writerId === s.writerId);
        expect(seal).toBeDefined();
        const record = { topic, partition: 0, offset: offset++, fact: seal };
        await projector.consume(
          record,
          () => true,
          () => {
            throw Error("Seal dispatched a tool");
          },
        );
        await observeFixtureSeal(rt.store.db, record);
        await job.release();
        job = await worker.claimNext();
        expect(job.scope.turnId).toBe(s.turnId);
        expect(job.scope.fencingToken).toBeGreaterThan(s.fencingToken);
        const old = await grantedWorkspaceEnvironment(
          db,
          { scope: s, conversationId: 1, reply: { toolName: "bash" } },
          binding,
        );
        expect(old.environment.environmentVersionId).toBe(v1);
      }
      allowCreate.resolve();
      await vi.waitFor(() => expect(submitTool).toHaveBeenCalledTimes(1), { timeout: 10000 });
      expect(failures).toEqual([]);
      expect(submitTool.mock.calls[0][1].operationId).toBe(opId);
      const [resolved, concurrent] = await Promise.all([
        coordinator.ensure(s, env, () => true),
        coordinator.ensure(s, env, () => true),
      ]);
      expect(resolved.bindingId).toBe(binding);
      expect(concurrent.bindingId).toBe(binding);
      expect(managerCreate).toHaveBeenCalledTimes(1);

      const row = await bindings.get(s, binding);
      expect(row.piSessionId).toBe(sessionId);
      expect(row.snapshot.toolDrivenRetention).toBe(true);
      const [adopted] = await bindings.adopt(allocation);
      expect(adopted.bindingId).toBe(binding);
      expect(adopted.closed).toBe(false);
      if (late) {
        await bindings.closeWriter(s);
        expect((await bindings.get(s, binding)).dispatchClosed).toBe(false);
        await bindings.closeBinding(binding, snapshot.assignment);
        expect((await bindings.get(s, binding)).dispatchClosed).toBe(true);
        expect(submitTool).toHaveBeenCalledTimes(1);
        return;
      }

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
      expect(submitTool).toHaveBeenCalledTimes(3);
      await bindings.register(randomUUID(), {}, snapshot);

      await expect(
        db
          .insertInto("sandbox_tool_bindings")
          .values({
            binding_id: randomUUID(),
            tenant_id: s.tenantId,
            run_id: s.turnId,
            writer_id: s.writerId,
            sandbox_domain_id: domain,
            owner_instance_id: owner,
            descriptor: {},
            snapshot: { ...snapshot, physicalActivationId: randomUUID() },
          })
          .execute(),
      ).rejects.toThrow("Physical allocation does not belong");
      await bindings.closeBinding(binding, snapshot.assignment);
      expect((await bindings.adopt(allocation)).some((r) => r.bindingId === binding)).toBe(false);
      expect((await bindings.get(s, binding))?.dispatchClosed).toBe(true);
      await repo.closeAllocation(allocation, "workspace");
      await expect(prepare().submit(resolved, call(), position)).rejects.toMatchObject({
        code: "execution_not_started",
      });
      expect(submitTool).toHaveBeenCalledTimes(3);
      await bindings.releaseAfterPhysicalAbsence(allocation);
      expect(await bindings.get(s, binding)).toBeUndefined();
      const replacement = randomUUID();
      // Physical absence has been confirmed by the fixture provider.
      await repo.setWorkspaceRuntimeState(allocation, "released");
      const fresh = await repo.reserve({ ...reservation, activationId: replacement });
      expect(fresh.status).toBe("reserved");
      await bindings.register(binding, descriptor, {
        ...snapshot,
        physicalActivationId: replacement,
      });
      expect((await bindings.get(s, binding)).snapshot.physicalActivationId).toBe(replacement);
      const grants = [];
      const observed = new FixedGuestToolExecutor(
        { submitTool },
        {
          issue: async (grant) => {
            grants.push(grant);
            return {};
          },
        },
        { admit: async () => true },
        "logical",
      );
      await observed.submit(resolved, call(), position);
      const priorInstance = grants[0].context.workspaceObservation.instance;
      await observed.submit(resolved, call(), position, () => true, priorInstance);
      const replacementBinding = await bindings.get(s, binding);
      await observed.submit(replacementBinding, call(), position, () => true, priorInstance);
      expect(grants.map((g) => g.context.workspaceObservation.changed)).toEqual([
        false,
        false,
        true,
      ]);
      expect(grants[2].context.workspaceObservation.instance).not.toBe(priorInstance);
      expect(JSON.stringify(grants[2].context)).not.toContain(replacement);
      // Finish on accepted history; the next claim in the original Session must
      // select the active version, even though the previous Turn retained V1.
      for (const commit of commits.filter((c) => c.seq > original.fact.commit.seq)) {
        const raw = nativeBashFact(s, commit, [], opId, originalTopic);
        const record = {
          topic,
          partition: 0,
          offset: offset++,
          fact: decodeWorkspaceFact(Buffer.from(encodeWorkspaceFact(raw))).fact,
        };
        await projector.consume(
          record,
          () => true,
          () => {
            throw Error("A settled workspace tool cannot be replayed");
          },
        );
      }
      const end = {
        topic,
        partition: 0,
        offset: offset++,
        fact: {
          scope: s,
          kind: "work_finished",
          factId: randomUUID(),
          agentId: "root",
          occurredAt: new Date().toISOString(),
          nativeSequence: commits.at(-1).seq,
          baseSequence: 0,
          terminal: { type: "turn.completed", payload: { stopReason: "stop" } },
        },
      };
      await projector.consume(
        end,
        () => true,
        () => {
          throw Error("Unexpected terminal dispatch");
        },
      );
      await observeFixtureSeal(rt.store.db, end);
      await job.release();
      await rt.inputs.admit({
        tenant: s.tenantId,
        session: sessionId,
        sender: account.ownerUserId,
        id: randomUUID(),
        source: "user",
        mode: "input",
        text: "next",
      });
      job = await worker.claimNext();
      expect(job.scope.sessionId).toBe(sessionId);
      expect(job.workspace_grant.environmentVersionId).toBe(v2);
      const replacementEnv = await grantedWorkspaceEnvironment(
        db,
        { scope: job.scope, reply: { toolName: "bash" }, conversationId: 1 },
        workspaceToolBindingId(job.scope),
      );
      expect(replacementEnv.environment.versionNumber).toBe(2);
      // A fault changes the writer, not the frozen version of this second Turn.
      const interrupted = job.scope,
        anotherVersion = await db.transaction().execute((tx) =>
          environmentForImage(tx, {
            tenantId: s.tenantId,
            projectId,
            imageRevision: "binding-v3",
            id: randomUUID,
          }),
        );
      expect(anotherVersion.row.environmentVersionNumber).toBe(3);
      await rt.store.pool.query(
        "update public.session_leases set valid_until=clock_timestamp() where lease_id=$1",
        [interrupted.writerId],
      );
      const fault = (await rt.leases.expired()).find(
        (f) => f.scope.writerId === interrupted.writerId,
      );
      expect(fault).toBeDefined();
      const faultRecord = { fact: fault, topic, partition: 0, offset: offset++ };
      expect(
        await projector.consume(
          faultRecord,
          () => true,
          () => {
            throw Error("Seal dispatched a tool");
          },
        ),
      ).toBe(true);
      expect(
        (await rt.store.pool.query("select state from turns where id=$1", [interrupted.turnId]))
          .rows[0].state,
      ).toBe("running");
      await observeFixtureSeal(rt.store.db, faultRecord);
      await job.release();
      job = await worker.claimNext();
      expect(job.scope.turnId).toBe(interrupted.turnId);
      // The old Worker's prepare can arrive after the replacement claims.
      const oldEnvironment = await grantedWorkspaceEnvironment(
        db,
        { scope: interrupted, reply: { toolName: "bash" }, conversationId: 1 },
        workspaceToolBindingId(interrupted),
      );
      expect(oldEnvironment.environment.environmentVersionId).toBe(v2);
      expect(oldEnvironment.assignment.executionReference).toBe(
        createExecutionReference(
          interrupted.writerId,
          interrupted.turnId,
          interrupted.fencingToken,
        ),
      );
      expect(Object.hasOwn(job.scope, "runId")).toBe(false);
      expect(job.scope.writerId).not.toBe(interrupted.writerId);
      expect(job.workspace_grant.environmentVersionId).toBe(v2);
      expect(
        (
          await grantedWorkspaceEnvironment(
            db,
            { scope: job.scope, reply: { toolName: "bash" }, conversationId: 1 },
            workspaceToolBindingId(job.scope),
          )
        ).environment.environmentVersionId,
      ).toBe(v2);
    } finally {
      allowCreate.resolve();
      await hostClient?.close();
      await host?.close();
      await receiver?.close();
      await server?.close();
      await job?.release();
      await worker?.close();
      await repo?.close();
      await projector?.store.db.destroy();
      await rt?.store.db.destroy();
      await db?.destroy();
      await admin.query("drop database if exists " + name + " with (force)");
      await admin.end();
    }
  },
  120000,
);
