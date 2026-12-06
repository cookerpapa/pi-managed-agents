import { browserPosition } from "./check-stop-position.mjs";
import { installPositionTestMetadata } from "./flow-paging-fixture.mjs";
import { collectAfterGrace } from "./fork-gc-fixture.mjs";
import { openPageApi } from "./flow-page-api.mjs";
// Acceptance through the public Session client, an RF3 projector, and two Worker processes.
import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import Fastify from "fastify";
import { PiCloudApi } from "../../../packages/web-ui/src/api.ts";
import { ControlPlaneStore } from "../../../packages/control-plane/src/control-plane-store.ts";

export async function verifyTurnSettings({ rt, pool, db, tenant, token, until, newWorker }) {
  const t = tenant.tenantId,
    user = tenant.ownerUserId,
    store = new ControlPlaneStore({ database: db, ...tenant });
  const first = await store.createProject({ name: "first", source: { kind: "empty" } });
  const second = await store.createProject({ name: "second", source: { kind: "empty" } });
  const machineId = randomUUID(),
    instanceId = randomUUID(),
    baseUrl = "http://settings-" + instanceId + ":4000";
  const ws = await db
    .updateTable("workspaces")
    .set({ workspace_kind: "development_environment" })
    .where("tenant_id", "=", t)
    .where("id", "=", second.workspaceId)
    .returning("sandbox_domain_id")
    .executeTakeFirstOrThrow();
  await db
    .insertInto("sandbox_control_instances")
    .values({
      instance_id: instanceId,
      sandbox_domain_id: ws.sandbox_domain_id,
      owner_base_url: baseUrl,
      state: "ready",
      lease_expires_at: new Date(Date.now() + 120000),
      last_heartbeat_at: new Date(),
    })
    .execute();
  await db
    .insertInto("development_environments")
    .values({
      id: machineId,
      tenant_id: t,
      owner_user_id: user,
      project_id: second.projectId,
      workspace_id: second.workspaceId,
      sandbox_domain_id: ws.sandbox_domain_id,
      environment_version_id: second.environment.environmentVersionId,
      owner_instance_id: instanceId,
      owner_base_url: baseUrl,
      runtime_id: "fixture-" + machineId,
      runtime_name: "fixture-" + machineId,
      state: "ready",
      idempotency_key: machineId,
      request_sha256: "a".repeat(64),
      profile_key: "starter",
      cpu_count: 1,
      memory_mib: 2048,
      system_disk_gib: 8,
    })
    .execute();
  const { sessionId: s } = await store.createSession(
    first.projectId,
    first.workspaceId,
    "Navigation source",
    "elastic",
    { ownerUserId: user },
  );
  await rt.store.register(t, [s]);
  await rt.inputs.settings.rebind({ tenant: t, session: s, sender: user }, "initialize-directory", {
    workspaceId: first.workspaceId,
    workingDirectory: "/workspace/game",
  });
  const schema = (await pool.query("select current_schema() as name")).rows[0].name,
    web = schema + "_web";
  await pool.query("create schema " + web);
  await installPositionTestMetadata(pool, web);
  const base = process.env.PI_CLOUD_POSTGRES_INTEGRATION_URL,
    readUrl = new URL(base);
  readUrl.searchParams.set("options", "-c search_path=" + web + "," + schema + ",public");
  let historyServer;

  const app = Fastify();
  rt.installInputApi(app, async (req, id) =>
    id === s && req.headers.authorization === "Bearer " + token
      ? { tenant: t, sender: user }
      : null,
  );
  const origin = await app.listen({ host: "127.0.0.1", port: 0 }),
    api = new PiCloudApi((path, opts) => fetch(new URL(path, origin), opts), token);
  const pickA = {
    provider: "openai-codex",
    modelId: "gpt-6-astra",
    thinkingLevel: "medium",
    fastMode: true,
  };
  const pickB = {
    provider: "deepseek",
    modelId: "deepseek-v4-flash",
    thinkingLevel: "high",
    fastMode: false,
  };
  const read = async (id) =>
    (
      await pool.query(
        "select id,state,model_snapshot m,workspace_grant g from turns where id=$1",
        [id],
      )
    ).rows[0];
  const submit = (text, key) => api.acceptTurn(s, text, key);
  const where = async (id, state) => until(async () => (await read(id))?.state === state);
  try {
    const rels = (
      await pool.query(
        "select c.relname,c.relkind from pg_class c join pg_namespace n on n.oid=c.relnamespace where n.nspname=current_schema() and c.relname in ('turns','runs')",
      )
    ).rows;
    assert.deepEqual(Object.fromEntries(rels.map((row) => [row.relname, row.relkind])), {
      turns: "r",
    });
    await api.updateSessionModel(s, pickA);
    const initial = await submit("start A", "turn:" + randomUUID());
    assert(initial.turnId);
    const beforeClaim = await read(initial.turnId);
    assert.equal(beforeClaim.state, "queued");
    assert.equal(beforeClaim.m.modelId, pickA.modelId);
    assert.equal(beforeClaim.g.cwd, "/workspace/game");
    await api.updateSessionModel(s, pickB);
    await assert.rejects(
      api.rebindConversationWorkspace(
        s,
        second.workspaceId,
        "turn:" + randomUUID(),
        "/workspace/other",
      ),
      (e) => e.status === 409,
    );
    const old = await newWorker();
    const owner = (await old.ask({ op: "claimed" })).scope;
    const t17 = owner.turnId;
    assert.equal(t17, initial.turnId);
    const active = await read(t17);
    assert.equal(active.m.modelId, pickA.modelId);
    assert(active.m.runtime.catalogRevision);
    assert.equal(active.m.serviceTier, "fast");
    assert.equal(active.g.cwd, "/workspace/game");
    assert.equal(active.g.computeSessionId, first.workspaceId);
    await assert.rejects(
      api.rebindConversationWorkspace(
        s,
        second.workspaceId,
        "turn:" + randomUUID(),
        "/workspace/other",
      ),
      (e) => e.status === 409,
    );
    const started = await old.ask({ op: "execute", hold: true });
    assert.equal(started.modelId, pickA.modelId);
    assert.equal(started.cwd, active.g.cwd);
    await api.updateSessionModel(s, pickB);
    assert.equal((await api.getSessionModel(s)).modelId, pickB.modelId);
    assert.deepEqual((await read(t17)).m, active.m);
    await assert.rejects(
      pool.query("update turns set workspace_grant=null where id=$1", [t17]),
      /immutable/,
    );
    await assert.rejects(
      pool.query("update turns set model_snapshot='{}'::jsonb where id=$1", [t17]),
      /immutable/,
    );
    await assert.rejects(
      api.rebindConversationWorkspace(
        s,
        second.workspaceId,
        "turn:" + randomUUID(),
        "/workspace/other",
      ),
      (e) => e.status === 409,
    );
    await until(
      async () =>
        (
          await pool.query(
            "select 1 from messages m join turns target on target.id=$1 and target.tenant_id=m.tenant_id and target.flow_id=m.flow_id where m.source_offset<=coalesce(target.output_seal_offset,9223372036854775807) and m.source_offset>coalesce((select max(p.output_seal_offset) from turns p where p.tenant_id=target.tenant_id and p.flow_id=target.flow_id and p.mailbox_position<target.mailbox_position),-1) and source_writer_id is not null",
            [t17],
          )
        ).rowCount,
    );
    await old.kill();
    await where(t17, "queued");
    const replacement = await newWorker();
    const handoff = (await replacement.ask({ op: "claimed" })).scope;
    assert.equal(handoff.turnId, t17);
    assert(handoff.fencingToken > owner.fencingToken);
    const resumed = await replacement.ask({ op: "execute" });
    assert(resumed.resumed);
    assert.equal(resumed.historyLoad.path, "recovery");
    assert.equal(resumed.modelId, pickA.modelId);
    assert.equal(resumed.cwd, "/workspace/game");
    assert(resumed.systemPrompt.includes("on the Workspace volume at /workspace"));
    await where(t17, "completed");
    historyServer = await openPageApi(
      base,
      readUrl.href,
      true,
      undefined,
      undefined,
      false,
      schema,
    );
    const historyApi = new PiCloudApi(
      (path, opts) => fetch(new URL(path, historyServer.origin), opts),
      tenant.credential.token,
    );
    const detail = await historyApi.getConversation(s);
    const answerPosition = detail.turns
      .flatMap((turn) => turn.transcript?.items ?? [])
      .findLast((item) => item.kind === "text")?.historyCursor;
    assert(answerPosition, "The completed assistant answer must have a Fork position");
    const branch = (
      await historyApi.forkAtPosition(s, answerPosition, "Peer", "fork:" + randomUUID())
    ).session.sessionId;
    assert.equal((await rt.inputs.settings.model(t, branch)).modelId, pickB.modelId);
    await assert.rejects(
      rt.inputs.settings.rebind({ tenant: t, session: s, sender: randomUUID() }, "other-user", {
        workspaceId: second.workspaceId,
        workingDirectory: "/home/user/server",
      }),
      (e) => e.code === "not_found",
    );
    const key = "turn:" + randomUUID();
    const rebinding = await api.rebindConversationWorkspace(
      s,
      second.workspaceId,
      key,
      "/home/user/server",
    );
    assert.equal(rebinding.workspaceId, second.workspaceId);
    const branchWorkspace = (
      await pool.query("select desired_workspace from sessions where id=$1", [branch])
    ).rows[0].desired_workspace;
    const { environmentVersionId, ...logicalGrant } = active.g;
    assert(environmentVersionId);
    assert.deepEqual(branchWorkspace, logicalGrant);
    await submit("continue on B", "turn:" + randomUUID());
    await replacement.ask({ op: "release" });
    const t18 = (await replacement.ask({ op: "claimed" })).scope.turnId;
    assert.notEqual(t17, t18);
    assert(
      (await api.rebindConversationWorkspace(s, second.workspaceId, key, "/home/user/server"))
        .replayed,
    );
    const nextTurn = await read(t18);
    assert.equal(nextTurn.m.provider, pickB.provider);
    assert.equal(nextTurn.m.modelId, pickB.modelId);
    assert.equal(nextTurn.m.thinkingLevel, "high");
    assert.equal(nextTurn.m.serviceTier, null);
    assert.notEqual(nextTurn.m.credentialBindingId, active.m.credentialBindingId);
    assert.equal(nextTurn.g.computeSessionId, machineId);
    assert.equal(nextTurn.g.cwd, "/home/user/server");
    assert.deepEqual((await read(t17)).g, active.g);
    const answer = await replacement.ask({ op: "execute" });
    assert.equal(answer.modelId, pickB.modelId);
    assert.equal(answer.cwd, "/home/user/server");
    assert(answer.systemPrompt.includes("Current working directory: /home/user/server"));
    assert(answer.systemPrompt.includes("Workspace changed"));
    assert(
      answer.systemPrompt.includes(
        "keeps its system disk when its original sandbox is paused and resumed",
      ),
    );
    await where(t18, "completed");
    for (const [id, model] of [
      [t17, pickA],
      [t18, pickB],
    ]) {
      const { rows } = await pool.query(
        "select content::jsonb#>>'{model,0,model}' model,content::jsonb#>>'{model,0,provider}' provider from messages m join turns target on target.id=$1 and target.tenant_id=m.tenant_id and target.flow_id=m.flow_id where m.source_offset<=coalesce(target.output_seal_offset,9223372036854775807) and m.source_offset>coalesce((select max(p.output_seal_offset) from turns p where p.tenant_id=target.tenant_id and p.flow_id=target.flow_id and p.mailbox_position<target.mailbox_position),-1) and role='assistant'",
        [id],
      );
      assert(
        rows.length &&
          rows.every((r) => r.model === model.modelId && r.provider === model.provider),
      );
    }
    // Late mail already accepted into a closing Turn becomes an independently
    // scheduled successor using the Session's latest selection.
    await replacement.ask({ op: "release" });
    await submit("last boundary", "turn:" + randomUUID());
    const held = (await replacement.ask({ op: "claimed" })).scope;
    const t19 = held.turnId;
    await api.updateSessionModel(s, pickA);
    const child = await rt.store.delegate(
      t,
      s,
      null,
      randomUUID(),
      "inspect",
      "Check files",
      pickB.modelId,
      { run: t19, writer: held.writerId },
      { tools: ["read"] },
    );
    const other = await newWorker();
    assert.equal((await other.ask({ op: "claimed" })).scope.sessionId, child);
    const childSettings = (
      await pool.query(
        "select model_snapshot m,workspace_grant g from turns where flow_id=(select flow_id from sessions where id=$1)",
        [child],
      )
    ).rows[0];
    assert.equal(childSettings.m.modelId, pickB.modelId);
    assert.deepEqual(childSettings.g.tools, ["read"]);
    assert.equal(childSettings.g.computeSessionId, machineId);

    const childAnswer = await other.ask({ op: "execute" });
    assert.equal(childAnswer.modelId, pickB.modelId);
    await where(childAnswer.turnId, "completed");
    assert.equal(
      (await replacement.ask({ op: "execute", holdBeforeFinish: true })).kind,
      "native-idle",
    );
    const follow = await api.acceptTurn(
      s,
      "late input",
      "turn:" + randomUUID(),
      undefined,
      undefined,
      "follow_up",
    );
    const closed = await replacement.ask({ op: "finish-turn" });
    assert.equal(closed.modelId, pickB.modelId);
    await where(t19, "completed");
    await replacement.ask({ op: "release" });
    const receiving = (await replacement.ask({ op: "claimed" })).scope;
    const carried = (
      await pool.query("select turn_id from user_or_agent_messages where id=$1", [follow.inputId])
    ).rows[0].turn_id;
    assert.equal(carried, receiving.turnId);
    assert.notEqual(carried, t19);
    assert.equal((await read(carried)).m.modelId, pickA.modelId);
    assert.deepEqual((await read(carried)).g, nextTurn.g);

    const carriedAnswer = await replacement.ask({ op: "execute" });
    assert.equal(carriedAnswer.modelId, pickA.modelId);
    assert.equal(carriedAnswer.historyLoad.path, "warm");
    assert.equal(carriedAnswer.historyLoad.pgEntryBytes, 0);
    await where(carried, "completed");
    await replacement.ask({ op: "release" });
    await submit("hold for Stop", "turn:" + randomUUID());
    const interrupted = (await replacement.ask({ op: "claimed" })).scope.turnId;
    await replacement.ask({ op: "execute", hold: true, abortable: true });
    const queued = await rt.inputs.admit({
      tenant: t,
      session: s,
      sender: child,
      id: randomUUID(),
      source: "agent",
      mode: "follow_up",
      text: "two payment tests failed",
    });
    const [stopped] = await Promise.all([
      replacement.receive(),
      api.stopSession(s, await browserPosition(api, s)),
    ]);
    assert.equal(stopped.kind, "finished");
    assert.equal(stopped.terminalState, "turn.cancelled");
    await where(interrupted, "cancelled");
    assert.equal(
      (await pool.query("select state from user_or_agent_messages where id=$1", [queued.id]))
        .rows[0].state,
      "pending",
    );
    assert.equal(
      (await pool.query("select from deliverable_session_mail where id=$1", [queued.id])).rowCount,
      0,
    );
    await replacement.ask({ op: "release" });
    await submit("continue payment tests", "turn:" + randomUUID());
    const continued = (await replacement.ask({ op: "claimed" })).scope.turnId;
    const done = await replacement.ask({ op: "execute", captureInputs: true });
    const inputs = done.history.filter(
      (m) => m.includes("two payment tests failed") || m === "continue payment tests",
    );
    assert.deepEqual(inputs, [
      "continue payment tests",
      "[From Agent " + child + "]\ntwo payment tests failed",
    ]);
    await where(continued, "completed");

    await replacement.ask({ op: "release" });
    await api.rebindConversationWorkspace(
      s,
      second.workspaceId,
      "turn:" + randomUUID(),
      "/opt/backend",
    );
    const moved = await submit("continue in the other directory", "turn:" + randomUUID());
    assert.equal((await replacement.ask({ op: "claimed" })).scope.turnId, moved.turnId);
    const movedAnswer = await replacement.ask({ op: "execute" });
    assert.equal(movedAnswer.cwd, "/opt/backend");
    assert(
      movedAnswer.systemPrompt.includes(
        "Working directory changed from /home/user/server to /opt/backend",
      ),
    );
    assert(!movedAnswer.systemPrompt.includes("Workspace changed."));
    await where(moved.turnId, "completed");

    await replacement.ask({ op: "release" });
    await api.rebindConversationWorkspace(
      s,
      first.workspaceId,
      "turn:" + randomUUID(),
      "/workspace/game",
    );
    const elastic = await submit("continue on the elastic workspace", "turn:" + randomUUID());
    assert.equal((await replacement.ask({ op: "claimed" })).scope.turnId, elastic.turnId);
    const elasticAnswer = await replacement.ask({ op: "execute" });
    assert.equal(elasticAnswer.cwd, "/workspace/game");
    assert(elasticAnswer.systemPrompt.includes("Workspace changed."));
    assert(elasticAnswer.systemPrompt.includes("on the Workspace volume at /workspace"));
    await where(elastic.turnId, "completed");

    const inheritedPage = async () =>
      (await historyApi.getConversationTree(branch, "focus")).branches[0].entries;
    const beforeDelete = await inheritedPage();
    assert.deepEqual(
      beforeDelete.map((e) => e.text),
      ["start A"],
    );
    await historyApi.deleteConversation(s);
    await collectAfterGrace(rt.store, t);
    assert.equal(
      (
        await pool.query("select count(*)::int n from user_or_agent_messages where session_id=$1", [
          s,
        ])
      ).rows[0].n,
      0,
    );
    assert.deepEqual(await inheritedPage(), beforeDelete);
    await historyApi.deleteConversation(branch);
    await collectAfterGrace(rt.store, t);
    assert.equal(
      (
        await pool.query(
          "select count(*)::int n from messages where tenant_id=$1 and flow_id=$2 and input_display is not null",
          [t, s],
        )
      ).rows[0].n,
      0,
    );
  } finally {
    await historyServer?.close();
    await app.close();
    await pool.query("drop schema if exists " + web + " cascade");
  }
}
