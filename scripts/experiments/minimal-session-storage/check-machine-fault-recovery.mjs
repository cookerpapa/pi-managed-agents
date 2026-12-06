import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { grantedWorkspaceToolFailure } from "../../../packages/sandbox-control/src/granted-workspace-environment.ts";

export async function checkMachineFaultRecovery({
  api,
  identity,
  project,
  db,
  pool,
  peer,
  fake,
  startWorker,
  until,
  claimedInput,
  browser,
  handoff,
}) {
  const tenant = identity.tenantId;
  const dedicated = await api.createProject("Dedicated fault fixture");
  const machine = randomUUID(),
    instance = randomUUID();
  const baseUrl = "http://fixture.invalid";
  const workspace = await db
    .updateTable("workspaces")
    .set({ workspace_kind: "development_environment" })
    .where("id", "=", dedicated.workspaceId)
    .returning("sandbox_domain_id")
    .executeTakeFirstOrThrow();
  await db
    .insertInto("sandbox_control_instances")
    .values({
      instance_id: instance,
      sandbox_domain_id: workspace.sandbox_domain_id,
      owner_base_url: baseUrl,
      state: "ready",
      lease_expires_at: new Date(Date.now() + 600000),
      last_heartbeat_at: new Date(),
    })
    .execute();
  const { allocation_id: allocation } = await db
    .insertInto("development_environments")
    .values({
      id: machine,
      tenant_id: tenant,
      owner_user_id: identity.ownerUserId,
      project_id: dedicated.projectId,
      workspace_id: dedicated.workspaceId,
      sandbox_domain_id: workspace.sandbox_domain_id,
      environment_version_id: dedicated.environment.environmentVersionId,
      owner_instance_id: instance,
      owner_base_url: baseUrl,
      runtime_id: "fixture-" + machine,
      runtime_name: "fixture-" + machine,
      state: "ready",
      desired_state: "running",
      idempotency_key: machine,
      request_sha256: "a".repeat(64),
      profile_key: "starter",
      cpu_count: 1,
      memory_mib: 2048,
      system_disk_gib: 8,
    })
    .returning("allocation_id")
    .executeTakeFirstOrThrow();
  const cwd = "/home/user/project";
  const create = (name) =>
    api.createSession(
      dedicated.projectId,
      dedicated.workspaceId,
      name,
      "development_environment",
      "starter",
      cwd,
    );
  const { sessionId } = await create("Active dedicated Session");
  const { sessionId: queued } = await create("Queued dedicated Session");
  const first = await startWorker(0);
  const active = await claimedInput(
    sessionId,
    fake.prompt("machine_tool", { kind: "guest", rounds: 1 }),
    randomUUID(),
  );
  const grant = await until("already dispatched machine tool", () =>
    peer.grants.find((g) => g.operation.scope.turnId === active.turnId),
  );
  const unsent = await claimedInput(queued, fake.prompt("queued_machine_mail"), randomUUID());
  const modelRequests = fake.metrics().diagnostics.requests;
  const transient = {
    code: "tool_handoff_unconfirmed",
    effect: "unknown",
    message: "Tool delivery is unconfirmed",
  };
  await pool.query("update public.development_environments set state='reconciling' where id=$1", [
    machine,
  ]);
  assert.deepEqual(await grantedWorkspaceToolFailure(db, grant.operation, transient), transient);
  await pool.query(
    "update public.development_environments set state='failed',failure_code='development_machine_faulted' where id=$1",
    [machine],
  );
  const rejected = await grantedWorkspaceToolFailure(db, grant.operation, {
    ...transient,
    effect: "not_started",
  });
  assert.equal(rejected.code, "development_machine_faulted");
  assert.equal(rejected.effect, "not_started");
  const failure = await grantedWorkspaceToolFailure(db, grant.operation, transient);
  assert.equal(failure.code, "development_machine_faulted");
  assert.equal(failure.effect, "unknown");
  await peer.fail(grant, failure);
  if (handoff) {
    await until("machine fault after durable tool result", () => {
      try {
        return JSON.parse(handoff.held(first)).terminal === "turn.failed";
      } catch {
        return false;
      }
    });
    await handoff.kill(first);
    await startWorker(1);
  }
  const settled = await until("failed machine Turn observed", async () => {
    const {
      rows: [row],
    } = await pool.query(
      "select state from pma_segments.turns where id=$1 and output_sealed_at is not null",
      [active.turnId],
    );
    return row;
  });
  assert.equal(settled.state, "failed");
  assert.equal(fake.metrics().diagnostics.requests, modelRequests);
  const { rows: history } = await pool.query(
    `select role,content::jsonb#>>'{model,0,details,effect}' effect from pma_segments.messages
    where flow_id=$1 and (content::jsonb#>>'{model,0,details,code}'='development_machine_faulted'
      or content::jsonb#>>'{terminal,payload,code}'='development_machine_faulted') order by source_offset`,
    [sessionId],
  );
  assert.deepEqual(history, [
    { role: "toolResult", effect: "unknown" },
    { role: "pma.writer-seal", effect: null },
  ]);
  const session = (await api.getConversation(sessionId)).session;
  assert.equal(session.developmentMachineFaulted, true);
  assert.equal(session.workingDirectory, cwd);
  assert.equal(session.developmentEnvironmentId, machine);
  await assert.rejects(
    api.acceptTurn(sessionId, "Retry before choosing", randomUUID()),
    (error) => error.status === 409,
  );
  const {
    rows: [unclaimed],
  } = await pool.query("select state,started_at from pma_segments.turns where id=$1", [
    unsent.turnId,
  ]);
  assert.deepEqual(unclaimed, { state: "queued", started_at: null });

  const mail = randomUUID();
  await pool.query(
    `insert into pma_segments.user_or_agent_messages(tenant_id,session_id,id,sender_id,source,mode,request_key,body,fingerprint)
    values($1,$2,$3,$2,'agent','follow_up',$3::uuid::text,$4,'test')`,
    [tenant, sessionId, mail, fake.prompt("after_machine_rebind")],
  );
  assert.equal(
    (
      await pool.query("select from pma_segments.open_next_session_turn($1,$2)", [
        tenant,
        sessionId,
      ])
    ).rowCount,
    0,
  );
  if (browser) await browser.reselect(sessionId, null);
  else
    await api.rebindConversationWorkspace(
      sessionId,
      project.workspaceId,
      randomUUID(),
      "/workspace/recovered",
    );
  await api.rebindConversationWorkspace(
    queued,
    project.workspaceId,
    randomUUID(),
    "/workspace/recovered",
  );
  await until("waiting and unstarted mail run on rebound Workspace", async () => {
    const {
      rows: [row],
    } = await pool.query(
      `select count(*)::int completed from pma_segments.turns
      where flow_id=any($1::uuid[]) and state='completed' and workspace_grant->>'workspaceId'=$2`,
      [[sessionId, queued], project.workspaceId],
    );
    return row.completed === 2;
  });
  const {
    rows: [retired],
  } = await pool.query("select state,started_at from pma_segments.turns where id=$1", [
    unsent.turnId,
  ]);
  assert.deepEqual(retired, { state: "cancelled", started_at: null });
  const {
    rows: [original],
  } = await pool.query(
    "select allocation_id,state from public.development_environments where id=$1",
    [machine],
  );
  assert.deepEqual(original, { allocation_id: allocation, state: "failed" });
  assert.equal((await api.getConversation(sessionId)).session.developmentMachineFaulted, undefined);
  console.log(
    JSON.stringify({
      machineFaultRecovery: true,
      handoff: !!handoff,
      browser: !!browser,
      unknownEffectPreserved: true,
      queuedTurnRebound: true,
      allocationRetained: true,
    }),
  );
}
