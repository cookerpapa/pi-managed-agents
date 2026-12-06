import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { WorkspaceBrowserService } from "../../../packages/control-plane/src/workspace-browser-service.ts";
import { grantedWorkspaceEnvironment } from "../../../packages/sandbox-control/src/granted-workspace-environment.ts";

export async function checkServingWorkspaceOwnership({
  api,
  db,
  peer,
  pool,
  identity,
  session,
  project,
  fake,
  startWorker,
  claimedInput,
  until,
}) {
  const other = await api.createProject("Next workspace"),
    cwd = "/workspace/next";
  const query = async (sql, args) => (await pool.query(sql, args)).rows;
  const domain = (
    await query("select sandbox_domain_id from public.workspaces where id=$1", [other.workspaceId])
  )[0].sandbox_domain_id;
  const publish = (revision) =>
    query("select pma_segments.publish_managed_environment($1,$2)", [domain, revision]);
  const settled = (id) =>
    until(
      "Turn completed",
      async () =>
        (
          await query(
            "select from pma_segments.turns where id=$1 and state='completed' and output_sealed_at is not null",
            [id],
          )
        ).length,
    );
  await publish("ownership-v1");
  const initial = await claimedInput(session, fake.prompt("workspace-anchor"), randomUUID());
  await assert.rejects(
    api.rebindConversationWorkspace(session, other.workspaceId, randomUUID(), cwd),
    (e) => e.status === 409,
  );
  await startWorker(0);
  await settled(initial.turnId);
  const original = await api.getConversation(session);
  const anchor = original.turns
    .flatMap((t) => t.transcript?.items ?? [])
    .find((i) => i.kind === "text" && i.text.includes("PMA_DONE workspace-anchor")).historyCursor;
  await api.rebindConversationWorkspace(session, other.workspaceId, randomUUID(), cwd);
  const key = randomUUID(),
    first = await api.forkAtPosition(session, anchor, "Fork in Y", key);
  const replay = await api.forkAtPosition(session, anchor, "Fork in Y", key);
  assert.equal(replay.session.sessionId, first.session.sessionId);
  for (const s of [
    first.session,
    replay.session,
    (await api.getConversation(first.session.sessionId)).session,
  ]) {
    assert.equal(s.workspaceId, other.workspaceId);
    assert.equal(s.projectId, other.projectId);
    assert.equal(s.workingDirectory, cwd);
  }
  const browser = new WorkspaceBrowserService({
    database: db,
    browser: {
      async listWorkspaceDirectory(request) {
        assert.equal(request.workspaceId, other.workspaceId);
        assert.equal(request.rootPath, "next");
        return { entries: [], truncated: false };
      },
    },
  });
  assert.equal(
    (await browser.directory(identity.tenantId, session, "", identity.ownerUserId)).workspaceId,
    other.workspaceId,
  );
  const work = await claimedInput(
    session,
    fake.prompt("workspace-first-bash", { kind: "guest", rounds: 1 }),
    randomUUID(),
  );
  await publish("ownership-v2");
  const grant = await until("granted Bash", () =>
    peer.grants.find((g) => g.operation.scope.turnId === work.turnId),
  );
  const env = await grantedWorkspaceEnvironment(db, grant.operation, randomUUID());
  assert.equal(env.assignment.workspaceId, other.workspaceId);
  assert.equal(env.assignment.projectId, other.projectId);
  assert.equal(env.toolRoot, cwd);
  assert.equal(env.environment.imageRevision, "ownership-v2");
  const scope = (
    await query(
      "select project_id,workspace_id from public.active_execution_scopes where tenant_id=$1 and turn_id=$2",
      [identity.tenantId, work.turnId],
    )
  )[0];
  assert.deepEqual(scope, { project_id: other.projectId, workspace_id: other.workspaceId });
  const [old] = await query("select workspace_grant from pma_segments.turns where id=$1", [
    initial.turnId,
  ]);
  assert.equal(old.workspace_grant.workspaceId, project.workspaceId);
  assert(!Object.hasOwn(old.workspace_grant, "environmentVersionId"));
  await assert.rejects(
    api.deleteWorkspace(other.workspaceId, randomUUID()),
    (e) => e.status === 409,
  );
  await peer.reply(grant);
  await settled(work.turnId);
  const summary = (await api.listWorkspaces()).workspaces.find(
    (w) => w.workspaceId === other.workspaceId,
  );
  assert.equal(summary.sessionCount, 2);
  const deleteKey = randomUUID();
  const deleted = await api.deleteWorkspace(other.workspaceId, deleteKey);
  assert.equal(deleted.detachedSessionCount, 2);
  assert((await api.deleteWorkspace(other.workspaceId, deleteKey)).replayed);
  assert.equal((await api.getConversation(session)).session.workspaceState, "missing");
  await assert.rejects(
    browser.directory(identity.tenantId, session, "", identity.ownerUserId),
    (e) => e.code === "not_found",
  );
  console.log(
    "Workspace rebind, Fork receipts, file target, binding-time rollout and observed deletion verified.",
  );
}
