import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";

export async function checkScopedDirectories({
  pool,
  api,
  session,
  project,
  identity,
  external,
  fake,
  startWorker,
  until,
  offeredDirectories,
}) {
  const { remote, id } = external;
  const echo = remote.state.tools[0];
  remote.state.tools = [echo, { ...echo, name: "unrelated", description: "Independent test tool" }];
  remote.change();
  const catalog = await until(
    "both MCP tools discovered",
    async () => {
      const c = await api.getMcpConnection(id);
      return c.connection.status === "ready" && c.tools.length === 2 && c;
    },
    90000,
  );
  const skill = randomUUID(),
    version = randomUUID();
  await pool.query(
    "insert into public.skill_packages(id,tenant_id,owner_user_id,name) values($1,$2,$3,'scoped-test')",
    [skill, identity.tenantId, identity.ownerUserId],
  );
  await pool.query(
    `insert into public.skill_versions(id,tenant_id,package_id,digest,object_key,byte_length,label,description,compatibility,requirements,source,published,runtime_metadata)
    values($1,$2,$3,repeat('a',64),'scoped-fixture',20,'1','SCOPED_SKILL_CHECK','',$4::jsonb,'{}',true,$5::jsonb)`,
    [
      version,
      identity.tenantId,
      skill,
      { tools: [], software: [], runtime: "none" },
      { disableModelInvocation: false, requiresWorkspaceFiles: false },
    ],
  );
  const second = (
    await api.createSession(project.projectId, project.workspaceId, "Directory observer", "elastic")
  ).sessionId;
  await startWorker(0);
  await startWorker(1);
  const initial = offeredDirectories.length;
  const inputs = await Promise.all(
    [session, second].map((s, i) =>
      api.acceptTurn(
        s,
        fake.prompt("scoped_" + i, {
          kind: "mcp",
          rounds: 1,
          toolName: external.name,
          firstByteMs: 7000,
        }),
        "turn:" + randomUUID(),
      ),
    ),
  );
  await until(
    "two independent model requests selected the old catalogs",
    () => fake.metrics().inflight === 2,
  );
  const before = offeredDirectories.slice(initial);
  assert.equal(before.length, 2);
  assert(before.every((x) => !x.skill && x.tools.includes(external.name)));
  const installed = await api.installSkill(skill, {
    scope: { kind: "personal" },
    versionId: version,
    enabled: true,
    revision: null,
  });
  await api.saveMcpConnection(id, {
    expectedRevision: catalog.connection.revision,
    name: catalog.connection.name,
    endpoint: remote.url,
    visibility: "personal",
    enabled: true,
    allowedTools: [echo.name],
  });
  await until(
    "new allowed list published",
    async () => (await api.getMcpConnection(id)).connection.status === "ready",
  );
  const removed = catalog.tools.find((t) => t.name === "unrelated").platformName;
  await until(
    "new Skill and filtered MCP tool list reached both subsequent model requests",
    () =>
      offeredDirectories
        .slice(initial)
        .filter((x) => x.skill && !x.tools.includes(removed) && x.tools.includes(external.name))
        .length >= 2,
    60000,
  );
  assert.deepEqual(remote.state.calls, ["echo", "echo"]);
  const {
    rows: [counts],
  } = await pool.query(
    `select count(distinct l.worker_id)::int workers from pma_segments.user_or_agent_messages m
    join pma_segments.turns t on t.id=m.turn_id join public.session_leases l on l.lease_id=t.lease_id
    where m.id=any($1::uuid[])`,
    [inputs.map((i) => i.inputId)],
  );
  assert.equal(counts.workers, 2, "Set PI_CLOUD_CHECK_WORKER_SLOTS=1 for multi-Worker acceptance");
  await api.uninstallSkill(skill, {
    scope: { kind: "personal" },
    versionId: version,
    enabled: false,
    revision: installed.revision,
  });
  assert.equal(
    (
      await pool.query(
        `select from directory_revisions where tenant_id=$1 and directory='skill' and scope_kind='personal' and scope_id=$2 and revision>=2`,
        [identity.tenantId, identity.ownerUserId],
      )
    ).rowCount,
    1,
  );
  console.log(
    JSON.stringify({
      event: "session.directories.shared",
      workers: counts.workers,
      compatibleOldCalls: remote.state.calls.length,
      emptySkillRevisionRetained: true,
    }),
  );
}
