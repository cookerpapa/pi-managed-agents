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

export async function checkPlainSkill({
  api,
  session,
  pool,
  identity,
  fake,
  startWorker,
  claimedInput,
  until,
}) {
  const name = "plain-session-skill",
    marker = "IMMUTABLE_SKILL_TEXT_" + randomUUID();
  const file = {
    path: "SKILL.md",
    base64: Buffer.from(
      "---\nname: " + name + "\ndescription: Read this fixture instruction.\n---\n" + marker + "\n",
    ).toString("base64"),
  };
  const published = await api.importSkill({
    label: "v1",
    requirements: { tools: [], software: [], runtime: "none" },
    source: { kind: "files", files: [file] },
  });
  const installation = await api.installSkill(published.packageId, {
    scope: { kind: "personal" },
    versionId: published.versionId,
    enabled: true,
    revision: null,
  });
  assert(installation.enabled);
  await startWorker(0);
  const { turnId } = await claimedInput(
    session,
    fake.prompt("plain_skill", { kind: "skill", skillName: name, rounds: 1 }),
    randomUUID(),
  );
  await until(
    "Skill read finished",
    async () =>
      (
        await pool.query("select from pma_segments.turns where id=$1 and state='completed'", [
          turnId,
        ])
      ).rowCount,
    45000,
  );
  const { rows } = await pool.query(
    "select m.content::jsonb#>'{model,0}' as result,t.workspace_allocation_id from pma_segments.messages m join pma_segments.turns t on t.tenant_id=m.tenant_id and t.id=m.run_id where m.tenant_id=$1 and m.run_id=$2 and m.role='toolResult'",
    [identity.tenantId, turnId],
  );
  assert.equal(rows.length, 1);
  assert.equal(rows[0].result.toolName, "skill");
  assert(!rows[0].result.isError, JSON.stringify(rows[0].result.content).slice(0, 320));
  assert(JSON.stringify(rows[0].result.content).includes(marker));
  assert.equal(rows[0].workspace_allocation_id, null);
  await api.uninstallSkill(published.packageId, {
    scope: { kind: "personal" },
    versionId: published.versionId,
    enabled: false,
    revision: installation.revision,
  });
  const next = await claimedInput(
    session,
    fake.prompt("uninstalled_skill", { kind: "skill", skillName: name, rounds: 1 }),
    randomUUID(),
  );
  const refused = await until(
    "cold selection rejects a removed personal Skill",
    async () =>
      (
        await pool.query(
          "select m.content::jsonb#>'{model,0}' as result from pma_segments.messages m join pma_segments.turns t on t.tenant_id=m.tenant_id and t.id=m.run_id where m.tenant_id=$1 and m.run_id=$2 and m.role='toolResult' and t.state='completed'",
          [identity.tenantId, next.turnId],
        )
      ).rows[0]?.result,
    45000,
  );
  assert(refused.isError);
  assert(!JSON.stringify(refused.content).includes(marker));
  console.log(
    JSON.stringify({
      event: "session.skill_read",
      publicImport: true,
      nextTurnRefusedAfterUninstall: true,
      pinned: published.versionId,
      source: "object_store",
      modelRequests: fake.metrics().completed,
      allocated: false,
    }),
  );
}
