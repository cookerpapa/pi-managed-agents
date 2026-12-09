import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { createDatabase } from "@pi-cloud/database";
import { SkillMarketService } from "../../../packages/control-plane/src/skill-market-service.ts";
import { paths } from "../../serving/independent-session/config.mjs";
import { ObservedToolDeliveries } from "../../serving/independent-session/observed-tool-delivery.mjs";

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
  observation,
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
  await until("both directory test Turns completed", async () => {
    const { rows } = await pool.query(
      `select count(*)::int as complete from pma_segments.user_or_agent_messages m
        join pma_segments.turns t on t.tenant_id=m.tenant_id and t.id=m.turn_id
        where m.id=any($1::uuid[]) and t.state='completed'`,
      [inputs.map((i) => i.inputId)],
    );
    return rows[0].complete === inputs.length;
  });
  const [{ turn_id: turnId }] = (
    await pool.query(
      "select turn_id from pma_segments.user_or_agent_messages where tenant_id=$1 and session_id=$2 and id=$3",
      [identity.tenantId, session, inputs[0].inputId],
    )
  ).rows;
  const reads = createDatabase({ connectionString: paths(pool.options.connectionString).read });
  try {
    const market = new SkillMarketService({ database: reads, turnContexts: reads });
    const actor = await market.runActor(identity.tenantId, turnId, {
      sessionId: session,
      conversationId: 1,
    });
    assert.equal(actor.userId, identity.ownerUserId);
    for (const target of [
      { sessionId: session, conversationId: 7 },
      { sessionId: second, conversationId: 1 },
    ])
      await assert.rejects(market.runActor(identity.tenantId, turnId, target), {
        code: "not_found",
      });
  } finally {
    await reads.destroy();
  }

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
  const edited = (
    await api.createSession(
      project.projectId,
      project.workspaceId,
      "Skill changes from the Agent",
      "elastic",
    )
  ).sessionId;
  async function changeAndList(change) {
    const mail = await api.acceptTurn(
      edited,
      fake.prompt("skill_" + change.action, {
        kind: "skill",
        skillName: "scoped-test",
        skillAction: change.action,
        skillPackageId: change.packageId,
        skillVersionId: change.versionId,
        skillRevision: change.revision,
        rounds: 2,
      }),
      randomUUID(),
    );
    assert(!Object.hasOwn(mail, "runId"));
    return until("same-Turn " + change.action + " followed by a current Skill list", async () => {
      const { rows } = await pool.query(
        `select m.content::jsonb#>'{model,0}' as result from pma_segments.turns t
        join pma_segments.messages m on m.tenant_id=t.tenant_id and m.flow_id=t.flow_id
        where exists(select from pma_segments.user_or_agent_messages opener where opener.turn_id=t.id and opener.starts_turn and opener.id=$1) and t.state='completed' and m.role='toolResult' and m.source_offset<=t.output_seal_offset
        and m.source_offset>coalesce((select max(prev.output_seal_offset) from pma_segments.turns prev where prev.tenant_id=t.tenant_id and prev.flow_id=t.flow_id and prev.mailbox_position<t.mailbox_position),-1)
        order by m.commit_seq,m.ordinal`,
        [mail.inputId],
      );
      if (rows.length !== 2) return;
      for (const row of rows) assert(!row.result.isError, JSON.stringify(row.result.content));
      return rows.map((r) => JSON.parse(r.result.content[0].text));
    });
  }
  const previous = offeredDirectories.length;
  const [installedByTool, listed] = await changeAndList({
    action: "install",
    packageId: skill,
    versionId: version,
  });
  assert.equal(installedByTool.effectiveFrom, "next_model_request");
  assert.equal(listed.skills.find((s) => s.packageId === skill)?.versionId, version);
  assert.equal(offeredDirectories[previous].skill, false);
  assert.equal(offeredDirectories[previous + 1].skill, true);
  const [removedByTool, afterRemoval] = await changeAndList({
    action: "uninstall",
    packageId: skill,
    revision: installedByTool.installation.revision,
  });
  assert.equal(removedByTool.effectiveFrom, "next_model_request");
  assert(!afterRemoval.skills.some((s) => s.packageId === skill));
  // Exercise the public market, the controller's founding transaction, and the
  // remote MCP endpoint. Both root Sessions belong to the same user.
  const local = await api.installSkill(skill, {
    scope: { kind: "session", sessionId: session },
    versionId: version,
    revision: null,
    enabled: true,
  });
  const currentSkills = async (sid) =>
    (
      await pool.query("select version_id from public.effective_session_skills($1,$2)", [
        identity.tenantId,
        sid,
      ])
    ).rows.map((x) => x.version_id);
  assert((await currentSkills(session)).includes(version));
  assert(!(await currentSkills(second)).includes(version));
  const configure = async (delegate) => {
    const current = (await api.getMcpConnection(id)).connection;
    await api.saveMcpConnection(id, {
      expectedRevision: current.revision,
      name: current.name,
      endpoint: current.endpoint,
      visibility: current.visibility,
      enabled: true,
      allowedTools: current.allowedTools,
      sessionGrants: [{ sessionId: session, delegate }],
    });
    await until(
      "MCP grant published",
      async () => (await api.getMcpConnection(id)).connection.status === "ready",
    );
  };
  await configure(true);
  const rights = async (sid) =>
    (
      await pool.query("select * from public.session_mcp_rights($1,$2) where connection_id=$3", [
        identity.tenantId,
        sid,
        id,
      ])
    ).rows;
  assert.equal((await rights(session))[0].grantor, session);
  assert.equal((await rights(second)).length, 0);
  const userSkill = randomUUID(),
    userV1 = randomUUID(),
    userV2 = randomUUID();
  await pool.query(
    "insert into public.skill_packages(id,tenant_id,owner_user_id,name) values($1,$2,$3,'all-session-review')",
    [userSkill, identity.tenantId, identity.ownerUserId],
  );
  await pool.query(
    `insert into public.skill_versions(id,tenant_id,package_id,digest,object_key,byte_length,label,description,compatibility,requirements,source,published,runtime_metadata)
    select versions.id,v.tenant_id,$1,versions.digest,v.object_key,v.byte_length,versions.label,v.description,v.compatibility,v.requirements,v.source,true,v.runtime_metadata
    from public.skill_versions v cross join(values($2::uuid,repeat('b',64),'V1'),($3::uuid,repeat('c',64),'V2')) versions(id,digest,label)
    where v.id=$4`,
    [userSkill, userV1, userV2, version],
  );
  const allV1 = await api.installSkill(userSkill, {
    scope: { kind: "personal" },
    versionId: userV1,
    revision: null,
    enabled: true,
  });
  const beforeChildCalls = remote.state.calls.length;
  const hold = await pool.connect();
  let childMail;
  try {
    await hold.query("begin");
    await hold.query("lock table pma_segments.fork_requests in access exclusive mode");
    childMail = await api.acceptTurn(
      session,
      fake.prompt("delegate_directory", { kind: "children", children: 1, toolName: external.name }),
      randomUUID(),
    );
    await until(
      "durable child directory reference ahead of registration",
      async () =>
        (
          await pool.query(
            "select 1 from pma_segments.messages m where m.tenant_id=$1 and m.flow_id=$2 and m.role='pma.delegation' and m.content::jsonb?'directoryDigest'",
            [identity.tenantId, session],
          )
        ).rowCount === 1,
    );
    await api.uninstallSkill(skill, {
      scope: { kind: "session", sessionId: session },
      versionId: version,
      enabled: false,
      revision: local.revision,
    });
  } finally {
    await hold.query("rollback");
    hold.release();
  }
  const child = await until(
    "child inherited directory and reported completion",
    async () =>
      (
        await pool.query(
          `select child.id,child.inherited_directory as digest
    from pma_segments.sessions child join pma_segments.turns t on t.tenant_id=child.tenant_id and t.flow_id=child.flow_id
    where child.parent_session_id=$1 and t.state='completed' and exists(select from pma_segments.user_or_agent_messages m join pma_segments.turns p on p.id=m.turn_id
      where m.id=$2 and p.state='completed')`,
          [session, childMail.inputId],
        )
      ).rows[0],
    60000,
  );
  const childSession = (await api.getConversation(child.id)).session;
  const parentSession = (await api.getConversation(session)).session;
  assert.equal(childSession.workspaceState, "attached");
  assert.equal(childSession.workspaceId, parentSession.workspaceId);
  assert.match(child.digest, /^[a-f0-9]{64}$/);
  assert((await currentSkills(child.id)).includes(version));
  assert.equal((await rights(child.id))[0].grantor, session);
  assert.equal(remote.state.calls.length, beforeChildCalls + 1);

  assert((await currentSkills(child.id)).includes(version));
  const everyone = await api.installSkill(skill, {
    scope: { kind: "personal" },
    versionId: version,
    enabled: true,
    revision: null,
  });
  assert((await currentSkills(second)).includes(version));
  assert((await currentSkills(child.id)).includes(version));
  assert(!(await currentSkills(session)).includes(version), "Session disable takes precedence");
  await api.uninstallSkill(skill, {
    scope: { kind: "personal" },
    versionId: version,
    enabled: false,
    revision: everyone.revision,
  });
  assert(!(await currentSkills(second)).includes(version));
  assert((await currentSkills(child.id)).includes(userV1));
  const allV2 = await api.installSkill(userSkill, {
    scope: { kind: "personal" },
    versionId: userV2,
    enabled: true,
    revision: allV1.revision,
  });
  assert((await currentSkills(child.id)).includes(userV2));
  const selection = (await api.listSkills(undefined, undefined, undefined, child.id)).packages.find(
    (p) => p.packageId === userSkill,
  ).sessionSelection;
  assert.equal(selection.versionId, userV2);
  await api.uninstallSkill(userSkill, {
    scope: { kind: "session", sessionId: child.id },
    versionId: userV2,
    revision: selection.revision,
    enabled: false,
  });
  await api.installSkill(userSkill, {
    scope: { kind: "personal" },
    versionId: userV1,
    revision: allV2.revision,
    enabled: true,
  });
  assert(!(await currentSkills(child.id)).includes(userV1));
  assert((await currentSkills(second)).includes(userV1));
  assert((await api.skillInstallationTargets()).sessions.some((s) => s.sessionId === child.id));
  await configure(false);
  assert.equal((await rights(child.id)).length, 0);
  if (observation) {
    const deliveries = new ObservedToolDeliveries(observation.db, observation.topic);
    const collect = async (sessionId) => {
      const {
        rows: [source],
      } = await pool.query(
        `select m.source_partition as partition,
        m.source_id as source, max(m.source_offset)::text as through
        from pma_segments.tool_observations m where m.tenant_id=$1 and m.role in ('pma.tool-intent','pma.delegation')
          and m.session_id=$2 group by 1,2`,
        [identity.tenantId, sessionId],
      );
      assert(source);
      const facts = [];
      const scope = { tenantId: identity.tenantId, sessionId };
      const owner = { sourceId: source.source, partition: source.partition, term: "1" };
      for (;;) {
        const fact = await deliveries.readNext(owner, scope, facts.at(-1), {
          firstOffset: "0",
          throughOffset: source.through,
        });
        if (!fact) return facts;
        facts.push(fact);
      }
    };
    const facts = [
      ...(await collect(session)),
      ...(await collect(child.id)),
      ...(await collect(edited)),
    ];
    assert(
      facts.some(
        (f) => f.kind === "session-command" && f.offer.tool === "subagent" && f.offer.requestEntry,
      ),
    );
    assert(
      facts.some(
        (f) => f.kind === "session-command" && f.offer.tool === "skill" && f.offer.implementation,
      ),
    );
    const mcp = facts.find(
      (f) => f.kind === "hosted-tool" && f.command.implementation?.catalogScope,
    );
    assert(mcp);
    assert.equal(mcp.command.replyRecovery.toolCallId, mcp.command.nativeCallId);
    assert.equal(mcp.command.replyRecovery.topic, mcp.command.replyTopic);
    console.log(
      JSON.stringify({
        event: "session.observed_directory_deliveries",
        persistedMcpReply: true,
        commandsDecoded: true,
      }),
    );
  }
  console.log(
    "Session-local Skill, inherited snapshot, remote child MCP and subsequent revocation verified.",
  );
  console.log(
    JSON.stringify({
      event: "session.directories.shared",
      workers: counts.workers,
      compatibleOldCalls: remote.state.calls.length,
      emptySkillRevisionRetained: true,
      nextRequestAfterToolInstall: true,
      sameTurnListAfterUninstall: true,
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
  replaceWorker,
  claimedInput,
  until,
}) {
  const name = "plain-session-skill",
    marker = "IMMUTABLE_SKILL_TEXT_" + randomUUID();
  const file = (text) => ({
    path: "SKILL.md",
    base64: Buffer.from(
      "---\nname: " + name + "\ndescription: Read this fixture instruction.\n---\n" + text + "\n",
    ).toString("base64"),
  });
  const published = await api.importSkill({
    label: "v1",
    requirements: { tools: [], software: [], runtime: "none" },
    source: { kind: "files", files: [file(marker)] },
  });
  let installation = await api.installSkill(published.packageId, {
    scope: { kind: "personal" },
    versionId: published.versionId,
    enabled: true,
    revision: null,
  });
  assert(installation.enabled);
  const worker = await startWorker(0);
  const { turnId } = await claimedInput(
    session,
    fake.prompt("plain_skill", { kind: "skill", skillName: name, rounds: replaceWorker ? 2 : 1 }),
    randomUUID(),
  );
  let replacement;
  const nextMarker = "UPDATED_SKILL_" + randomUUID();
  if (replaceWorker) {
    await until("name-only proposal reached PG before admission", async () => {
      const { rows } = await pool.query(
        `select content::jsonb#>'{model,0,content}' as blocks from pma_segments.messages
         where tenant_id=$1 and flow_id=(select flow_id from pma_segments.sessions where id=$2) and role='assistant'`,
        [identity.tenantId, session],
      );
      return rows.some((r) =>
        r.blocks?.some(
          (b) =>
            b.type === "toolCall" &&
            b.name === "skill" &&
            b.arguments.name === name &&
            !Object.hasOwn(b.arguments, "versionId"),
        ),
      );
    });
    assert.equal(
      (
        await pool.query(
          `select from pma_segments.native_tool_intents where tenant_id=$1 and
      flow_id=(select flow_id from pma_segments.sessions where id=$2)`,
          [identity.tenantId, session],
        )
      ).rowCount,
      0,
    );
    replaceWorker(worker);
    replacement = await api.importSkill({
      packageId: published.packageId,
      label: "v2",
      requirements: { tools: [], software: [], runtime: "none" },
      source: { kind: "files", files: [file(nextMarker)] },
    });
    assert.notEqual(replacement.versionId, published.versionId);
    installation = await api.installSkill(published.packageId, {
      scope: { kind: "personal" },
      versionId: replacement.versionId,
      enabled: true,
      revision: installation.revision,
    });
    await startWorker(1);
  }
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
    "select m.content::jsonb#>'{model,0}' as result,(select count(*)::int from public.sandbox_tool_bindings sb where sb.tenant_id=t.tenant_id and sb.run_id=t.id) as bindings from pma_segments.messages m join pma_segments.turns t on t.tenant_id=m.tenant_id and t.flow_id=m.flow_id and m.source_offset<=coalesce(t.output_seal_offset,9223372036854775807) where m.tenant_id=$1 and t.id=$2 and m.source_offset>coalesce((select max(p.output_seal_offset) from pma_segments.turns p where p.tenant_id=t.tenant_id and p.flow_id=t.flow_id and p.mailbox_position<t.mailbox_position),-1) and m.role='toolResult' order by m.commit_seq,m.ordinal",
    [identity.tenantId, turnId],
  );
  assert.equal(rows.length, replaceWorker ? 2 : 1);
  assert.equal(rows[0].result.toolName, "skill");
  assert(!rows[0].result.isError, JSON.stringify(rows[0].result.content).slice(0, 320));
  assert(JSON.stringify(rows[0].result.content).includes(marker));
  assert.equal(rows[0].bindings, 0);
  if (replaceWorker) {
    assert(!rows[1].result.isError);
    assert(JSON.stringify(rows[1].result.content).includes(nextMarker));
    assert(!JSON.stringify(rows[0].result.content).includes(nextMarker));
    assert(!JSON.stringify(rows[1].result.content).includes(marker));
    const { rows: intents } = await pool.query(
      `select w.write#>>'{value,state,checkpoint,arguments,versionId}' as version
      from pma_segments.native_tool_intents i join pma_segments.messages n using(tenant_id,flow_id,commit_seq)
      cross join lateral json_to_recordset(n.content::json->'writes') w(write json)
      where i.tenant_id=$1 and i.flow_id=(select flow_id from pma_segments.sessions where id=$2)
        and n.role='pi.native' and w.write->>'type'='task'
        and w.write#>>'{value,state,checkpoint,phase}'='execute' and w.write#>>'{value,id}'=i.tool_task_id::text
      order by i.commit_seq,i.ordinal`,
      [identity.tenantId, session],
    );
    assert.deepEqual(
      intents.map((i) => i.version),
      [published.versionId, replacement.versionId],
    );
  }
  await api.uninstallSkill(published.packageId, {
    scope: { kind: "personal" },
    versionId: installation.versionId,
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
          "select m.content::jsonb#>'{model,0}' as result from pma_segments.messages m join pma_segments.turns t on t.tenant_id=m.tenant_id and t.flow_id=m.flow_id and m.source_offset<=coalesce(t.output_seal_offset,9223372036854775807) where m.tenant_id=$1 and t.id=$2 and m.source_offset>coalesce((select max(p.output_seal_offset) from pma_segments.turns p where p.tenant_id=t.tenant_id and p.flow_id=t.flow_id and p.mailbox_position<t.mailbox_position),-1) and m.role='toolResult' and t.state='completed'",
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
      proposalTakeover: Boolean(replaceWorker),
      nextTurnRefusedAfterUninstall: true,
      pinned: published.versionId,
      source: "object_store",
      modelRequests: fake.metrics().completed,
      allocated: false,
    }),
  );
}
