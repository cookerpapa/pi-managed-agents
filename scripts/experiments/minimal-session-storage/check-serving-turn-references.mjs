import { browserPosition } from "./check-stop-position.mjs";
// Exercised after the timed load against the same running API, Worker and Projector.
import assert from "node:assert/strict";
import { createHash, randomUUID } from "node:crypto";
import { segmentSchedules } from "../../serving/independent-session/schedules.mjs";
import { SegmentInputs } from "./segment-inputs.mjs";

export async function readyTextUpload(pool, t, s) {
  const upload = randomUUID(),
    object = randomUUID(),
    digest = createHash("sha256").update("fixture").digest("hex");
  await pool.query(
    "insert into public.session_attachment_objects(tenant_id,id,state,sha256,byte_length,mime_type,write_completed_at) values($1,$2,'ready',$3,7,'text/plain',now())",
    [t, object, digest],
  );
  await pool.query(
    `insert into public.session_uploads(id,tenant_id,session_id,pi_session_id,workspace_id,actor_user_id,working_directory,
 name,path,mime_type,byte_length,sha256,state,claim_token,lease_expires_at,expires_at,attachment_id,source_reference)
 select $1,p.tenant_id,p.id,p.pi_session_id,p.workspace_id,p.created_by_user_id,p.working_directory,'note.txt',p.working_directory||'/note.txt','text/plain',7,$3,
 'ready',$1,now(),now()+interval '1 day',$4,$5::jsonb from public.sessions p where p.id=$2`,
    [
      upload,
      s,
      digest,
      object,
      { id: object, sha256: digest, byteLength: 7, mimeType: "text/plain" },
    ],
  );
  return { upload, object };
}

export async function checkServingSessionDefaults({ api, apiUrl, identity, project, pool, fake }) {
  const { sessionId } = await api.createSession(
    project.projectId,
    project.workspaceId,
    "Rebind defaults",
    "elastic",
  );
  const target = await api.createProject("Effective session destination");
  await api.updateSessionModel(sessionId, {
    provider: "openai-codex",
    modelId: "gpt-6-astra",
    thinkingLevel: "medium",
    fastMode: true,
  });
  await api.rebindConversationWorkspace(
    sessionId,
    target.workspaceId,
    randomUUID(),
    "/workspace/src",
  );
  const detail = await api.getConversation(sessionId);
  const listing = (await api.listConversations()).conversations.find(
    (row) => row.sessionId === sessionId,
  );
  const model = await api.getSessionModel(sessionId);
  const response = await fetch(new URL("/v1/conversations/" + sessionId + "/environment", apiUrl), {
    headers: { authorization: "Bearer " + identity.credential.token },
  });
  assert.equal(response.status, 200);
  const environment = await response.json();
  assert.equal(environment.workspaceId, target.workspaceId);
  assert.equal(environment.workingDirectory, "/workspace/src");
  assert.equal(detail.session.modelProfileId, model.modelProfileId);
  assert.equal(detail.session.state, "cold");
  for (const row of [listing, detail.session]) {
    assert.equal(row.workspaceId, target.workspaceId);
    assert.equal(row.projectId, target.projectId);
    assert.equal(row.workingDirectory, "/workspace/src");
  }
  const opened = await api.acceptTurn(sessionId, fake.prompt("effective_defaults"), randomUUID());
  assert.equal((await api.getConversation(sessionId)).session.state, "running");
  const {
    rows: [turn],
  } = await pool.query(
    "select model_snapshot,workspace_grant from pma_segments.turns where id=$1",
    [opened.turnId],
  );
  assert.equal(turn.workspace_grant.workspaceId, target.workspaceId);
  assert.equal(turn.model_snapshot.profileId, model.modelProfileId);
  console.log("session.defaults verified list, detail, model and next Turn");
}

export async function checkServingTurnReferences({
  api,
  apiUrl,
  identity,
  project,
  pool,
  db,
  fake,
  until,
}) {
  const t = identity.tenantId;
  const { sessionId: s } = await api.createSession(
    project.projectId,
    project.workspaceId,
    "Turn references",
    "elastic",
  );
  const query = (sql, args) => pool.query(sql, args).then((r) => r.rows);
  assert.equal((await query("select to_regclass('public.runs') as retired"))[0].retired, null);
  assert.deepEqual(
    await query(
      "select 1 from pg_attribute where attrelid='pma_segments.turns'::regclass and not attisdropped and attname like 'projection_%'",
    ),
    [],
  );
  const foreignKeys =
    await query(`select r.relname,c.confdeltype as deletion,pg_get_constraintdef(c.oid) as definition
    from pg_constraint c join pg_class r on r.oid=c.conrelid and r.relnamespace='public'::regnamespace
    where c.confrelid='pma_segments.turns'::regclass order by r.relname`);
  assert.deepEqual(
    foreignKeys.map((k) => [k.relname, k.deletion]),
    [
      ["environment_validations", "c"],
      ["session_schedules", "n"],
      ["source_control_issue_jobs", "c"],
    ],
  );
  assert(
    foreignKeys.every((k) => k.definition.includes("REFERENCES pma_segments.turns(tenant_id, id)")),
  );
  assert(
    foreignKeys
      .find((k) => k.relname === "session_schedules")
      .definition.endsWith("SET NULL (last_run_id)"),
  );
  // A public Session survives a prune; the Turn and its binding live on the new Flow.
  let anchor;
  for (const text of ["ref_anchor", "ref_tail"]) {
    const answer = await api.acceptTurn(s, fake.prompt(text), "turn:" + randomUUID());
    await until(
      "sealed prune candidate",
      async () =>
        (
          await query(
            "select 1 from pma_segments.turns t where tenant_id=$1 and exists(select from pma_segments.user_or_agent_messages opener where opener.turn_id=t.id and opener.starts_turn and opener.id=$2) and state='completed'",
            [t, answer.inputId],
          )
        ).length,
    );
    if (!anchor)
      anchor = (await api.getConversation(s)).turns
        .flatMap((turn) => turn.transcript?.items ?? [])
        .findLast((item) => item.kind === "text").historyCursor;
  }
  await api.pruneAtPosition(s, anchor, "prune:" + randomUUID());
  const [logical] = await query(
    "select flow_id from pma_segments.sessions where tenant_id=$1 and id=$2",
    [t, s],
  );
  assert.notEqual(logical.flow_id, s);
  const skill = randomUUID(),
    version = randomUUID();
  await query(
    "insert into public.skill_packages(id,tenant_id,owner_user_id,name) values($1,$2,$3,'serving-ref-test')",
    [skill, t, identity.ownerUserId],
  );
  await query(
    `insert into public.skill_versions(id,tenant_id,package_id,digest,object_key,byte_length,label,description,compatibility,requirements,source,published,runtime_metadata)
    values($1,$2,$3,repeat('d',64),'fixture',1,'1','check snapshot','', $4::jsonb,'{}',true,$5::jsonb)`,
    [
      version,
      t,
      skill,
      { tools: [], software: [], runtime: "none" },
      { disableModelInvocation: true, requiresWorkspaceFiles: false },
    ],
  );
  await query(
    "insert into public.skill_installations(tenant_id,package_id,version_id,scope_kind,scope_id,enabled) values($1,$2,$3,'session',$4,true)",
    [t, skill, version, s],
  );
  const schedules = segmentSchedules(db, new SegmentInputs(db));
  const id = randomUUID();
  await schedules.create({ tenantId: t, sessionId: s }, id, {
    name: "Check once",
    prompt: fake.prompt("scheduled_refs", { firstByteMs: 4000 }),
    timing: { kind: "after", seconds: 1 },
  });
  const turn = await until(
    "scheduled input received an independent lease",
    async () =>
      (
        await query(
          "select r.id from public.session_schedules p join pma_segments.user_or_agent_messages m on (m.tenant_id,m.session_id,m.id)=(p.tenant_id,p.session_id,p.last_input_id) join pma_segments.turns r on r.id=m.turn_id and r.tenant_id=p.tenant_id where p.id=$1 and r.state='running'",
          [id],
        )
      )[0]?.id,
  );
  await query(
    "update public.skill_installations set enabled=false where tenant_id=$1 and package_id=$2",
    [t, skill],
  );
  assert.equal(
    (await query("select to_regclass('public.run_skill_catalogs') is null as retired"))[0].retired,
    true,
  );
  assert.deepEqual(
    await query(
      "select version_id from public.effective_session_skills($1,$2) where package_id=$3",
      [t, s, skill],
    ),
    [],
  );
  const [mail] = await query(
    "select id,starts_turn from pma_segments.user_or_agent_messages where turn_id=$1",
    [turn],
  );
  assert(mail.starts_turn);
  const response = await fetch(new URL("/v1/conversations/" + s + "/schedules/" + id, apiUrl), {
    headers: { Authorization: "Bearer " + identity.credential.token },
  });
  assert.equal(response.status, 200);
  assert.equal((await response.json()).lastRun.turnId, turn);
  const { upload, object } = await readyTextUpload(pool, t, s);
  const key = "turn:" + randomUUID(),
    prompt = fake.prompt("attached_refs");
  const submit = () => api.acceptTurn(s, prompt, key, undefined, [upload], "follow_up");
  const accepted = await submit();
  assert.equal(accepted.kind, "input");
  assert.deepEqual(
    await query(
      "select input_id from public.session_upload_pins where tenant_id=$1 and session_id=$2 and upload_id=$3",
      [t, s, upload],
    ),
    [{ input_id: accepted.inputId }],
  );
  assert.equal((await submit()).inputId, accepted.inputId);
  await assert.rejects(pool.query("delete from public.session_uploads where id=$1", [upload]), {
    code: "23503",
  });
  const sendAttachment = (file) =>
    api.acceptTurn(s, prompt, "turn:" + randomUUID(), undefined, [file], "follow_up");
  await assert.rejects(
    () => sendAttachment(upload),
    (error) => error.status === 409,
  );
  const { upload: secondUpload } = await readyTextUpload(pool, t, s);
  const second = await sendAttachment(secondUpload);
  const queue = await api.getInputQueue(s);
  await api.mutateQueuedInput(
    s,
    second.inputId,
    { action: "cancel", revision: queue.revision },
    "cancel:" + randomUUID(),
  );
  assert.deepEqual(
    (await api.getReturnedInputs(s, undefined, { requestId: second.inputId })).items[0].uploads.map(
      (f) => f.id,
    ),
    [secondUpload],
  );
  assert.deepEqual(
    await query("select input_id from public.session_upload_pins where input_id=$1", [
      second.inputId,
    ]),
    [{ input_id: second.inputId }],
  );
  await api.acknowledgeReturnedInputs(s, second.inputId);
  assert.deepEqual(
    await query("select input_id from public.session_upload_pins where input_id=$1", [
      second.inputId,
    ]),
    [],
  );
  assert.deepEqual(
    await query("select input_id from public.session_upload_pins where input_id=$1", [
      accepted.inputId,
    ]),
    [{ input_id: accepted.inputId }],
  );
  await until(
    "attachment transferred from mail to retained history",
    async () =>
      (
        await query(
          `select from pma_segments.user_or_agent_messages m
  join pma_segments.turns t on t.tenant_id=m.tenant_id and t.id=m.turn_id
  join pma_segments.messages e on e.tenant_id=m.tenant_id and e.flow_id=t.flow_id and (pma_segments.message_history_metadata(e.content)->>'inputId')=m.id::text
  join public.session_uploads u on u.id=$1 and u.accepted_at is not null and u.attachment_id is null
  join pma_segments.flow_attachment_positions a on (a.tenant_id,a.flow_id,a.commit_seq,a.ordinal)=(e.tenant_id,e.flow_id,e.commit_seq,e.ordinal) and a.attachment_id=$3
  where m.id=$2 and m.state='placed' and not exists(select from public.session_upload_pins p where p.upload_id=u.id)`,
          [upload, accepted.inputId, object],
        )
      ).length,
  );
  await assert.rejects(
    () => sendAttachment(upload),
    (error) => error.status === 409,
  );
  console.log(
    "Scheduled Turn, scoped Skill selection, mailbox attachment adoption and legacy writer exclusion verified.",
  );
}

export async function checkScheduledSteer({
  api,
  project,
  pool,
  db,
  fake,
  until,
  identity,
  tool,
  verifyStopScope,
  heldMcp,
  pauseApi,
  resumeApi,
}) {
  const { sessionId } = await api.createSession(
    project.projectId,
    project.workspaceId,
    "Scheduled mail and steer",
    "elastic",
  );
  const initial = await api.acceptTurn(
    sessionId,
    fake.prompt("schedule_race", {
      kind: "mcp",
      toolName: tool,
      rounds: 1,
      firstByteMs: 4200,
    }),
    "turn:" + randomUUID(),
  );
  const turn = await until(
    "initial Turn is executing",
    async () =>
      (
        await pool.query(
          "select t.id from pma_segments.sessions s join pma_segments.turns t on t.flow_id=s.flow_id where s.id=$1 and t.state='running'",
          [sessionId],
        )
      ).rows[0]?.id,
  );
  if (initial.kind === "run") assert.equal(initial.turnId, turn);
  if (heldMcp)
    await until("first tool executing before scheduled mail", () => heldMcp.state.calls.length > 0);
  const schedules = segmentSchedules(db, new SegmentInputs(db));
  const schedule = randomUUID();
  await schedules.create({ tenantId: identity.tenantId, sessionId }, schedule, {
    name: "During active Turn",
    prompt: fake.prompt("schedule_later"),
    timing: { kind: "after", seconds: 1 },
  });
  await until(
    "schedule fired while the first Turn was running",
    async () =>
      (
        await pool.query(
          "select 1 from public.session_schedules p join pma_segments.turns t on t.id=$2 where p.id=$1 and p.next_fire_at is null and t.state='running'",
          [schedule, turn],
        )
      ).rowCount,
  );
  if (verifyStopScope) {
    await assert.rejects(
      api.stopSession(sessionId, await browserPosition(api, sessionId), { scheduleId: schedule }),
      (error) => error.status === 409,
    );
  }
  const input = await api.acceptTurn(
    sessionId,
    fake.prompt("steer_original"),
    "turn:" + randomUUID(),
    undefined,
    [],
    "steer",
  );
  assert.equal(input.kind, "input");
  if (heldMcp) {
    await until(
      "steer reached Worker before releasing its tool",
      async () =>
        (
          await pool.query(
            "select from pma_segments.user_or_agent_messages where id=$1 and steer_seen_epoch is not null",
            [input.inputId],
          )
        ).rowCount,
    );
    heldMcp.release("PMA_TOOL schedule_race 1");
  }
  await until(
    "Pi adopted the steer",
    async () =>
      (
        await pool.query(
          "select 1 from pma_segments.user_or_agent_messages where session_id=$1 and id=$2 and state='placed'",
          [sessionId, input.inputId],
        )
      ).rowCount,
    30000,
  );
  const placed = await pool.query(
    `select u.turn_id from pma_segments.messages m join pma_segments.user_or_agent_messages u
      on u.tenant_id=m.tenant_id and u.id::text=(pma_segments.message_history_metadata(m.content)->>'inputId')
      where m.tenant_id=$1 and (pma_segments.message_history_metadata(m.content)->>'inputId')=$2 and u.state='placed'`,
    [identity.tenantId, input.inputId],
  );
  assert.deepEqual(
    placed.rows,
    [{ turn_id: turn }],
    "The running Pi must adopt the steer in the original Turn",
  );
  console.log(
    "Scheduled occurrence followed by human steer: canonical input belongs to original Turn.",
  );
  if (verifyStopScope) {
    const ownedSession = (
      await api.createSession(
        project.projectId,
        project.workspaceId,
        "Stop scheduled opener",
        "elastic",
      )
    ).sessionId;
    const ownedSchedule = randomUUID(),
      scope = { tenantId: identity.tenantId, sessionId: ownedSession };
    const plan = await schedules.create(scope, ownedSchedule, {
      name: "Only this opener",
      prompt: fake.prompt("stop_schedule", { firstByteMs: 30000 }),
      timing: { kind: "after", seconds: 1 },
    });
    pauseApi();
    try {
      await until(
        "schedule fires with the public API suspended",
        async () =>
          (
            await pool.query(
              "select 1 from public.session_schedules where id=$1 and next_fire_at is null",
              [ownedSchedule],
            )
          ).rowCount,
        15000,
      );
    } finally {
      resumeApi();
    }
    const running = await until(
      "scheduled opener running",
      async () => {
        const value = await api.getSchedule(ownedSession, ownedSchedule);
        return value.lastRun?.state === "running" && value.lastRun.position && value.lastRun;
      },
      30000,
    );
    const atOccurrence = await api.getConversation(ownedSession, { at: running.position });
    assert(
      atOccurrence.timeline.records.some(
        (r) =>
          r.item.historyCursor === running.position &&
          r.item.scheduledOrigin?.scheduleId === ownedSchedule,
      ),
    );
    const deleted = await api.deleteSchedule(ownedSession, ownedSchedule, plan.revision);
    assert.equal(deleted.activeRun?.turnId, running.turnId);
    const position = deleted.activeRun.stopPosition;
    assert.deepEqual(position, running.stopPosition);
    const receipt = await api.stopSession(ownedSession, position, {
      scheduleId: ownedSchedule,
    });
    assert(!("turnId" in receipt));
    assert((await api.stopSession(ownedSession, position, { scheduleId: ownedSchedule })).replayed);
    await until(
      "post-deletion scoped Stop settled",
      async () =>
        (
          await pool.query(
            "select from pma_segments.turns where id=$1 and state='cancelled' and output_sealed_at is not null",
            [running.turnId],
          )
        ).rowCount,
      30000,
    );
    console.log(
      "Schedule Stop rejected an unrelated Turn and cancelled its own opener after deletion.",
    );
  }
}
