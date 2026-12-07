import { browserPosition } from "./check-stop-position.mjs";
import { readyTextUpload } from "./check-serving-turn-references.mjs";
import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { displaySections } from "@pi-cloud/protocol";
import { SessionScheduleService } from "../../../packages/control-plane/src/session-schedule-service.ts";
import { segmentSchedules } from "../../serving/independent-session/schedules.mjs";
import { SegmentInputs } from "./segment-inputs.mjs";

// Advance the existing deadline listener's clock, while the actual Pi Workers,
// public HTTP API and durable placement path use the normal serving processes.
export async function checkScheduleBehavior({
  api,
  db,
  pool,
  project,
  identity,
  fake,
  startWorker,
  until,
  tool,
  remote,
  executor,
  host,
  headers,
  version,
}) {
  const toolManifest = await (
    await fetch(host + "/internal/v1/tools/manifest", { headers })
  ).json();
  const commandManifest = await (await fetch(executor + "/internal/v1/subagents/manifest")).json();
  assert(!toolManifest.catalog.tools.some((t) => t.name === "schedule"));
  const definitions = commandManifest.catalog.tools.filter((t) => t.name === "schedule");
  assert.equal(definitions.length, 1);
  assert.equal(definitions[0].commandRelease, version.releaseId);
  assert.equal(definitions[0].availability, "root");
  let now = new Date("2099-01-01T00:00:00Z");
  const configured = segmentSchedules(db, new SegmentInputs(db));
  const timers = new SessionScheduleService({ ...configured.options, clock: () => now });
  if (process.argv.includes("--schedule-history-only"))
    return checkScheduledForkHistory({
      tool,
      remote,
      api,
      pool,
      project,
      identity,
      fake,
      startWorker,
      until,
      timers,
      advance: () => {
        now = new Date("2099-01-01T00:01:00Z");
      },
    });
  const plans = [];
  for (const behavior of ["steer", "non_overlapping"]) {
    const { sessionId } = await api.createSession(
      project.projectId,
      project.workspaceId,
      behavior,
      "elastic",
    );
    const id = randomUUID(),
      scope = { tenantId: identity.tenantId, sessionId };
    const prompt = fake.prompt("first_" + behavior, { kind: "mcp", rounds: 1, toolName: tool });
    const key = "turn:" + randomUUID();
    const user = await api.acceptTurn(sessionId, prompt, key);
    assert.equal(user.kind, "input");
    assert(user.turnId);
    assert.equal((await api.acceptTurn(sessionId, prompt, key)).inputId, user.inputId);
    assert.equal((await api.inputReceipt(sessionId, key)).status, "accepted");
    await timers.create(scope, id, {
      name: behavior,
      prompt: fake.prompt("tick_" + behavior, { firstByteMs: 7000 }),
      timing: { kind: "cron", expression: "* * * * *", timezone: "UTC" },
      behavior,
    });
    plans.push({ id, sessionId, behavior, scope });
  }
  const draftSession = plans[0].sessionId;
  const { upload } = await readyTextUpload(pool, identity.tenantId, draftSession);
  const draft = await api.acceptTurn(
    draftSession,
    "withdraw without a Turn",
    "draft:" + randomUUID(),
    undefined,
    [upload],
    "follow_up",
  );
  const pinCount = async () =>
    (
      await pool.query(
        "select from public.session_upload_pins where tenant_id=$1 and session_id=$2 and input_id=$3 and upload_id=$4",
        [identity.tenantId, draftSession, draft.inputId, upload],
      )
    ).rowCount;
  assert.equal(draft.turnId, null);
  assert.equal(await pinCount(), 1);
  const queue = await api.getInputQueue(draftSession);
  assert(queue.items.some((item) => item.inputId === draft.inputId));
  await api.mutateQueuedInput(
    draftSession,
    draft.inputId,
    { action: "cancel", revision: queue.revision },
    "takeback:" + randomUUID(),
  );
  assert.equal(await pinCount(), 1);
  assert.equal((await api.getReturnedInputs(draftSession)).items[0].uploads[0].id, upload);
  await api.acknowledgeReturnedInputs(draftSession, draft.inputId);
  assert.equal(await pinCount(), 0);
  async function minute(n, admitted) {
    now = new Date(Date.UTC(2099, 0, 1, 0, n));
    const r = await timers.dispatchDue();
    assert.equal(r.admitted, admitted);
  }
  const mail = async (p) =>
    (
      await pool.query(
        "select id,turn_id,mode,state,starts_turn from pma_segments.user_or_agent_messages where tenant_id=$1 and session_id=$2 and sender_id=$3 and source='schedule' order by position",
        [identity.tenantId, p.sessionId, p.id],
      )
    ).rows;
  await minute(1, 2);
  await minute(2, 0);
  for (const p of plans) {
    const rows = await mail(p);
    assert.equal(rows.length, 1);
    assert.equal(rows[0].turn_id, null);
    assert.equal(rows[0].mode, p.behavior === "steer" ? "steer" : "follow_up");
    assert.equal(
      (
        await pool.query(
          "select from pma_segments.turns where flow_id=$1 and state='queued' and lease_id is null",
          [p.sessionId],
        )
      ).rowCount,
      1,
    );
  }
  await startWorker(0);
  await until(
    "both scheduled messages adopted into running human Turns",
    async () => {
      for (const p of plans) {
        const [m] = await mail(p);
        if (m.state !== "placed" || !m.turn_id) return false;
        assert.equal(m.starts_turn, false);
        const turn = (
          await pool.query("select state,scheduled_origin from pma_segments.turns where id=$1", [
            m.turn_id,
          ])
        ).rows[0];
        assert.equal(turn.scheduled_origin, null);
        if (turn.state !== "running") return false;
      }
      return true;
    },
    30000,
  );
  for (const plan of plans) {
    const [m] = await mail(plan);
    const detail = await api.getConversation(plan.sessionId);
    const group = displaySections(detail).find((section) =>
      section.transcript?.items.some((item) => item.kind === "user" && item.inputId === m.id),
    );
    assert(group);
    assert.equal(group.scheduledOrigin, undefined);
    await assert.rejects(
      api.stopSession(plan.sessionId, await browserPosition(api, plan.sessionId), {
        scheduleId: plan.id,
      }),
      { status: 409, message: "This Session position cannot be stopped" },
    );
    const item = group.transcript.items.find((i) => i.kind === "user" && i.inputId === m.id);
    assert.equal(item?.scheduledOrigin?.scheduleId, plan.id);
    assert.equal(item.scheduledOrigin.name, plan.behavior);
  }
  await minute(3, 1);
  assert.equal((await mail(plans[0])).length, 2);
  assert.equal((await mail(plans[1])).length, 1);
  const previous = (await mail(plans[1]))[0].turn_id;
  await until(
    "non-overlapping Turn sealed",
    async () =>
      (
        await pool.query(
          "select from pma_segments.turns where id=$1 and state='completed' and output_sealed_at is not null",
          [previous],
        )
      ).rowCount,
    30000,
  );
  // The second tick may have opened its own Turn after the human Turn ended.
  // The schedule page can only offer Stop for that independently opened work.
  const [firstSteer, secondSteer] = await mail(plans[0]);
  const deletion = await api.deleteSchedule(plans[0].sessionId, plans[0].id, "1");
  if (deletion.activeRun) {
    const [original, latest] = await mail(plans[0]);
    assert.equal(latest.id, secondSteer.id);
    assert(latest.starts_turn);
    assert.equal(deletion.activeRun.turnId, latest.turn_id);
    assert.notEqual(deletion.activeRun.turnId, original.turn_id);
  }
  assert.equal(firstSteer.starts_turn, false);
  await minute(4, 1);
  assert.equal((await mail(plans[1])).length, 2);
  for (const behavior of ["steer", "non_overlapping"]) {
    const { sessionId } = await api.createSession(
      project.projectId,
      project.workspaceId,
      "Agent configures a schedule",
      "elastic",
    );
    const key = "tool_" + behavior;
    await api.acceptTurn(
      sessionId,
      fake.prompt(key, { kind: "schedule", behavior, rounds: 1 }),
      "turn:" + randomUUID(),
    );
    await until(
      "schedule tool created the requested behavior and returned a native result",
      async () => {
        const r = await pool.query(
          `select p.behavior from public.session_schedules p join pma_segments.sessions s on s.id=p.session_id and s.tenant_id=p.tenant_id
        join pma_segments.turns t on t.flow_id=s.flow_id and t.tenant_id=s.tenant_id
        join pma_segments.messages m on m.flow_id=t.flow_id and m.tenant_id=t.tenant_id and m.source_offset<=t.output_seal_offset
        and m.source_offset>coalesce((select max(prior.output_seal_offset) from pma_segments.turns prior
          where prior.tenant_id=t.tenant_id and prior.flow_id=t.flow_id and prior.mailbox_position<t.mailbox_position),-1) where p.tenant_id=$1 and p.session_id=$2 and p.name=$3
        and t.state='completed' and m.role='toolResult' and (m.content::jsonb#>>'{model,0,isError}')::boolean=false`,
          [identity.tenantId, sessionId, key],
        );
        return r.rows.length === 1 && r.rows[0].behavior === behavior;
      },
      30000,
    );
    const {
      rows: [created],
    } = await pool.query(
      "select id,revision from public.session_schedules where tenant_id=$1 and session_id=$2 and name=$3",
      [identity.tenantId, sessionId, key],
    );
    const pause = { id: created.id, revision: created.revision };
    await api.acceptTurn(
      sessionId,
      fake.prompt("pause_" + behavior, {
        kind: "schedule",
        pauseScheduleId: pause.id,
        pauseScheduleRevision: pause.revision,
        rounds: 1,
      }),
      "turn:" + randomUUID(),
    );
    const saved = await until(
      "pause command receipt and canonical result",
      async () => {
        const {
          rows: [r],
        } = await pool.query(
          `select t.id root,d.writer,d.destination,d.caller_lane lane,d.caller_task task,d.call_id call,d.operation_id operation,
        m.commit_seq seq,d.value,(b.content::jsonb->>'fencingToken')::int epoch from pma_segments.subagent_deliveries d
        join pma_segments.turns t on t.id=d.root_id
        join pma_segments.messages m on m.tenant_id=t.tenant_id and m.flow_id=t.flow_id and m.role='pma.tool-intent' and (m.content::jsonb->>'operationId')::uuid=d.operation_id
        join pma_segments.messages b on b.tenant_id=t.tenant_id and b.flow_id=t.flow_id and b.sealed_writer_id=d.writer
        where d.tool='schedule' and d.sent and t.state='completed' and m.tenant_id=$1
          and (d.value->>'text')::jsonb->>'id'=$2 and (d.value->>'text')::jsonb->>'state'='paused'
          and exists(select from pma_segments.messages result where result.tenant_id=t.tenant_id and result.flow_id=t.flow_id and result.source_offset between m.source_offset and t.output_seal_offset and result.role='toolResult'
            and result.content::jsonb#>>'{model,0,toolCallId}'=d.call_id and result.content::jsonb#>>'{model,0,isError}'='false')`,
          [identity.tenantId, created.id],
        );
        return r;
      },
      30000,
    );
    const offer = {
      tenant: identity.tenantId,
      session: sessionId,
      turnId: saved.root,
      writer: saved.writer,
      epoch: saved.epoch,
      implementation: version,
      operation: saved.operation,
      lane: Number(saved.lane),
      task: Number(saved.task),
      destination: saved.destination,
      tool: "schedule",
      anchor: null,
      input: { args: { action: "pause", ...pause }, call: saved.call, seq: Number(saved.seq) },
    };
    const post = (o) =>
      fetch(executor + "/internal/v1/subagents/accept", {
        method: "POST",
        headers,
        body: JSON.stringify(o),
      });
    assert.deepEqual(
      await Promise.all([post(offer), post(offer)].map(async (r) => (await r).status)),
      [202, 202],
    );
    assert.equal(
      (
        await post({
          ...offer,
          input: { ...offer.input, args: { ...offer.input.args, action: "resume" } },
        })
      ).status,
      409,
    );
    assert.equal((await post({ ...offer, operation: randomUUID() })).status, 409);
    const {
      rows: [after],
    } = await pool.query("select revision,enabled from public.session_schedules where id=$1", [
      created.id,
    ]);
    assert.deepEqual(after, { revision: String(BigInt(created.revision) + 1n), enabled: false });
    assert.deepEqual(
      (
        await pool.query(
          "select value from pma_segments.subagent_deliveries where operation_id=$1",
          [saved.operation],
        )
      ).rows,
      [{ value: saved.value }],
    );
    if (behavior === "steer") {
      // In this disposable fixture recreate the pre-pause state for the exact
      // HTTP offer, then fail its receipt insert after the mutation ran.
      const c = await pool.connect();
      try {
        await c.query("begin");
        await c.query("delete from pma_segments.subagent_deliveries where operation_id=$1", [
          offer.operation,
        ]);
        await c.query(
          "update public.session_schedules set enabled=true,revision=$2,available_at=next_fire_at where id=$1",
          [created.id, created.revision],
        );
        await c.query(
          "alter table pma_segments.subagent_deliveries add constraint fixture_hold_schedule_receipt check(tool <> 'schedule') not valid",
        );
        await c.query("commit");
        assert.equal((await post(offer)).status, 503);
        assert.deepEqual(
          (
            await c.query("select enabled,revision from public.session_schedules where id=$1", [
              created.id,
            ])
          ).rows,
          [{ enabled: true, revision: created.revision }],
        );
        assert.equal(
          (
            await c.query("select from pma_segments.subagent_deliveries where operation_id=$1", [
              offer.operation,
            ])
          ).rowCount,
          0,
        );
      } finally {
        await c.query("rollback");
        await c.query(
          "alter table pma_segments.subagent_deliveries drop constraint if exists fixture_hold_schedule_receipt",
        );
        c.release();
      }
      assert.equal((await post(offer)).status, 202);
      assert.deepEqual(
        (
          await pool.query("select enabled,revision from public.session_schedules where id=$1", [
            created.id,
          ])
        ).rows,
        [after],
      );
    }
  }
  console.log(
    "Schedule execution, canonical replies, idempotent pause, receipt rollback, and both timed mailbox behaviors verified.",
  );
}

async function checkScheduledForkHistory({
  tool,
  remote,
  api,
  pool,
  project,
  identity,
  fake,
  startWorker,
  until,
  timers,
  advance,
}) {
  const { sessionId } = await api.createSession(
    project.projectId,
    project.workspaceId,
    "schedule history",
    "elastic",
  );
  await startWorker(0);
  const { upload, object } = await readyTextUpload(pool, identity.tenantId, sessionId);
  const userText = fake.prompt("before_scheduled_history");
  const accepted = await api.acceptTurn(sessionId, userText, "upload:" + randomUUID(), undefined, [
    upload,
  ]);
  const prior = await until(
    "completed chat with uploaded input",
    async () =>
      (
        await pool.query(
          `select t.id,m.entry_id from pma_segments.turns t join pma_segments.messages m on m.tenant_id=t.tenant_id and m.flow_id=t.flow_id and m.source_offset<=t.output_seal_offset and m.role='assistant'
      where exists(select from pma_segments.user_or_agent_messages opener where opener.turn_id=t.id and opener.starts_turn and opener.id=$1) and t.state='completed' order by m.commit_seq desc limit 1`,
          [accepted.inputId],
        )
      ).rows[0],
    45000,
  );
  const planId = randomUUID(),
    scope = { tenantId: identity.tenantId, sessionId };
  await timers.create(scope, planId, {
    name: "Daily review",
    prompt: fake.prompt("scheduled_history", {
      kind: "mcp",
      toolName: tool,
      rounds: 32,
      toolDelayMs: 50,
    }),
    timing: { kind: "cron", expression: "* * * * *", timezone: "Asia/Shanghai" },
    behavior: "non_overlapping",
  });
  advance();
  assert.equal((await timers.dispatchDue()).admitted, 1);
  const pending = await until(
    "MCP received first admitted tool and the page can reload its arguments",
    async () => {
      if (!remote.state.calls.length) return;
      const detail = await api.getConversation(sessionId);
      return detail.turns
        .flatMap((t) => t.transcript?.items ?? [])
        .find(
          (i) =>
            i.kind === "tool" &&
            i.status === "running" &&
            i.toolName === tool &&
            i.input?.text?.includes("PMA_TOOL"),
        );
    },
    30000,
  );
  const intentCursor = pending.historyCursor;
  remote.release("PMA_TOOL scheduled_history 1");
  const row = await until(
    "settled scheduled opening",
    async () =>
      (
        await pool.query(
          `select t.id,m.entry_id,t.scheduled_origin from pma_segments.turns t join pma_segments.messages m on m.tenant_id=t.tenant_id and m.flow_id=t.flow_id and m.source_offset<=t.output_seal_offset
        where t.flow_id=$1 and t.scheduled_origin is not null and t.state='completed' and m.role='assistant' and m.entry_id is not null order by m.commit_seq desc,m.ordinal desc limit 1`,
          [sessionId],
        )
      ).rows[0],
    45000,
  );
  const sinceIntent = await api.getConversation(sessionId, { after: intentCursor });
  assert(
    sinceIntent.turns
      .flatMap((t) => t.transcript?.items ?? [])
      .some(
        (i) => i.kind === "tool" && i.toolCallId === pending.toolCallId && i.status === "completed",
      ),
  );
  assert.equal(
    (
      await pool.query(
        "select from pg_attribute where attrelid='pma_segments.turns'::regclass and attname='history_head' and not attisdropped",
      )
    ).rowCount,
    0,
  );
  const fork = (
    await api.forkConversation(
      sessionId,
      row.id,
      String(row.entry_id),
      undefined,
      "fork:" + randomUUID(),
    )
  ).session.sessionId;
  const joined = async (session) => {
    let page = await api.getConversation(session),
      all = [page];
    const cursors = new Set();
    while (page.history.hasBefore) {
      assert(!cursors.has(page.history.before), "History page cursor repeated");
      cursors.add(page.history.before);
      page = await api.getConversation(session, { before: page.history.before });
      all.unshift(page);
    }
    return all;
  };
  const pages = await joined(fork);
  assert(pages.length >= 2, "A single long Turn must span pages");
  const before = pages[0];
  assert.deepEqual(
    before.turns.find((t) => t.turnId === row.id)?.scheduledOrigin,
    row.scheduled_origin,
  );
  await api.deleteConversation(sessionId);
  const afterPages = await joined(fork);
  const after = afterPages[0];
  const retainedUpload = afterPages
    .flatMap((p) => p.turns)
    .find((t) => t.turnId === prior.id && t.prompt);
  assert.equal(retainedUpload?.prompt, userText);
  assert.equal(retainedUpload?.uploads?.[0].id, upload);
  const allTools = afterPages
    .flatMap((p) => p.turns.flatMap((t) => t.transcript?.items ?? []))
    .filter((i) => i.kind === "tool");
  assert.equal(allTools.length, 32);
  assert.equal(new Set(allTools.map((i) => i.toolCallId)).size, 32);
  assert(allTools.every((i) => i.status === "completed" && i.input !== null));
  assert.deepEqual(
    after.turns.find((t) => t.turnId === row.id)?.scheduledOrigin,
    row.scheduled_origin,
  );
  const {
    rows: [source],
  } = await pool.query(
    `select m.input_display, m.content,m.source_input_id,
      (select count(*)::int from pma_segments.user_or_agent_messages u where u.turn_id=m.run_id) as mail,
      (select count(*)::int from public.session_schedules p where p.id=$2) as plans
      from pma_segments.messages m where m.run_id=$1 and m.input_display ? 'initial'`,
    [row.id, planId],
  );
  assert.equal(source.mail, 0);
  assert.deepEqual(source.input_display.scheduledOrigin, row.scheduled_origin);
  assert.equal(source.plans, 0);
  await verifyRestrictedHistoryReader(pool, identity.tenantId, fork, afterPages, row.id, object);
  const added = await api.acceptTurn(fork, fake.prompt("nested_history"), "nested:" + randomUUID());
  const last = await until(
    "original source and branch-local Turn are both visible",
    async () =>
      (
        await pool.query(
          `select t.id,m.entry_id from pma_segments.turns t join pma_segments.messages m on m.tenant_id=t.tenant_id and m.flow_id=t.flow_id and m.source_offset<=t.output_seal_offset and m.role='assistant'
    where exists(select from pma_segments.user_or_agent_messages opener where opener.turn_id=t.id and opener.starts_turn and opener.id=$1) and t.state='completed' order by m.commit_seq desc limit 1`,
          [added.inputId],
        )
      ).rows[0],
  );
  const nested = (
    await api.forkConversation(
      fork,
      last.id,
      String(last.entry_id),
      undefined,
      "fork:" + randomUUID(),
    )
  ).session.sessionId;
  const oldCursor = after.history.after;
  await api.pruneConversation(fork, prior.id, String(prior.entry_id), "prune:" + randomUUID());
  await assert.rejects(api.getConversation(fork, { after: oldCursor }), (e) => e.status === 404);
  const pruned = await api.getConversation(fork);
  assert.deepEqual(
    pruned.turns.map((t) => t.turnId),
    [prior.id],
  );
  assert.equal(pruned.turns[0].uploads[0].id, upload);
  const nestedPages = await joined(nested);
  const nestedTurns = nestedPages.flatMap((p) => p.turns);
  assert(nestedTurns.some((t) => t.turnId === row.id && t.scheduledOrigin?.scheduleId === planId));
  assert(nestedTurns.some((t) => t.turnId === last.id && t.prompt));
  await verifyRestrictedHistoryReader(pool, identity.tenantId, nested, nestedPages, row.id, object);
  console.log(
    JSON.stringify({
      event: "session.schedule_fork",
      originFields: Object.keys(row.scheduled_origin),
      bodyDisplayFields: Object.keys(source.input_display),
      mailAfterDelete: source.mail,
      plansAfterDelete: source.plans,
      openingContainsPlanId: JSON.stringify(source).includes(planId),
      forkShowsOrigin: true,
      pages: afterPages.length,
      acceptedTools: allTools.length,
      pendingToolRestored: true,
      verifiedWithoutTurnGrants: true,
      retainedAttachment: true,
      staleCursorRejected: true,
    }),
  );
}

// A view with an unused Turn join can look correct in SQL snapshots. An
// invoker with no access to the scheduling table exercises the real reader.
async function verifyRestrictedHistoryReader(pool, tenant, session, pages, turn, asset) {
  const { createDatabase } = await import("@pi-cloud/database");
  const { ConversationReader } =
    await import("../../../packages/control-plane/src/conversation-reader.ts");
  const { ConversationTreeService } =
    await import("../../../packages/control-plane/src/conversation-tree-service.ts");
  const { segmentHistoryTransactions } =
    await import("../../../packages/control-plane/src/segment-history-transactions.ts");
  const name = "history_" + randomUUID().replaceAll("-", "");
  await pool.query("create role " + name);
  let db;
  try {
    await pool.query("grant usage on schema pma_session_reads,pma_segments to " + name);
    await pool.query(
      "grant select on pma_session_reads.sessions,public.sessions,public.projects,public.workspaces,public.environment_versions,public.environment_validations,pma_segments.messages,pma_segments.sessions,pma_segments.flow_segments,pma_segments.chat_history_windows,pma_segments.chat_history_records,pma_segments.chat_frozen_history,pma_segments.user_or_agent_messages,pma_segments.flow_input_assets to " +
        name,
    );
    const url = new URL(pool.options.connectionString);
    url.searchParams.set(
      "options",
      "-c role=" + name + " -c search_path=pma_session_reads,pma_segments,public",
    );
    db = createDatabase({ connectionString: url.href });
    const { sql } = await import("kysely");
    const {
      rows: [image],
    } =
      await sql`select pma_segments.visible_message_attachment(${tenant}::uuid,${session}::uuid,${asset}::uuid) as visible`.execute(
        db,
      );
    assert(image.visible, "A shared adopted upload must stay downloadable without Turn SELECT");

    await assert.rejects(sql`select id from pma_segments.turns limit 1`.execute(db), {
      code: "42501",
    });
    assert.equal(
      (await sql`select to_regclass('pma_segments.runs') as relation`.execute(db)).rows[0].relation,
      null,
    );
    const dependencies = await sql`with recursive used(oid) as (
      values ('pma_session_reads.sessions'::regclass::oid),('pma_segments.chat_history_windows'::regclass::oid),
        ('pma_segments.chat_history_records'::regclass::oid)
      union select d.refobjid from used u join pg_rewrite r on r.ev_class=u.oid
        join pg_depend d on d.classid='pg_rewrite'::regclass and d.objid=r.oid and d.refclassid='pg_class'::regclass)
      select oid from used where oid='pma_segments.turns'::regclass`.execute(db);
    assert.equal(
      dependencies.rows.length,
      0,
      "A history view still depends on a scheduling relation",
    );
    const reader = new ConversationReader(db, tenant, true, true, true);
    const view = await reader.getConversationView(session, {}, { includeCompact: true });
    assert.deepEqual(view.conversation.turns, pages.at(-1).turns);
    assert((await reader.listConversations()).conversations.some((s) => s.sessionId === session));
    const exported = [];
    for await (const page of reader.completedHistoryPages(session)) exported.push(page);
    const keys = (all) =>
      all
        .flatMap((page) => page.turns.flatMap((t) => t.transcript?.items ?? []))
        .map((i) => i.historyCursor);
    assert.deepEqual(keys(exported), keys(pages));
    const tree = new ConversationTreeService({
      database: db,
      readDatabase: db,
      messageHistoryMutations: segmentHistoryTransactions("pma_segments", true),
    });
    const treePage = await tree.tree(tenant, session, "focus", { aroundTurnId: turn });
    assert(treePage.branches.some((b) => b.entries.some((e) => e.turnId === turn)));
  } finally {
    await db?.destroy();
    await pool.query("drop owned by " + name);
    await pool.query("drop role " + name);
  }
}
