import { readyTextUpload } from "./check-serving-turn-references.mjs";
import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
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
    assert.equal(user.turnId, null);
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
  assert.equal(queue.items.find((i) => i.inputId === draft.inputId).runId, null);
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
      (await pool.query("select from pma_segments.turns where session_id=$1", [p.sessionId]))
        .rowCount,
      0,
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
  // Delete the steer plan: it injected into a human Turn and confers no Stop.
  assert.equal((await api.deleteSchedule(plans[0].sessionId, plans[0].id, "1")).activeRun, null);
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
          `select p.behavior from public.session_schedules p join pma_segments.turns t on t.session_id=p.session_id
        join pma_segments.messages m on m.run_id=t.id where p.tenant_id=$1 and p.session_id=$2 and p.name=$3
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
        join pma_segments.messages m on m.run_id=d.root_id and m.role='pma.tool-intent' and (m.content::jsonb->>'operationId')::uuid=d.operation_id
        join pma_segments.turns t on t.id=d.root_id join pma_segments.messages b on b.run_id=t.id and b.sealed_writer_id=d.writer
        where d.tool='schedule' and d.sent and t.state='completed' and m.tenant_id=$1
          and (d.value->>'text')::jsonb->>'id'=$2 and (d.value->>'text')::jsonb->>'state'='paused'
          and exists(select from pma_segments.messages result where result.run_id=t.id and result.role='toolResult'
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
      root: saved.root,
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
  const planId = randomUUID(),
    scope = { tenantId: identity.tenantId, sessionId };
  await timers.create(scope, planId, {
    name: "Daily review",
    prompt: fake.prompt("scheduled_history"),
    timing: { kind: "cron", expression: "* * * * *", timezone: "Asia/Shanghai" },
    behavior: "non_overlapping",
  });
  advance();
  assert.equal((await timers.dispatchDue()).admitted, 1);
  await startWorker(0);
  const row = await until(
    "settled scheduled opening",
    async () =>
      (
        await pool.query(
          `select t.id,m.entry_id,t.scheduled_origin from pma_segments.turns t join pma_segments.messages m on m.run_id=t.id
        where t.session_id=$1 and t.state='completed' and m.role='assistant' and m.entry_id is not null`,
          [sessionId],
        )
      ).rows[0],
    45000,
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
  const before = await api.getConversation(fork);
  assert.deepEqual(
    before.turns.find((t) => t.turnId === row.id)?.scheduledOrigin,
    row.scheduled_origin,
  );
  await api.deleteConversation(sessionId);
  const after = await api.getConversation(fork);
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
  console.log(
    JSON.stringify({
      event: "session.schedule_fork",
      originFields: Object.keys(row.scheduled_origin),
      bodyDisplayFields: Object.keys(source.input_display),
      mailAfterDelete: source.mail,
      plansAfterDelete: source.plans,
      openingContainsPlanId: JSON.stringify(source).includes(planId),
      forkShowsOrigin: true,
    }),
  );
}
