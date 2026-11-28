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
}) {
  let now = new Date("2099-01-01T00:00:00Z");
  const configured = segmentSchedules(db, new SegmentInputs(db));
  const timers = new SessionScheduleService({ ...configured.options, clock: () => now });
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
  }
  console.log(
    "Both recurring schedule behaviors verified at pending, native placement and Turn settlement; idle admission created no Turn.",
  );
}
