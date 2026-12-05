import assert from "node:assert/strict";
import { createHash, randomUUID } from "node:crypto";
import { sql } from "kysely";
import { decodeFlowPosition } from "@pi-cloud/runtime-core/flow-history-position";
import { createDatabase } from "@pi-cloud/database";
import { kafkaProducerLane } from "@pi-cloud/runtime-core/kafka-accepted-fact";
import { SegmentInputs } from "./segment-inputs.mjs";
import { paths } from "../../serving/independent-session/config.mjs";

// Pause the real observer, leaving the HTTP, scheduling, projection and mailbox paths live.
export async function checkPreparedPruneFamily({
  api,
  pool,
  identity,
  session,
  anchor,
  handoff,
  topic,
  partitions,
  claimedInput,
  fake,
  until,
}) {
  const tenant = identity.tenantId,
    key = randomUUID();
  const launched = await claimedInput(
    session,
    fake.prompt("prune_family", { kind: "children", children: 1 }),
    randomUUID(),
  );
  const child = await until(
    "settled managed child",
    async () =>
      (
        await pool.query(
          `select s.id from pma_segments.sessions s
    join pma_segments.turns c on c.flow_id=s.flow_id and c.tenant_id=s.tenant_id
    join pma_segments.turns p on p.id=$2 where s.parent_session_id=$1 and c.state='completed' and p.state='completed'`,
          [session, launched.turnId],
        )
      ).rows[0]?.id,
  );
  const childHistory = await api.getConversation(child);
  const last = childHistory.turns
    .flatMap((t) => t.transcript?.items ?? [])
    .findLast((i) => i.kind === "text" && i.historyCursor);
  const manual = (
    await api.forkAtPosition(child, last.historyCursor, "Independent child history", randomUUID())
  ).session.sessionId;
  const lock = await pool.connect();
  const mailDb = createDatabase({ connectionString: paths(pool.options.connectionString).write });
  const inbox = new SegmentInputs(mailDb);
  const state = async (id) =>
    (await pool.query("select state from pma_segments.turns where id=$1", [id])).rows[0]?.state;
  const hold = async (id) => {
    await lock.query("begin");
    const held = await lock.query(
      "select from pma_segments.control_seal_positions where topic=$1 and partition=$2 for update",
      [topic, kafkaProducerLane(id, partitions)],
    );
    assert.equal(held.rowCount, 1);
  };
  let prune,
    accepted = [];
  try {
    await hold(child);
    const toChild = (text) =>
      inbox.admit({
        tenant,
        session: child,
        source: "agent",
        sender: session,
        mode: "steer",
        id: randomUUID(),
        text,
      });
    const active = await toChild(fake.prompt("still_running"));
    await until("running child", async () => (await state(active.turn_id)) === "running");
    await assert.rejects(api.pruneAtPosition(session, anchor, key), (e) => e.status === 409);
    assert.equal(
      (
        await pool.query("select from pma_segments.history_prune_requests where request_key=$1", [
          key,
        ])
      ).rowCount,
      0,
    );
    await lock.query("commit");
    await until(
      "child final seal observed",
      async () => (await state(active.turn_id)) === "completed",
    );

    await hold(session);
    // Commit a new, unclaimed child Turn and the parent reservation together. Its
    // ready notification reaches real Workers while the observer is still locked.
    const queued = await mailDb.transaction().execute(async (tx) => {
      const letter = await inbox.admitIn(tx, {
        tenant,
        session: child,
        sender: session,
        source: "agent",
        mode: "steer",
        id: randomUUID(),
        text: fake.prompt("must_not_run"),
      });
      const digest = createHash("sha256")
        .update(JSON.stringify({ position: anchor }))
        .digest("hex");
      await sql`select * from reserve_history_prune(${tenant}::uuid,${session}::uuid,${key},${digest},${anchor},${JSON.stringify(decodeFlowPosition(anchor, session))}::jsonb)`.execute(
        tx,
      );
      return letter.turn_id;
    });
    assert(queued);
    prune = api.pruneAtPosition(session, anchor, key);
    prune.catch(() => {});
    const reservation = await until(
      "child reserved and cut projected",
      async () =>
        (
          await pool.query(
            `select r.new_flow from pma_segments.history_prune_requests r
      join pma_segments.sessions c on c.pending_prune=r.operation_id and c.id=$2
      join pma_segments.messages m on m.tenant_id=r.tenant_id and m.flow_id=r.new_flow and m.role='pma.history-prune' where r.request_key=$1`,
            [key, child],
          )
        ).rows[0],
    );
    await assert.rejects(toChild("late input for a retiring child"), /being pruned/);
    await assert.rejects(api.deleteConversation(session), (e) => e.status === 409);
    const schedule = randomUUID();
    for (const source of ["agent", "schedule"]) {
      const id = randomUUID(),
        input = await inbox.admit({
          tenant,
          session,
          id,
          sender: source === "agent" ? manual : schedule,
          source,
          mode: "follow_up",
          text: fake.prompt("held_" + source),
          ...(source === "schedule"
            ? {
                scheduledOrigin: {
                  kind: "schedule",
                  scheduleId: schedule,
                  name: "Due during prune",
                  revision: "1",
                  scheduledAt: new Date().toISOString(),
                  timezone: "UTC",
                },
              }
            : {}),
        });
      assert.equal(input.turn_id, null);
      assert.equal(input.state, "pending");
      accepted.push(id);
    }
    assert.equal(await state(queued), "queued");
    handoff?.stop();
    await lock.query("commit");
    const receipt = await prune.catch((error) => {
      // The deliberately held observer may outlive the original HTTP acknowledgement.
      if (!handoff || error.code !== "input_delivery_unavailable") throw error;
      return api.pruneAtPosition(session, anchor, key);
    });
    assert.equal(receipt.prunedSessionCount, 1);
    if (handoff) await handoff.start();
    assert.equal(await state(queued), "cancelled");
    await until(
      "both letters adopted on destination",
      async () =>
        (
          await pool.query(
            `select count(distinct source_input_id)::int as n from pma_segments.messages where tenant_id=$1 and flow_id=$2 and source_input_id=any($3::text[])`,
            [tenant, reservation.new_flow, accepted],
          )
        ).rows[0].n === 2,
    );
    assert.equal(
      (
        await pool.query("select from pma_segments.sessions where tenant_id=$1 and id=$2", [
          tenant,
          child,
        ])
      ).rowCount,
      0,
    );
    assert((await api.getConversation(manual)).turns.length);
  } finally {
    await lock.query("rollback");
    lock.release();
    await mailDb.destroy();
    await prune?.catch(() => {});
  }
}
