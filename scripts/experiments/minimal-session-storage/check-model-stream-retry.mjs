import { createExecutionReference } from "@pi-cloud/protocol";
import { SessionLeaseCoordinator } from "../../../packages/runtime-core/src/session-lease-coordinator.ts";
import { EnvironmentRecovery } from "../../../packages/sandbox-control/src/environment-recovery.ts";
import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";

// Validate the SQL consumers against the installed view. The physical provider
// is a fixture; grants, leases and the live identity come from the real Turn.
async function checkActiveScope(db, session, row) {
  const ref = (id, fence = Number(row.fencing_token)) =>
    createExecutionReference(row.lease_id, id, fence);
  const request = {
    tenantId: row.tenant_id,
    sessionId: session,
    projectId: row.project_id,
    workspaceId: row.workspace_id,
    runId: row.turn_id,
    turnId: row.turn_id,
  };
  const coordinator = new SessionLeaseCoordinator({
    database: db,
    workerId: row.worker_id,
    independentSession: true,
  });
  await coordinator.assertCurrentGrant(request, { executionReference: ref(row.turn_id) });
  const different = randomUUID();
  await assert.rejects(
    coordinator.assertCurrentGrant(
      { ...request, runId: different },
      { executionReference: ref(different) },
    ),
    (e) => e.code === "stale_session_lease",
  );
  await assert.rejects(
    coordinator.assertCurrentGrant(
      { ...request, turnId: different },
      { executionReference: ref(row.turn_id) },
    ),
    (e) => e.code === "stale_session_lease",
  );
  const target = {
    apiUrl: "http://127.0.0.1/",
    nodeId: "fixture",
    sandboxId: "fixture",
    bootId: randomUUID(),
  };
  let probes = 0;
  const recovery = new EnvironmentRecovery({
    database: db,
    independentGrants: true,
    owner: () => () => true,
    environments: {
      ensure: async () => ({
        bindingId: "fixture",
        descriptor: { target },
        snapshot: { physicalActivationId: "fixture" },
      }),
    },
    probe: async () => {
      probes++;
    },
  });
  const env = {
    piSessionId: session,
    executionMode: "elastic",
    assignment: { ...request, executionReference: ref(row.turn_id) },
  };
  const signal = new AbortController().signal;
  await recovery.recover(env, signal);
  await assert.rejects(
    recovery.recover(
      { ...env, assignment: { ...env.assignment, executionReference: ref(different) } },
      signal,
    ),
    (e) => e.code === "environment_recovery_revoked",
  );
  await assert.rejects(
    recovery.recover(
      {
        ...env,
        assignment: {
          ...env.assignment,
          executionReference: ref(row.turn_id, Number(row.fencing_token) + 1),
        },
      },
      signal,
    ),
    (e) => e.code === "environment_recovery_revoked",
  );
  assert.equal(probes, 1);
}

export async function checkModelStreamRetry({
  api,
  session,
  pool,
  db,
  fake,
  until,
  startWorker,
  retryText,
  retryInputs,
}) {
  const observe = new AbortController();
  let subscribed = false,
    visible = false;
  const stream = api.streamSession({
    sessionId: session,
    signal: observe.signal,
    onStatus() {},
    onSnapshot() {
      subscribed = true;
    },
    onOutput(e) {
      if (e.type === "assistant.text.delta" && e.payload.text.includes(retryText)) visible = true;
    },
  });
  try {
    await until("Session subscription", () => subscribed);
    await startWorker(0);
    const opened = await api.acceptTurn(session, fake.prompt("retry_weather"), randomUUID());
    await until("first partial reached the browser", () => visible, 30000);
    const live = (
      await pool.query(
        "select tenant_id,project_id,workspace_id,worker_id,turn_id,lease_id,fencing_token from public.active_execution_scopes where session_id=$1",
        [session],
      )
    ).rows;
    assert.equal(live.length, 1);
    assert.equal(live[0].turn_id, opened.turnId);
    await checkActiveScope(db, session, live[0]);
    fake.interruptResponse();
    await until(
      "same Turn completed after an interrupted response",
      async () =>
        (await pool.query("select state from pma_segments.turns where id=$1", [opened.turnId]))
          .rows[0].state === "completed",
      45000,
    );
    assert.equal(retryInputs.length, 2);
    assert.deepEqual(retryInputs[0].input, retryInputs[1].input);
    assert(!JSON.stringify(retryInputs[1].input).includes(retryText));
    assert.equal(retryInputs[1].previous, undefined);
    const { rows } = await pool.query(
      `select m.commit_seq,m.ordinal,m.entry_id,m.content::jsonb#>>'{model,0,stopReason}' as reason,
        m.content::jsonb#>'{model,0,content}' as blocks from pma_segments.messages m join pma_segments.turns t on t.tenant_id=m.tenant_id and t.flow_id=m.flow_id
        where t.id=$1 and m.role='assistant' order by m.commit_seq,m.ordinal`,
      [opened.turnId],
    );
    assert.equal(rows.length, 2);
    assert.equal(rows[0].reason, "error");
    assert(rows[0].blocks.some((b) => b.text === retryText));
    assert.equal(rows[1].reason, "stop");
    assert(rows[1].blocks.some((b) => b.text?.includes("retry_weather")));
    assert(BigInt(rows[0].commit_seq) < BigInt(rows[1].commit_seq));
    assert.notEqual(rows[0].entry_id, rows[1].entry_id);
    const seals = (
      await pool.query(
        `select content::jsonb->>'outcome' as outcome from pma_segments.messages where flow_id=(select flow_id from pma_segments.turns where id=$1) and sealed_writer_id is not null`,
        [opened.turnId],
      )
    ).rows;
    assert.deepEqual(seals, [{ outcome: "completed" }]);
    assert.equal(
      (
        await pool.query(
          "select count(*)::int n from public.session_leases where pi_session_id=$1",
          [session],
        )
      ).rows[0].n,
      1,
    );
    const view = await api.getConversation(session);
    console.log(
      JSON.stringify({
        event: "model.stream_retry",
        sends: retryInputs.length,
        sameInput: true,
        retrySawPartial: false,
        seals: seals.map((s) => s.outcome),
        entries: rows.map(({ commit_seq, ordinal, entry_id, reason }) => ({
          commit_seq,
          ordinal,
          entry_id,
          reason,
        })),
        refreshedShowsPartial: view.timeline.records.some(
          (r) => r.item.kind === "text" && r.item.text === retryText,
        ),
      }),
    );
  } finally {
    fake.interruptResponse();
    observe.abort();
    await stream;
  }
}
