import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { browserPosition } from "./check-stop-position.mjs";
export async function checkWedgedWorker({
  api,
  pool,
  project,
  session,
  fake,
  startWorker,
  docker,
  until,
  health,
  hostPort,
  deadline,
}) {
  const first = await startWorker(0);
  const create = async (title) =>
    (await api.createSession(project.projectId, project.workspaceId, title, "elastic")).sessionId;
  const state = async (s) => (await api.getSessionWorkStatus(s)).phase;
  const hung = await api.acceptTurn(session, fake.prompt("wedged"), randomUUID());
  await until(
    "wedged native callback",
    () =>
      docker([
        "exec",
        first,
        "sh",
        "-c",
        "test ! -s /tmp/wedged-session || cat /tmp/wedged-session",
      ]).trim() === session,
  );
  const sibling = await create("sibling"),
    later = await create("queued after quarantine");
  const job = await api.acceptTurn(
    sibling,
    fake.prompt("sibling", { firstByteMs: 10000 }),
    randomUUID(),
  );
  await until("sibling model in flight", () => fake.metrics().inflight > 0);
  await api.stopSession(session, await browserPosition(api, session));
  await until("Stop settled before local cleanup", async () => (await state(session)) === "closed");
  await until("boot removed from scheduling", async () => !(await health(hostPort)), 10000);
  assert.equal(docker(["exec", first, "cat", "/tmp/missed-stop"]).trim(), "1");
  const pending = await api.acceptTurn(later, fake.prompt("replacement"), randomUUID());
  assert.equal(await state(later), "waiting");
  await until(
    "supervised process exited",
    () => docker(["inspect", "--format", "{{.State.Running}}", first]).trim() === "false",
    25000,
  );
  assert.equal(docker(["inspect", "--format", "{{.State.ExitCode}}", first]).trim(), "1");
  if (!deadline)
    await until(
      "original sibling seal settles without a replacement",
      async () => (await state(sibling)) === "closed",
      12000,
    );
  assert.equal(await state(later), "waiting");
  await startWorker(1);
  await until(
    "replacement served queued and surviving work",
    async () => (await state(later)) === "closed" && (await state(sibling)) === "closed",
    60000,
  );
  const { rows } = await pool.query(
    "select id,state from pma_segments.turns where id=any($1::uuid[])",
    [[hung.turnId, job.turnId, pending.turnId]],
  );
  assert(rows.every((r) => r.state === (r.id === hung.turnId ? "cancelled" : "completed")));
  const n = (
    await pool.query("select count(*)::int n from public.session_leases where pi_session_id=$1", [
      sibling,
    ])
  ).rows[0].n;
  assert.equal(n, deadline ? 2 : 1);
  console.log(
    JSON.stringify({
      event: "session.worker.wedged",
      missedStop: true,
      siblingLeases: n,
      bootExit: 1,
      queuedServed: true,
    }),
  );
}
