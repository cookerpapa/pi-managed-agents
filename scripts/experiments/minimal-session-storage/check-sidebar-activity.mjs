import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { ControlPlaneStore } from "../../../packages/control-plane/src/control-plane-store.ts";
import { insertHistoricalProject } from "../../../packages/database/test/fixtures/historical-project.ts";
import { createDatabase } from "@pi-cloud/database";
import { paths } from "../../serving/independent-session/config.mjs";
import { SegmentInputs } from "./segment-inputs.mjs";
import { readyTextUpload } from "./check-serving-turn-references.mjs";

export async function checkActivityUpgrade({ c, db, identity, owner, migrate }) {
  const product = new ControlPlaneStore({ database: db, ...identity });
  const { projectId, workspaceId } = await insertHistoricalProject(db, {
    tenantId: identity.tenantId,
    name: "Activity upgrade",
  });
  const ids = [];
  for (const title of ["With retained user mail", "No retained user mail"]) {
    const { sessionId } = await product.createSession(projectId, workspaceId, title, "elastic", {
      ownerUserId: identity.ownerUserId,
    });
    ids.push(sessionId);
  }
  const tenant = identity.tenantId;
  await c.query("insert into flows(tenant_id,flow_id) select $1,unnest($2::uuid[])", [tenant, ids]);
  await c.query(
    "insert into sessions(tenant_id,id,flow_id,family_id,agent_name) select $1,u,u,u,'root' from unnest($2::uuid[]) u",
    [tenant, ids],
  );
  const retained = (
    await c.query(
      `insert into user_or_agent_messages(tenant_id,session_id,id,sender_id,source,mode,request_key,body,fingerprint)
    values($1,$2,gen_random_uuid(),$3,'user','steer','user','hi',repeat('a',64)) returning accepted_at::text as at`,
      [tenant, ids[0], identity.ownerUserId],
    )
  ).rows[0].at;
  await c.query(
    `insert into user_or_agent_messages(tenant_id,session_id,id,sender_id,source,mode,request_key,body,fingerprint)
    select $1,u,gen_random_uuid(),$3,'agent','follow_up','agent','later',repeat('b',64) from unnest($2::uuid[]) u`,
    [tenant, ids, ids[1]],
  );
  await c.query(
    "update public.sessions set last_active_at=clock_timestamp()+interval '1 hour' where id=any($1::uuid[])",
    [ids],
  );
  await c.query(
    "update public.supervisor_connections set expires_at=clock_timestamp()+interval '2 minutes' where worker_id=$1 and state='active'",
    [owner],
  );
  assert.notEqual(await migrate("undrained-v54"), "0");
  assert.equal((await c.query("select version from installation")).rows[0].version, 54);
  await c.query(
    "update public.supervisor_connections set state='expired',close_reason='heartbeat_timeout',closed_at=clock_timestamp() where worker_id=$1 and state='active'",
    [owner],
  );
  assert.equal(await migrate("drained-v54"), "0");
  assert.equal(
    (await c.query("select last_active_at::text as at from public.sessions where id=$1", [ids[0]]))
      .rows[0].at,
    retained,
  );
  assert(
    (
      await c.query(
        "select last_active_at=created_at as initial from public.sessions where id=$1",
        [ids[1]],
      )
    ).rows[0].initial,
  );
}

export async function checkSidebarActivity({
  api,
  pool,
  session,
  identity,
  project,
  claimedInput,
  startWorker,
  fake,
  until,
}) {
  const tenant = identity.tenantId;
  const other = (
    await api.createSession(
      project.projectId,
      project.workspaceId,
      "Other sidebar Session",
      "elastic",
    )
  ).sessionId;
  const at = async (id) =>
    (
      await pool.query(
        "select last_active_at::text as at from public.sessions where tenant_id=$1 and id=$2",
        [tenant, id],
      )
    ).rows[0].at;
  const order = async () =>
    (await api.listConversations()).conversations
      .map((s) => s.sessionId)
      .filter((id) => [session, other].includes(id));
  const placedAt = async (id) =>
    (
      await pool.query(
        "select accepted_at::text as at from pma_segments.user_or_agent_messages where id=$1",
        [id],
      )
    ).rows[0].at;
  assert.deepEqual(await order(), [other, session]);
  const key = randomUUID(),
    prompt = fake.prompt("sidebar_first");
  const first = await api.acceptTurn(session, prompt, key);
  assert.equal(await at(session), await placedAt(first.inputId));
  assert.deepEqual(await order(), [session, other]);
  await api.acceptTurn(other, fake.prompt("sidebar_other"), randomUUID());
  const initial = await at(session);
  assert.deepEqual(await order(), [other, session]);
  const copies = await Promise.all([
    api.acceptTurn(session, prompt, key),
    api.acceptTurn(session, prompt, key),
  ]);
  assert(copies.every((r) => r.replayed && r.inputId === first.inputId));
  await assert.rejects(api.acceptTurn(session, "changed", key), (e) => e.status === 409);
  await assert.rejects(api.acceptTurn(session, "busy", randomUUID()), (e) => e.status === 409);
  assert.equal(await at(session), initial);
  assert.deepEqual(await order(), [other, session]);

  const queueDb = createDatabase({ connectionString: paths(pool.options.connectionString).write }),
    mail = new SegmentInputs(queueDb);
  try {
    const schedule = randomUUID();
    for (const [source, sender] of [
      ["agent", other],
      ["schedule", schedule],
    ]) {
      await mail.admit({
        tenant,
        session,
        id: randomUUID(),
        source,
        sender,
        mode: "follow_up",
        text: fake.prompt("background_" + source),
        ...(source === "schedule"
          ? {
              scheduledOrigin: {
                kind: "schedule",
                scheduleId: schedule,
                revision: "1",
                name: "Alarm",
                scheduledAt: new Date().toISOString(),
                timezone: "UTC",
              },
            }
          : {}),
      });
    }
    assert.equal(await at(session), initial);
    await assert.rejects(
      queueDb.transaction().execute(async (tx) => {
        await mail.admitIn(tx, {
          tenant,
          session,
          id: randomUUID(),
          source: "user",
          sender: identity.ownerUserId,
          mode: "steer",
          text: "rolled back",
        });
        throw Error("rollback activity");
      }),
      /rollback activity/,
    );
    assert.deepEqual(await order(), [other, session]);
    assert.equal(await at(session), initial);
  } finally {
    await queueDb.destroy();
  }

  for (const [mode, uploads] of [
    ["steer", undefined],
    ["follow_up", [(await readyTextUpload(pool, tenant, session)).upload]],
  ]) {
    // A competing prune holds the public header. Neither plain nor attachment admission may hold the logical row yet.
    const lock = await pool.connect();
    let send;
    try {
      await lock.query("begin");
      const pid = (await lock.query("select pg_backend_pid() as pid")).rows[0].pid;
      await lock.query("select from public.sessions where id=$1 for no key update", [session]);
      send = api.acceptTurn(
        session,
        fake.prompt("sidebar_" + mode),
        randomUUID(),
        undefined,
        uploads,
        mode,
      );
      send.catch(() => {});
      await Promise.race([
        send.then(() => {
          throw Error(mode + " admitted without the product lock");
        }),
        until(
          mode + " waiting on the product header",
          async () =>
            (
              await pool.query(
                "select from pg_stat_activity where datname=current_database() and $1=any(pg_blocking_pids(pid))",
                [pid],
              )
            ).rowCount,
          10000,
        ),
      ]);
      await lock.query("select from pma_segments.sessions where id=$1 for no key update nowait", [
        session,
      ]);
    } finally {
      await lock.query("rollback");
      lock.release();
    }
    const receipt = await send;
    assert.equal(receipt.delivery, mode);
    assert.equal(await at(session), await placedAt(receipt.inputId));
  }
  assert.deepEqual(await order(), [session, other]);

  await startWorker(0);
  const history = (
    await api.createSession(project.projectId, project.workspaceId, "Prune activity", "elastic")
  ).sessionId;
  let anchor;
  for (const label of ["kept", "trimmed"]) {
    const receipt = await claimedInput(history, fake.prompt(label), randomUUID());
    const accepted = await placedAt(receipt.inputId);
    await until(
      "Turn completed",
      async () =>
        (
          await pool.query(
            "select from pma_segments.turns where id=$1 and state='completed' and output_sealed_at is not null",
            [receipt.turnId],
          )
        ).rowCount,
    );
    assert.equal(await at(history), accepted);
    if (!anchor)
      anchor = (await api.getConversation(history)).turns
        .flatMap((t) => t.transcript?.items ?? [])
        .find((i) => i.kind === "text" && i.historyCursor).historyCursor;
  }
  const before = await at(history);
  await api.pruneAtPosition(history, anchor, randomUUID());
  assert.equal(await at(history), before);
  await api.compactConversation(history, "", randomUUID());
  assert.equal(await at(history), before);
  console.log(
    "Sidebar activity verified for user input, steer, follow-up, duplicate, conflict, rollback, background mail, seal, prune and manual compaction.",
  );
}
