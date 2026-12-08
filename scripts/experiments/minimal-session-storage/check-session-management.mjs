import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { createDatabase } from "@pi-cloud/database";
import { SegmentInputs } from "./segment-inputs.mjs";
export async function checkSessionManagement({
  api,
  apiUrl,
  pgUrl,
  pool,
  project,
  identity,
  outsiderToken,
  session: root,
  until,
  fake,
  startWorker,
  restartApi,
  pausePublisher,
  resumePublisher,
}) {
  const tenant = identity.tenantId;
  const dsn = new URL(pgUrl);
  dsn.searchParams.set("options", "-c search_path=pma_segments,public");
  const db = createDatabase({ connectionString: dsn.href }),
    mail = new SegmentInputs(db);
  const session = async (name) =>
    (await api.createSession(project.projectId, project.workspaceId, name, "elastic")).sessionId;
  const act = (id, action, scope = "subtree") => ({ operationId: id, action, scope });
  const state = async (s) => (await api.getSessionWorkStatus(s)).phase;
  const agent = (s, sender, body) =>
    mail.admit({
      tenant,
      session: s,
      sender,
      id: randomUUID(),
      source: "agent",
      mode: "follow_up",
      text: body,
    });
  const attach = (c, p, n) =>
    pool.query(
      "update pma_segments.sessions set parent_call_flow_id=(select flow_id from pma_segments.sessions where tenant_id=$4 and id=$1),parent_session_id=$1,family_id=$2,agent_name=$3,context_mode='fresh' where tenant_id=$4 and id=$5",
      [p, root, n, tenant, c],
    );
  const abort = new AbortController();
  let stream;
  try {
    const b = await session("B"),
      c = await session("C"),
      d = await session("D");
    await attach(b, root, "b");
    await attach(c, b, "c");
    await attach(d, b, "d");
    await startWorker(0);
    await api.acceptTurn(root, fake.prompt("fork_anchor"), randomUUID());
    await until("manual Fork anchor", async () => (await state(root)) === "closed");
    const detail = await api.getConversation(root);
    const anchor = detail.timeline.records.find((r) => r.item.kind === "text").item.historyCursor;
    const fork = (await api.forkAtPosition(root, anchor, undefined, randomUUID())).session
      .sessionId;
    assert(fork);
    const originals = await Promise.all([
      agent(c, b, fake.prompt("running_c", { firstByteMs: 45000 })),
      agent(d, b, fake.prompt("running_d", { firstByteMs: 45000 })),
    ]);
    await until(
      "two running grandchildren",
      async () => (await state(c)) === "running" && (await state(d)) === "running",
    );
    await until(
      "both initial letters adopted before Stop",
      async () =>
        (
          await pool.query(
            "select count(*)::int n from pma_segments.user_or_agent_messages where id=any($1::uuid[]) and state='placed'",
            [originals.map((m) => m.id)],
          )
        ).rows[0].n === 2,
    );
    await api.acceptTurn(
      fork,
      fake.prompt("independent_fork", { firstByteMs: 6000 }),
      randomUUID(),
    );
    await until(
      "Fork running outside management family",
      async () => (await state(fork)) === "running",
    );
    const operation = act(randomUUID(), "stop");
    const denied = await fetch(apiUrl + "/v1/sessions/" + root + "/management-actions", {
      method: "POST",
      headers: { authorization: "Bearer " + outsiderToken, "content-type": "application/json" },
      body: JSON.stringify(operation),
    });
    assert.equal(denied.status, 403);
    pausePublisher();
    try {
      const both = await Promise.all([
        api.manageSessions(root, operation),
        api.manageSessions(root, operation),
      ]);
      assert.deepEqual(both[0], both[1]);
      assert.deepEqual(both[0].targets.map((t) => t.sessionId).sort(), [c, d].sort());
      const cursor = await api.getSessionWorkStatus(c);
      const duplicate = await api.stopSession(c, {
        historyFlow: cursor.historyFlow,
        offset: cursor.position,
      });
      assert.equal(
        duplicate.controlRequestId,
        both[0].targets.find((t) => t.sessionId === c).commandId,
      );
      const published = (
        await pool.query(
          "select count(*)::int n from pma_segments.turns where id=any($1::uuid[]) and stop_request ? 'published'",
          [originals.map((m) => m.turn_id)],
        )
      ).rows[0].n;
      assert.equal(published, 1);
      await restartApi();
      const later = await session("Later");
      await attach(later, b, "later");
      assert.deepEqual(await api.manageSessions(root, operation), both[0]);
      assert.deepEqual(
        await api.manageSessions(root.toUpperCase(), {
          ...operation,
          operationId: operation.operationId.toUpperCase(),
        }),
        both[0],
      );
      await assert.rejects(api.manageSessions(b, operation), (e) => e.status === 409);
    } finally {
      resumePublisher();
    }
    await until(
      "both original targets settled after partial publication",
      async () => (await state(c)) === "closed" && (await state(d)) === "closed",
    );
    const letter = fake.prompt("observed_agent_letter");
    const sent = await agent(c, b, letter);
    assert.equal(await state(c), "closed");
    const control = await pool.connect();
    const seen = [];
    try {
      await control.query("begin");
      await control.query("lock table pma_segments.session_observer_partitions in exclusive mode");
      const resume = act(randomUUID(), "resume");
      const response = await api.manageSessions(b, resume);
      assert.deepEqual(response.targets.map((t) => t.sessionId).sort(), [c, d].sort());
      assert.equal(await state(d), "closed");
      await until(
        "formal Agent entry before adoption settlement",
        async () =>
          (
            await pool.query(
              "select from pma_segments.messages m join pma_segments.user_or_agent_messages u on u.id::text=(pma_segments.message_history_metadata(m.content)->>'inputId') and u.tenant_id=m.tenant_id where u.id=$1 and u.state='sending'",
              [sent.id],
            )
          ).rowCount,
      );
      await until(
        "later assistant and seal projected while observer is held",
        async () => (await state(c)) === "settling",
      );
      const raw = async () =>
        await (
          await fetch(apiUrl + "/v1/conversations/" + c, {
            headers: { authorization: "Bearer " + identity.credential.token },
          })
        ).json();
      const before = await raw();
      assert(!("turns" in before));
      assert(!JSON.stringify(before.timeline).includes(letter));
      assert(!JSON.stringify(await api.getInputQueue(c)).includes(letter));
      const watching = Promise.withResolvers();
      stream = api.streamSession({
        sessionId: c,
        signal: abort.signal,
        onStatus() {},
        onEvent() {},
        onObservedInput(p) {
          if (p.inputId === sent.id) seen.push(p);
        },
        onSnapshot(s) {
          watching.resolve();
          if (s.conversation.timeline.records.some((r) => r.item.inputId === sent.id))
            seen.push("snapshot");
        },
      });
      await watching.promise;
      assert.equal(seen.length, 0);
      await control.query("commit");
      await until(
        "online receipt and ordered page",
        () => seen.some((p) => p.source === "agent") && seen.includes("snapshot"),
      );
      const after = await raw(),
        rows = after.timeline.records.filter((r) => r.item.inputId === sent.id);
      assert.equal(rows.length, 1);
      assert.equal(rows[0].item.source, "agent");
      assert(rows[0].item.historyCursor);
      assert(!JSON.stringify(after.timeline).includes('"turnId"'));
      const around = await api.getConversation(c, { at: rows[0].item.historyCursor });
      assert(around.timeline.records.some((r) => r.item.inputId === sent.id));
      await until("C finished", async () => (await state(c)) === "closed");
      const saved = (await api.getConversation(c)).timeline.records.findLast(
        (r) => r.item.kind === "text",
      ).item.historyCursor;
      const kept = (await api.forkAtPosition(c, saved, undefined, randomUUID())).session.sessionId;
      await agent(c, b, fake.prompt("again", { firstByteMs: 20000 }));
      await until("C started again", async () => (await state(c)) === "running");
      await api.manageSessions(c, act(randomUUID(), "stop"));
      await until("C paused again", async () => (await state(c)) === "closed");
      assert.deepEqual(await api.manageSessions(b, resume), response);
      assert.equal(
        (await pool.query("select agent_mail_paused from pma_segments.sessions where id=$1", [c]))
          .rows[0].agent_mail_paused,
        true,
      );
      const empty = await api.manageSessions(c, act(randomUUID(), "resume", "session"));
      assert.equal(empty.targets.length, 1);
      assert.equal(
        (await pool.query("select agent_mail_paused from pma_segments.sessions where id=$1", [c]))
          .rows[0].agent_mail_paused,
        false,
      );
      assert.equal(
        (await pool.query("select family_id from pma_segments.sessions where id=$1", [fork]))
          .rows[0].family_id,
        fork,
      );
      const repause = await agent(c, b, fake.prompt("pause_for_race", { firstByteMs: 30000 }));
      await until(
        "race setup adopted",
        async () =>
          (
            await pool.query(
              "select from pma_segments.user_or_agent_messages where id=$1 and state='placed'",
              [repause.id],
            )
          ).rowCount,
      );
      await api.manageSessions(c, act(randomUUID(), "stop"));
      await until("race setup paused", async () => (await state(c)) === "closed");
      const raceId = randomUUID();
      let waking;
      await db.transaction().execute(async (tx) => {
        await mail.admitIn(tx, {
          tenant,
          session: c,
          sender: b,
          source: "agent",
          mode: "follow_up",
          id: raceId,
          text: fake.prompt("resumed_work"),
        });
        waking = api.manageSessions(c, act(randomUUID(), "resume", "session"));
        waking.catch(() => {});
        await until(
          "resume waiting for committing sender",
          async () =>
            (
              await pool.query(
                "select from pg_stat_activity where wait_event_type='Lock' and query like 'with recursive family(id,family_id)%'",
              )
            ).rowCount,
          10000,
        );
      });
      await waking;
      const adoptedOnce = async (id) =>
        (
          await pool.query(
            "select count(*)::int n from pma_segments.messages where tenant_id=$1 and (pma_segments.message_history_metadata(content)->>'inputId')=$2",
            [tenant, id],
          )
        ).rows[0].n === 1 && (await state(c)) === "closed";
      await until("committed sender before resume adopted exactly once", () => adoptedOnce(raceId));
      const lastPause = await agent(
        c,
        b,
        fake.prompt("resume_before_mail", { firstByteMs: 15000 }),
      );
      await until(
        "last pause setup",
        async () =>
          (
            await pool.query(
              "select from pma_segments.user_or_agent_messages where id=$1 and state='placed'",
              [lastPause.id],
            )
          ).rowCount,
      );
      await api.manageSessions(c, act(randomUUID(), "stop"));
      await until("last Stop settled", async () => (await state(c)) === "closed");
      // Hold the resume transaction after it acquired the Session lock. This
      // forces the opposite ordering without timing a network or model delay.
      await pool.query(`create function pma_segments.fixture_pause_resume() returns trigger language plpgsql as $$begin
       perform pg_advisory_xact_lock(47012,8);return new;end$$; create trigger fixture_pause_resume before update of agent_mail_paused on pma_segments.sessions
       for each row when(old.agent_mail_paused and not new.agent_mail_paused) execute function pma_segments.fixture_pause_resume()`);
      await control.query("select pg_advisory_lock(47012,8)");
      let delivered;
      try {
        waking = api.manageSessions(c, act(randomUUID(), "resume", "session"));
        waking.catch(() => {});
        await until(
          "resume owns Session first",
          async () =>
            (
              await pool.query(
                "select from pg_locks where locktype='advisory' and classid=47012 and objid=8 and not granted",
              )
            ).rowCount,
          10000,
        );
        delivered = agent(c, b, fake.prompt("after_explicit_resume"));
        delivered.catch(() => {});
        await until(
          "sender waiting behind resume",
          async () =>
            (
              await pool.query(
                "select from pg_stat_activity where wait_event_type='Lock' and query like 'select flow_id from sessions%for no key update%'",
              )
            ).rowCount,
          10000,
        );
      } finally {
        await control.query("select pg_advisory_unlock(47012,8)");
      }
      await waking;
      const lastMail = await delivered;
      await until("resume before sender adopted exactly once", () => adoptedOnce(lastMail.id));
      abort.abort();
      await stream;
      await api.deleteConversation(c);
      await pool.query("update pma_segments.fork_gc set not_before=now() where tenant_id=$1", [
        tenant,
      ]);
      while (
        (await pool.query("select pma_segments.collect_flow_batch($1) as more", [tenant])).rows[0]
          .more
      ) {}
      assert.equal(
        (await api.getConversation(kept)).timeline.records.filter(
          (r) => r.item.inputId === sent.id && r.item.source === "agent",
        ).length,
        1,
      );
    } finally {
      await control.query("rollback").catch(() => {});
      control.release();
    }
  } finally {
    abort.abort();
    await stream?.catch(() => {});
    await db.destroy();
  }
  console.log(
    "session_management_passed exact_subtree fork_excluded restart_retry empty_resume no_stale_resume agent_hidden_until_observed ordered_refresh",
  );
}
