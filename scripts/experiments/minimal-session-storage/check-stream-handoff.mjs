import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";

// Observe the same stream clients use, and kill the actual Worker after the
// first partials, before the corresponding canonical Entry reaches PG.
export async function checkStreamHandoff({
  api,
  pool,
  session,
  fake,
  until,
  startWorker,
  kill,
  prune,
  stopAfterLoss,
  holdControl,
  stopDuringStream = false,
  forkAtStop = false,
  observedRequests,
}) {
  assert(!holdControl || stopAfterLoss);
  const first = await startWorker(0);
  if (prune) {
    let anchor;
    for (const text of ["keep", "prune"]) {
      const accepted = await api.acceptTurn(session, fake.prompt(text), "turn:" + randomUUID());
      const message = await until(
        "completed history to prune",
        async () =>
          (
            await pool.query(
              `select t.id,m.entry_id from pma_segments.turns t join pma_segments.messages m on m.flow_id=t.flow_id
           where exists(select from pma_segments.user_or_agent_messages opener where opener.turn_id=t.id and opener.starts_turn and opener.id=$1) and t.flow_id=(select flow_id from pma_segments.sessions where id=$2) and t.state='completed' and m.role='assistant' order by m.commit_seq desc limit 1`,
              [accepted.inputId, session],
            )
          ).rows[0],
        30000,
      );
      if (!anchor) {
        const details = await api.getConversation(session);
        anchor = details.turns
          .at(-1)
          .transcript.items.findLast((i) => i.kind === "text").historyCursor;
      }
    }
    await api.pruneAtPosition(session, anchor, "prune:" + randomUUID());
  }
  const abort = new AbortController();
  let connected = false;
  const positions = new Set();
  let visible = "";
  let lastTextPosition;
  let turn;
  let terminal;
  const connection = api.streamSession({
    sessionId: session,
    signal: abort.signal,
    onStatus() {},
    onSnapshot: () => {
      connected = true;
    },
    onOutput(event, position) {
      if (event.type === "assistant.text.delta") {
        lastTextPosition = position;

        positions.add(event.seq);
        visible = event.payload.replace ? event.payload.text : visible + event.payload.text;
      }
      if (event.type === "turn.completed" || event.type === "turn.cancelled") terminal = event;
    },
  });
  try {
    await until("subscribed before the Turn", () => connected, 15000);
    const initial = await api.acceptTurn(
      session,
      fake.prompt("handoff_text", {
        outputBytes: 640,
        chunkBytes: 16,
        chunkMs: 220,
      }),
      "turn:" + randomUUID(),
    );
    turn = initial.turnId;
    await until(
      "original Worker emitted multiple visible partials",
      () => positions.size >= 2 && (!stopAfterLoss || visible.includes("PMA_DONE handoff_text")),
      30000,
    );
    const visibleBytes = Buffer.byteLength(visible);
    if (stopDuringStream) {
      const { pgPosition, clicked } = await until(
        "live source is ahead of retained messages",
        async () => {
          const status = await api.getSessionWorkStatus(session);
          const clicked = lastTextPosition;
          return (
            status.phase === "running" &&
            clicked?.historyFlow === status.historyFlow &&
            BigInt(clicked.offset) > BigInt(status.position) && {
              pgPosition: status.position,
              clicked,
            }
          );
        },
        10000,
      );
      const ack = await api.stopSession(session, clicked);
      assert(!("turnId" in ack));
      await until("live Stop observation", () => terminal?.type === "turn.cancelled", 15000);
      const view = await api.getConversation(session);
      assert(
        view.turns
          .flatMap((t) => t.transcript?.items ?? [])
          .some((item) => item.kind === "text" && item.interrupted),
      );
      console.log(
        JSON.stringify({
          event: "session.stop.live_position",
          pgPosition,
          clickedOffset: clicked.offset,
          visibleBytes,
        }),
      );
      return;
    }

    const controlLock = holdControl ? await pool.connect() : undefined;
    try {
      if (controlLock) {
        await controlLock.query("begin");
        await controlLock.query(
          "lock table pma_segments.session_observer_partitions in exclusive mode",
        );
      }
      await kill(first);
      if (controlLock)
        await until(
          "fault seal visible before user Stop",
          async () =>
            (
              await pool.query(
                `select from pma_segments.messages b
        join public.session_leases l on l.tenant_id=b.tenant_id and l.pi_session_id=b.content::jsonb->>'sessionId' and l.fencing_token=b.source_generation where b.flow_id=(select flow_id from pma_segments.turns where id=$1) and b.content::jsonb->>'outcome'='worker_lost' and l.released_at is null`,
                [turn],
              )
            ).rowCount,
        );
      if (stopAfterLoss) {
        assert(lastTextPosition, "live fragment must carry its own source position");
        const receipt = await api.stopSession(session, lastTextPosition);
        if (controlLock)
          await until(
            "work Stop persisted behind the fault while the observer is blocked",
            async () => {
              const {
                rows: [r],
              } = await pool.query(
                `select t.state,s.agent_mail_paused from pma_segments.turns t
            join pma_segments.sessions s on s.tenant_id=t.tenant_id and s.flow_id=t.flow_id
            join pma_segments.messages b on b.flow_id=t.flow_id and b.tenant_id=t.tenant_id and b.role='pma.late-seal'
              and b.content::jsonb->>'sealId'=$2 and b.content::jsonb->>'outcome'='cancelled' where t.id=$1`,
                [turn, receipt.controlRequestId],
              );
              if (!r) return false;
              assert.equal(r.state, "running");
              assert.equal(r.agent_mail_paused, false);
              return true;
            },
          );
      }
    } finally {
      if (controlLock) {
        try {
          await controlLock.query("rollback");
        } finally {
          controlLock.release();
        }
      }
    }
    const seal = await until(
      "old writer sealed",
      async () =>
        (
          await pool.query(
            `select m.content::jsonb as seal
       from pma_segments.turns t join pma_segments.messages m on m.flow_id=t.flow_id and m.role='pma.writer-seal'
       join public.session_leases l on l.tenant_id=m.tenant_id and l.pi_session_id=m.content::jsonb->>'sessionId' and l.fencing_token=m.source_generation and l.writer_seal_offset=m.source_offset
       where t.id=$1 and l.released_at is not null`,
            [turn],
          )
        ).rows[0],
      60000,
    );
    assert(
      stopAfterLoss
        ? ["cancelled", "worker_lost"].includes(seal.seal.outcome)
        : seal.seal.outcome === "worker_lost",
    );
    if (holdControl) assert.equal(seal.seal.outcome, "worker_lost");
    assert.equal(seal.seal.sessionId, session);
    assert(Number.isSafeInteger(seal.seal.fencingToken) && seal.seal.fencingToken > 0);
    const published = Math.max(...positions);
    const refresher = await api.getConversation(session);
    const displayed =
      refresher.turns.flatMap((t) => t.transcript?.items ?? []).filter((i) => i.kind === "text") ??
      [];
    assert.equal(
      displayed.filter((i) => i.text.startsWith(visible)).length,
      1,
      "Reload before takeover lost or duplicated frozen text",
    );
    let beforeTakeover;
    if (stopAfterLoss) {
      const {
        rows: [r],
      } = await pool.query(
        `select
        exists(select from pma_segments.messages m where m.flow_id=t.flow_id and m.entry_id is not null and m.content like '%PMA_DONE handoff_text%') as stable,
        (select count(*)::int from pma_segments.messages frozen join pma_segments.messages seal
        on seal.flow_id=frozen.flow_id and seal.role='pma.writer-seal' and seal.source_offset=frozen.source_offset
        where frozen.flow_id=t.flow_id and frozen.role='pma.interrupted-text' and frozen.content::jsonb#>>'{blocks,0,text}' like '%PMA_DONE handoff_text%') as interrupted
        from pma_segments.turns t where t.id=$1`,
        [turn],
      );
      beforeTakeover = r;
      assert.equal(r.interrupted, 1);
    }
    if (!stopAfterLoss) await startWorker(1);
    await until(
      "ordered terminal reached the viewing tab",
      () => terminal?.openingInputId === initial.inputId,
      45000,
    );
    assert(terminal.seq > published);
    if (stopAfterLoss) {
      assert.equal(terminal.type, "turn.cancelled");
      const {
        rows: [saved],
      } = await pool.query(
        `select count(*)::int as native from pma_segments.messages
        where flow_id=(select flow_id from pma_segments.turns where id=$1) and entry_id is not null and content like '%PMA_DONE handoff_text%'`,
        [turn],
      );
      const afterStop = await api.getConversation(session);
      const shown = afterStop.turns
        .flatMap((t) => t.transcript?.items ?? [])
        .filter((i) => i.kind === "text" && i.text.startsWith(visible));
      assert.equal(
        shown?.length,
        1,
        "The restored native answer and the frozen draft appeared twice",
      );
      let continuation = session;
      if (forkAtStop) {
        const untilSettled = () =>
          pool.query(
            "select from pma_segments.turns where id=$1 and state='cancelled' and output_sealed_at is not null",
            [turn],
          );
        await until("Stop settled for manual Fork", async () => (await untilSettled()).rowCount);
        const selected = shown[0].historyCursor;
        const tree = await api.getConversationTree(session, "focus");
        const marker = tree.branches[0].entries[0].position;
        assert((await api.getConversation(session, { at: marker })).turns.length);
        const key = "fork:" + randomUUID();
        const { decodeFlowPosition, interruptedHistorySlot } =
          await import("@pi-cloud/runtime-core/flow-history-position");
        assert.equal(decodeFlowPosition(selected, session).slot, interruptedHistorySlot);
        const fork = await api.forkAtPosition(session, selected, "Interrupted answer", key);
        continuation = fork.session.sessionId;
        assert.equal(
          (await api.forkAtPosition(session, selected, "Interrupted answer", key)).session
            .sessionId,
          continuation,
        );
        await assert.rejects(() => api.getConversation(continuation, { at: selected }));
        const inherited = await api.getConversation(continuation);
        assert.equal(
          inherited.turns
            .flatMap((g) => g.transcript.items)
            .filter((i) => i.kind === "text" && i.text.startsWith(visible)).length,
          1,
        );
        await api.deleteConversation(session);
        const {
          rows: [owner],
        } = await pool.query("select tenant_id from pma_segments.sessions where id=$1", [
          continuation,
        ]);
        await pool.query("update pma_segments.fork_gc set not_before=now() where tenant_id=$1", [
          owner.tenant_id,
        ]);
        while (
          (await pool.query("select pma_segments.collect_flow_batch($1) more", [owner.tenant_id]))
            .rows[0].more
        ) {}
        const retained = await api.getConversation(continuation);
        assert.equal(
          retained.turns
            .flatMap((g) => g.transcript.items)
            .filter((i) => i.kind === "text" && i.text.startsWith(visible)).length,
          1,
        );
        console.log(
          JSON.stringify({
            event: "session.position.fork",
            sourceDeleted: true,
            afterGc: true,
            replayed: true,
          }),
        );
      }
      const leases = await pool.query(
        "select from public.session_leases where tenant_id=(select tenant_id from pma_segments.sessions where id=$1) and pi_session_id=$2",
        [continuation, session],
      );
      if (!forkAtStop) assert.equal(leases.rowCount, 1, "Stop after loss restarted a Worker");
      await startWorker(1);
      const before = observedRequests.length;
      // The browser posts its chosen delivery mode even if the projected
      // cancellation is visible before the synchronous control sweep finishes.
      await api.acceptTurn(
        continuation,
        fake.prompt("after_interruption"),
        "turn:" + randomUUID(),
        undefined,
        undefined,
        "follow_up",
      );
      await until(
        "actual next model request after Stop",
        () => observedRequests.length > before,
        45000,
      );
      const next = observedRequests.at(-1);
      assert.equal(next.incremental, false);
      if (forkAtStop) assert.equal(next.interruptedCopies, 1);
      assert.equal(
        next.sawInterrupted,
        true,
        "The next model request lost the text seen before Stop",
      );
      console.log(
        JSON.stringify({
          event: "session.stop.during_handoff",
          visibleBytes,
          ...(holdControl ? { stopBeforeControl: true } : {}),
          beforeTakeover,
          entriesWithPartial: saved.native,
          nextModelSawPartial: next.sawInterrupted,
        }),
      );
      return;
    }
    const {
      rows: [result],
    } = await pool.query(
      `select t.state, (select count(distinct worker_id)::int from public.session_leases l
        where l.pi_session_id=$2 and l.writer_seal_offset is not null) as owners,
        (select count(*)::int from pma_segments.messages where flow_id=t.flow_id and role='assistant'
          and content::jsonb#>>'{model,0,stopReason}'='stop') as answers
        ,(select array_agg(m.content::jsonb->>'outcome' order by m.source_offset) from pma_segments.messages m
           where m.flow_id=t.flow_id and m.role='pma.writer-seal') as seals
        from pma_segments.turns t where t.id=$1`,
      [turn, session],
    );
    assert.deepEqual(result, {
      state: "completed",
      owners: 2,
      answers: 1,
      seals: ["worker_lost", "completed"],
    });
    console.log(
      JSON.stringify({
        event: "session.stream.handoff",
        before: published,
        terminal: terminal.seq,
        ...result,
      }),
    );
  } finally {
    abort.abort();
    await connection;
  }
}

export async function checkStreamReplay({
  api,
  pool,
  session,
  project,
  partitions,
  partitionFor,
  fake,
  until,
  startWorker,
  pause,
  resume,
  restartProjector,
}) {
  const partition = partitionFor(session, partitions);
  let neighbor;
  for (let i = 0; i < 64; i++) {
    const other = await api.createSession(
      project.projectId,
      project.workspaceId,
      "Interleaved stream",
      "elastic",
    );
    if (partitionFor(other.sessionId, partitions) === partition) {
      neighbor = other.sessionId;
      break;
    }
  }
  assert(neighbor);
  const worker = await startWorker(0);
  const abort = new AbortController();
  let connected = false,
    prefix = "",
    completed = false,
    turnId,
    openingId;
  const currentText = (s) =>
    (s?.conversation.turns.find((t) => t.openingInputId === openingId)?.transcript?.items ?? [])
      .filter((i) => i.kind === "text")
      .map((i) => i.text)
      .join("");
  const connection = api.streamSession({
    sessionId: session,
    signal: abort.signal,
    onStatus() {},
    onSnapshot(s) {
      connected = true;
      if (turnId) prefix = currentText(s);
    },
    onOutput(e) {
      if (e.type === "assistant.text.delta")
        prefix = e.payload.replace ? e.payload.text : prefix + e.payload.text;
      if (e.type === "turn.completed") completed = true;
    },
  });
  let paused = false;
  try {
    await until("display subscribed", () => connected, 15000);
    const slow = await api.acceptTurn(
      session,
      fake.prompt("replay_prefix", { outputBytes: 2048, chunkBytes: 16, chunkMs: 180 }),
      "turn:" + randomUUID(),
    );
    openingId = slow.inputId;
    await until("first text", () => prefix.length >= 48, 20000);
    const before = prefix;
    turnId = (
      await pool.query(
        "select turn_id from pma_segments.user_or_agent_messages where session_id=$1 and id=$2",
        [session, slow.inputId],
      )
    ).rows[0].turn_id;
    const other = await api.acceptTurn(
      neighbor,
      fake.prompt("advance_partition"),
      "turn:" + randomUUID(),
    );
    await until(
      "neighbor advanced the shared PG cursor",
      async () =>
        (
          await pool.query(
            "select from pma_segments.turns t where exists(select from pma_segments.user_or_agent_messages opener where opener.turn_id=t.id and opener.starts_turn and opener.id=$1) and flow_id=$2 and state='completed' and output_seal_offset is not null",
            [other.inputId, neighbor],
          )
        ).rowCount,
      15000,
    );
    pause(worker);
    paused = true;
    assert.equal(
      (
        await pool.query(
          "select from pma_segments.messages m join pma_segments.turns t on t.flow_id=m.flow_id and t.tenant_id=m.tenant_id where t.id=$1 and m.role='assistant' ",
          [turnId],
        )
      ).rowCount,
      0,
    );
    await restartProjector(partition);
    // The already-open viewer may resume directly at its cursor. A newly
    // opened tab has no cursor and must get a complete snapshot without M2.
    const fresh = new AbortController();
    let snapshot;
    const freshStream = api.streamSession({
      sessionId: session,
      signal: fresh.signal,
      onStatus() {},
      onEvent() {},
      onSnapshot(s) {
        snapshot = s;
      },
    });
    let text;
    try {
      text = await until(
        "fresh SSE snapshot contains the original uncommitted text",
        () => {
          const value = currentText(snapshot);
          return value.startsWith(before) && value;
        },
        15000,
      );
    } finally {
      fresh.abort();
      await freshStream;
    }
    resume(worker);
    paused = false;
    await until("stream completed on the original writer", () => completed, 50000);
    console.log(
      JSON.stringify({
        event: "session.stream.replay",
        partition,
        observedBytes: Buffer.byteLength(before),
        recoveredBytes: Buffer.byteLength(text),
      }),
    );
  } finally {
    if (paused) resume(worker);
    abort.abort();
    await connection;
  }
}
