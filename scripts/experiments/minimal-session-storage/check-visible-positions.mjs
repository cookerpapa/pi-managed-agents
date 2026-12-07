import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";

export async function checkVisiblePositions({
  api,
  project,
  pool,
  identity,
  session,
  startWorker,
  killWorker,
  claimedInput,
  fake,
  until,
  browser,
  brokers,
  topic,
  admin,
  restartCollector,
  restartProjector,
  partitions,
  unified = false,
}) {
  const originalWorker = await startWorker(0);
  const holdObservation = async (lock, part) => {
    const held = await lock.query(
      unified
        ? `select p.term from pma_segments.session_observer_partitions p join pma_segments.installation i
          on p.source_id=i.observer_cutover->>'sourceId' where i.topic=$1 and p.partition=$2 for update of p`
        : "select through_offset from pma_segments.control_seal_positions where topic=$1 and partition=$2 for update",
      [topic, part],
    );
    assert.equal(held.rowCount, 1);
  };
  const send = async (id, label) => {
    const accepted = await claimedInput(id, fake.prompt(label), randomUUID());
    await until(
      "Turn settled for " + label,
      async () =>
        (
          await pool.query(
            "select from pma_segments.turns where id=$1 and state='completed' and output_sealed_at is not null",
            [accepted.turnId],
          )
        ).rowCount,
    );
    return accepted;
  };
  assert.deepEqual((await api.getConversation(session)).turns, []);
  const first = await send(session, "position_one");
  const second = await send(session, "position_two");
  const view = await api.getConversation(session);
  const text = (page, label) =>
    page.turns
      .flatMap((t) => t.transcript?.items ?? [])
      .find((i) => i.kind === "text" && i.text.includes("PMA_DONE " + label));
  const a = text(view, "position_one").historyCursor,
    b = text(view, "position_two").historyCursor;
  const nav = await api.getConversationTree(session, "focus", { aroundPosition: b });
  const mark = nav.branches[0].entries.find((e) => e.text.includes("position_two"));
  assert(mark.position);
  const jump = await api.getConversation(session, { at: mark.position });
  assert(jump.turns.some((t) => t.prompt.includes("position_two")));
  assert(!text(jump, "position_two"));
  assert(text(await api.getConversation(session, { after: mark.position }), "position_two"));
  if (browser) await browser(session);
  const peer = (await api.forkAtPosition(session, b, "Peer", randomUUID())).session.sessionId;
  await assert.rejects(() => api.getConversation(peer, { at: a }));
  const before = await api.getConversation(peer);
  assert(text(before, "position_two"));
  assert(!Object.hasOwn(before.session, "forkSource"));
  const copiedA = text(before, "position_one").historyCursor;
  // No peer can retain the last writer or its seal after this cut.
  await send(session, "unshared_tail");
  const key = randomUUID();
  const {
    rows: [last],
  } = await pool.query(
    "select source_partition,source_offset,content::jsonb as seal from pma_segments.messages where tenant_id=$1 and flow_id=$2 and sealed_writer_id is not null order by source_offset desc limit 1",
    [identity.tenantId, session],
  );
  const part = last.source_partition;
  const lock = await pool.connect();
  let command, concurrentRetry;
  let answered = false;
  let marker;
  try {
    await lock.query("begin");
    await holdObservation(lock, part);
    command = api.pruneAtPosition(session, a, key).finally(() => {
      answered = true;
    });
    command.catch(() => {});
    marker = await until(
      "prune in Kafka and projected with observer paused",
      async () =>
        (
          await pool.query(
            `select m.source_offset,m.flow_id as fact_flow,m.content::jsonb as fact,s.flow_id,r.operation_id,r.generation from pma_segments.history_prune_requests r
       join pma_segments.sessions s on s.tenant_id=r.tenant_id and s.id=r.session_id
       join pma_segments.messages m on m.tenant_id=r.tenant_id and m.role='pma.history-prune' and m.content::jsonb->>'operationId'=r.operation_id::text
       where r.request_key=$1 and r.published_at is not null`,
            [key],
          )
        ).rows[0],
      9000,
    );
    concurrentRetry = api.pruneAtPosition(session, a, key);
    concurrentRetry.catch(() => {});
    assert.equal(marker.flow_id, session);
    assert.equal(marker.fact_flow, marker.fact.newFlow);
    assert.equal(marker.fact.oldFlow, session);
    assert.equal(marker.fact.keepThrough, a);
    const inputKey = randomUUID();
    await assert.rejects(
      api.acceptTurn(session, "during prune", inputKey),
      (e) => e.status === 409,
    );
    assert.equal(
      (
        await pool.query(
          "select from pma_segments.user_or_agent_messages where tenant_id=$1 and request_key=$2",
          [identity.tenantId, inputKey],
        )
      ).rowCount,
      0,
    );
    assert.equal(answered, false);
    assert.equal(Number(marker.generation), last.seal.fencingToken + 1);
    assert(text(await api.getConversation(session), "position_two"));
  } finally {
    await lock.query("rollback");
    lock.release();
  }
  assert.equal((await command).replayed, false);
  assert.equal((await concurrentRetry).replayed, true);
  assert.equal((await api.pruneAtPosition(session, a, key)).replayed, true);
  await assert.rejects(() => api.getConversation(session, { at: b }));
  await assert.rejects(() => api.forkAtPosition(session, b, undefined, randomUUID()));
  assert(!text(await api.getConversation(session), "position_two"));
  const { readRetained } = await import("./check-derived-projection-position.mjs");
  const { decodeWorkspaceFact } = await import("./workspace-operations.mjs");
  const { KafkaWorkerProducer } = await import("@pi-cloud/event-log");
  const history = await readRetained(brokers, topic, part, 0, Number(marker.source_offset) + 1);
  const latest = decodeWorkspaceFact(history.at(-1).value).fact;
  assert.equal(latest.kind, "history_prune");
  assert.equal(latest.factId, marker.operation_id);
  const stale = history.findLast((row) => {
    const f = decodeWorkspaceFact(row.value).fact;
    return f.kind === "durable_commit" && f.scope.sessionId === session;
  });
  assert(stale);
  const producer = new KafkaWorkerProducer({
    topic,
    independentSessionLog: true,
    brokers,
    clientId: "test-prune-replay",
  });
  try {
    await producer.start();
    for (const row of [history.at(-1), stale]) {
      const f = decodeWorkspaceFact(row.value).fact;
      await producer.append(part, {
        sessionId: session,
        factId: f.factId,
        value: row.value.toString(),
      });
    }
  } finally {
    await producer.close();
  }
  // Seven days alone cannot retire the old Flow. Advance the real broker floor on this isolated topic.
  await pool.query("update pma_segments.fork_gc set not_before=now() where tenant_id=$1", [
    identity.tenantId,
  ]);
  await restartCollector();
  const queued = async () =>
    (
      await pool.query("select from pma_segments.fork_gc where tenant_id=$1 and flow_id=$2", [
        identity.tenantId,
        session,
      ])
    ).rowCount;
  assert.equal(await queued(), 1);
  const moveFloor = async (offset) => {
    await admin.deleteTopicRecords({
      topic,
      partitions: [{ partition: part, offset: String(offset) }],
    });
    await until(
      "broker floor exposed",
      async () =>
        BigInt((await admin.fetchTopicOffsets(topic)).find((b) => b.partition === part).low) >=
        BigInt(offset),
    );
    await restartCollector();
  };
  await moveFloor(marker.source_offset);
  assert.equal(await queued(), 1);
  await moveFloor(BigInt(marker.source_offset) + 1n);
  await until("prune GC past actual broker floor", async () => !(await queued()));
  const oldWriter = decodeWorkspaceFact(stale.value).fact.scope;
  const oldEvidence = await pool.query(
    `select from pma_segments.messages where tenant_id=$1 and
    (sealed_writer_id=$2 or source_writer_id=$2)`,
    [identity.tenantId, oldWriter.writerId],
  );
  assert.equal(oldEvidence.rowCount, 0, "Old writer should be physically collected");
  assert.equal(
    (
      await pool.query(
        "select from pma_segments.messages where tenant_id=$1 and flow_id=$2 and role='pma.history-prune' and content::jsonb->>'operationId'=$3",
        [identity.tenantId, marker.fact.newFlow, marker.operation_id],
      )
    ).rowCount,
    1,
  );
  assert.equal(
    (
      await pool.query(
        "select from pma_segments.messages where tenant_id=$1 and flow_id=$2 and role<>'pma.history-prune'",
        [identity.tenantId, marker.fact.newFlow],
      )
    ).rowCount,
    0,
  );
  await restartProjector();
  // A late writer can also publish a genuinely new operation after GC.
  // A cold Projector must reject it before acquiring a dispatch permit.
  const { nativeBashTrace, nativeBashFact } = await import("./native-bash-trace.mjs");
  const { encodeWorkspaceFact } = await import("./workspace-operations.mjs");
  const { SessionHistoryProjector } = await import("./independent-session-runtime.mjs");
  const { paths, openStore } = await import("../../serving/independent-session/config.mjs");
  const frames = await nativeBashTrace(oldWriter, undefined, { requestId: randomUUID() });
  const operation = randomUUID();
  const intent = frames
    .map((frame) =>
      nativeBashFact(
        oldWriter,
        frame,
        [],
        operation,
        "pi-cloud.tool-replies.v4." + oldWriter.writerId,
      ),
    )
    .find((f) => f.workspaceOperations.length);
  assert(intent);
  const wire = encodeWorkspaceFact(intent);
  const fact = decodeWorkspaceFact(Buffer.from(wire)).fact;
  const high = (await admin.fetchTopicOffsets(topic)).find((b) => b.partition === part).high;
  const cold = new SessionHistoryProjector({
    topic,
    partitions,
    pool: await openStore(
      { write: paths(pool.options.connectionString).write, topic, partitions },
      { historyProjection: true },
    ),
  });
  try {
    assert.equal(
      await cold.consume(
        { topic, partition: part, offset: BigInt(high), fact },
        () => true,
        () => assert.fail("Old writer obtained dispatch permission"),
      ),
      false,
    );
  } finally {
    await cold.store.db.destroy();
  }
  const lateProducer = new KafkaWorkerProducer({
    topic,
    independentSessionLog: true,
    brokers,
    clientId: "test-prune-cold-generation",
  });
  try {
    await lateProducer.start();
    await lateProducer.append(part, { sessionId: session, factId: fact.factId, value: wire });
    const old = decodeWorkspaceFact(stale.value).fact;
    await lateProducer.append(part, {
      sessionId: session,
      factId: old.factId,
      value: stale.value.toString(),
    });
  } finally {
    await lateProducer.close();
  }
  const next = await send(session, "after_prune");
  const {
    rows: [ids],
  } = await pool.query(
    `select s.id,s.flow_id,m.session_id as recipient,t.flow_id as written
    from pma_segments.sessions s join pma_segments.user_or_agent_messages m on m.tenant_id=s.tenant_id and m.session_id=s.id
    join pma_segments.turns t on t.tenant_id=s.tenant_id and t.id=m.turn_id where s.id=$1 and m.id=$2`,
    [session, next.inputId],
  );
  assert.equal(ids.recipient, session);
  assert.equal(ids.written, ids.flow_id);
  assert.notEqual(ids.written, session);
  assert.equal(ids.written, marker.fact.newFlow);
  assert.equal(
    (
      await pool.query(
        "select from pma_segments.messages where tenant_id=$1 and flow_id=$2 and source_generation<=$3",
        [identity.tenantId, ids.written, marker.generation],
      )
    ).rowCount,
    0,
  );
  const empty = (await api.forkAtPosition(peer, copiedA, "Fresh fork", randomUUID())).session
    .sessionId;
  const forkToken = text(await api.getConversation(empty), "position_one").historyCursor;
  const peerKey = randomUUID();
  const { decodeFlowPosition } = await import("@pi-cloud/runtime-core/flow-history-position");
  const { createHash } = await import("node:crypto");
  const digest = createHash("sha256")
    .update(JSON.stringify({ position: forkToken }))
    .digest("hex");
  // Simulate the API disappearing immediately after durable intake, before its Kafka send.
  await pool.query("select * from pma_segments.reserve_history_prune($1,$2,$3,$4,$5,$6::jsonb)", [
    identity.tenantId,
    empty,
    peerKey,
    digest,
    forkToken,
    JSON.stringify(decodeFlowPosition(forkToken, empty)),
  ]);
  await until(
    "control republishes reserved prune after API loss",
    async () =>
      (
        await pool.query(
          "select from public.conversation_prune_operations where session_id=$1 and idempotency_key=$2",
          [empty, peerKey],
        )
      ).rowCount,
  );
  assert((await api.pruneAtPosition(empty, forkToken, peerKey)).replayed);
  const {
    rows: [emptyFork],
  } = await pool.query(
    `select pma_segments.flow_prune_floor(s.tenant_id,s.id,s.flow_id) as closed_epoch,(select count(*) from pma_segments.turns t where t.tenant_id=s.tenant_id and t.flow_id=s.flow_id) as turns
    from pma_segments.sessions s where s.tenant_id=$1 and s.id=$2`,
    [identity.tenantId, empty],
  );
  assert.equal(Number(emptyFork.closed_epoch), 1);
  assert.equal(Number(emptyFork.turns), 0);
  const { checkPreparedPruneFamily } = await import("./check-prepared-prune-family.mjs");
  const familyAnchor = text(await api.getConversation(empty), "position_one").historyCursor;
  await checkPreparedPruneFamily({
    handoff: killWorker
      ? { stop: () => killWorker(originalWorker), start: () => startWorker(1) }
      : undefined,
    api,
    pool,
    identity,
    session: empty,
    anchor: familyAnchor,
    holdObservation,
    partitions,
    claimedInput,
    fake,
    until,
  });
  await api.deleteConversation(session);
  await pool.query("update pma_segments.fork_gc set not_before=now() where tenant_id=$1", [
    identity.tenantId,
  ]);
  while (
    (await pool.query("select pma_segments.collect_flow_batch($1) more", [identity.tenantId]))
      .rows[0].more
  ) {}
  assert(text(await api.getConversation(peer, { at: copiedA }), "position_one"));
  assert(text(await api.getConversation(peer), "position_two"));
  assert(!text(await api.getConversation(peer), "after_prune"));
  assert.notEqual(first.turnId, second.turnId);
  const { checkWholeSessionGc } = await import("./check-whole-session-gc.mjs");
  await checkWholeSessionGc({
    api,
    project,
    pool,
    identity,
    send,
    until,
    topic,
    partitions,
    brokers,
    admin,
    restartCollector,
  });
  console.log(
    JSON.stringify({
      event: "session.history.positions",
      navigation: true,
      pruneReplay: true,
      observerGatesVisibility: true,
      realRetentionFloor: true,
      fencedAfterColdRestart: true,
      oldToolDispatchDenied: true,
      destinationFence: true,
      wholeDeletionWithoutDestination: true,
      reservedChildAndMail: true,
      unclaimedForkMaintenance: true,
      recoveredPublication: true,
      changedWritableFlow: true,
      peerRetained: true,
    }),
  );
}
