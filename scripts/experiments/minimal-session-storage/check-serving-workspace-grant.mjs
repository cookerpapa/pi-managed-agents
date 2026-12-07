import { browserPosition } from "./check-stop-position.mjs";
import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { KafkaToolReplyPublisher } from "@pi-cloud/event-log";
import { kafkaProducerLane } from "@pi-cloud/runtime-core/kafka-accepted-fact";
import { SandboxControlServer } from "../../../packages/sandbox-control/src/sandbox-control-server.ts";
import { SandboxControlClient } from "../../../packages/sandbox-control/src/sandbox-control-client.ts";
import {
  ObservedSessionFacts,
  applyObservedSessionFact,
} from "../../serving/independent-session/observed-session-facts.mjs";
import { SessionObservationStore } from "../../serving/independent-session/session-observation-store.mjs";
import { SessionObserverRouting } from "../../serving/independent-session/session-observer-routing.mjs";
import { SessionObservers } from "../../serving/independent-session/session-observers.mjs";

// The private execution endpoint acknowledges the grant and deliberately holds
// physical work. The Worker, Tool host, API, Projector, database and both Kafka
// directions use the matched serving paths.
export async function heldWorkspaceExecution(
  token,
  brokers,
  { serviceToken, listWorkspaceDirectory, observeHandoffs = false } = {},
) {
  const grants = [];
  const replies = new KafkaToolReplyPublisher(brokers, "workspace-grant-check-" + randomUUID());
  const service = randomUUID() + randomUUID();
  const publishResult = (
    { operation: op },
    content = [{ type: "text", text: "GRANTED_WORKSPACE_RESULT" }],
    details,
  ) =>
    replies.publish(op.reply.topic, {
      kind: "tool_result",
      operationId: op.operationId,
      sequence: 1,
      result: {
        toolCallId: op.reply.toolCallId,
        toolName: op.reply.toolName,
        result: { content, ...(details ? { details } : {}) },
        isError: details !== undefined,
      },
    });
  const server = new SandboxControlServer({
    host: "127.0.0.1",
    port: 0,
    serviceToken: service,
    workspaceServiceToken: serviceToken,
    dispatchToken: token,
    broker: { checkHealth: async () => {}, close: async () => {}, listWorkspaceDirectory },
    workspaceGrant: (g) => {
      grants.push(g);
      return true;
    },
    async workspaceHandoff(grant) {
      if (observeHandoffs) grants.push(grant);
      else await publishResult(grant);
    },
  });
  try {
    await replies.start();
    const url = await server.listen();
    const client = new SandboxControlClient({
      baseUrl: url,
      serviceToken: service,
      allowInsecureHttp: true,
    });
    return {
      url,
      grants,
      handoff: (grant) => client.offerWorkspace(grant, token),
      fail: ({ operation: op }, failure) =>
        replies.publish(op.reply.topic, {
          kind: "execution_failure",
          operationId: op.operationId,
          sequence: 1,
          toolCallId: op.reply.toolCallId,
          toolName: op.reply.toolName,
          failure,
        }),
      reply: publishResult,
      async close() {
        try {
          await server.close();
        } finally {
          await replies.close();
        }
      },
    };
  } catch (e) {
    await server.close();
    await replies.close();
    throw e;
  }
}
export async function checkServingWorkspaceGrant({
  observedRequests,
  peer,
  api,
  project,
  session,
  topic,
  partitions,
  pool,
  fake,
  startWorker,
  until,
  claimedInput,
  killWorker,
  observation,
}) {
  const firstWorker = await startWorker(0);
  const first = await claimedInput(
    session,
    fake.prompt("grant_pwd", { kind: "guest", rounds: 1 }),
    randomUUID(),
  );
  const grant = await until(
    "first logical Bash grant reached execution",
    () => peer.grants[0],
    30000,
  );
  const op = grant.operation;
  assert.equal(op.scope.turnId, first.turnId);
  assert.equal(op.scope.sessionId, session);
  assert.equal(op.action, "execute");
  assert.equal(op.reply.toolName, "bash");
  assert.equal(grant.source.topic, topic);
  assert.deepEqual(
    Object.keys(op).sort(),
    [
      "action",
      "args",
      "conversationId",
      "maximumOutputBytes",
      "operationId",
      "reply",
      "scope",
      "taskId",
      "timeoutMs",
    ].sort(),
  );
  const inspect = async () =>
    (
      await pool.query(
        `select m.source_offset from pma_segments.messages m
      where m.source_topic=$1 and m.source_partition=$2 and m.source_offset=$3::bigint and m.role='pi.native'
        and exists(select from jsonb_array_elements(m.content::jsonb->'writes') w where
          w#>>'{write,type}'='task' and w#>>'{write,value,id}'=$4 and w#>>'{write,value,kind}'='pi.tool')`,
        [topic, grant.source.partition, grant.source.offset, String(op.taskId)],
      )
    ).rows[0];
  assert.equal((await inspect()).source_offset, grant.source.offset);
  assert.equal(
    (await pool.query("select to_regclass('pma_segments.workspace_route_spans') as old")).rows[0]
      .old,
    null,
  );
  let other;
  for (let i = 0; i < 128; i++) {
    other = (
      await api.createSession(
        project.projectId,
        project.workspaceId,
        "Same partition " + i,
        "elastic",
      )
    ).sessionId;
    if (kafkaProducerLane(other, partitions) === grant.source.partition) break;
  }
  assert.equal(kafkaProducerLane(other, partitions), grant.source.partition);
  const chat = await claimedInput(other, fake.prompt("while_binding"), randomUUID());
  await until(
    "other Turn sealed while Bash is waiting",
    async () =>
      (
        await pool.query("select from pma_segments.turns where id=$1 and state='completed'", [
          chat.turnId,
        ])
      ).rowCount,
  );
  assert.equal(
    (await pool.query("select from pma_segments.elastic_turn_uses where turn_id=$1", [chat.turnId]))
      .rowCount,
    0,
  );

  assert.equal((await inspect()).source_offset, grant.source.offset);
  if (observation) await replyThroughObservation({ ...observation, pool, peer, grant, until });
  else await peer.reply(grant);
  await until(
    "original Bash result in completed Turn",
    async () =>
      (
        await pool.query(
          `select from pma_segments.turns t join pma_segments.messages m on m.flow_id=t.flow_id and m.tenant_id=t.tenant_id and m.source_offset<=t.output_seal_offset and m.source_offset>coalesce((select max(p.output_seal_offset) from pma_segments.turns p where p.flow_id=t.flow_id and p.tenant_id=t.tenant_id and p.mailbox_position<t.mailbox_position),-1) where t.id=$1 and t.state='completed' and m.role='toolResult' and m.content like '%GRANTED_WORKSPACE_RESULT%'`,
          [first.turnId],
        )
      ).rowCount,
  );
  const last = await claimedInput(
    session,
    fake.prompt("grant_stop", { kind: "guest", rounds: 1 }),
    randomUUID(),
  );
  await until("second admitted Bash", () => peer.grants.length === 2);
  await api.stopSession(session, await browserPosition(api, session));
  await until(
    "cancelled Turn settled",
    async () =>
      (
        await pool.query("select from pma_segments.turns where id=$1 and state='cancelled'", [
          last.turnId,
        ])
      ).rowCount,
  );
  // Simulate a Guest finishing the previously admitted operation after Stop.
  await peer.reply(peer.grants[1]);
  assert.equal(
    peer.grants.some((g) => g.operation.action === "cancel"),
    false,
  );
  assert.equal(peer.grants.filter((g) => g.operation.action === "execute").length, 2);
  const before = observedRequests.length;
  const next = await claimedInput(session, fake.prompt("continue_after_tool_stop"), randomUUID());
  await until(
    "next Turn after interrupted Bash",
    async () =>
      (
        await pool.query("select from pma_segments.turns where id=$1 and state='completed'", [
          next.turnId,
        ])
      ).rowCount,
  );
  assert(
    observedRequests.slice(before).some((r) => r.stoppedToolUnknown),
    "Missing unknown outcome in the next model request",
  );
  assert.equal(peer.grants.length, 2, "Cold context read reissued a sandbox action");
  const lost = await claimedInput(
    session,
    fake.prompt("grant_loss", { kind: "guest", rounds: 1 }),
    randomUUID(),
  );
  const old = await until("Bash admitted before Worker loss", () =>
    peer.grants.find(
      (g) => g.operation.scope.turnId === lost.turnId && g.operation.action === "execute",
    ),
  );
  await killWorker(firstWorker);
  await pool.query(
    "update public.session_leases set valid_until=clock_timestamp() where lease_id=$1",
    [old.operation.scope.writerId],
  );
  await startWorker(1);
  await until(
    "replacement settled an unknown Bash without redelivery",
    async () =>
      (
        await pool.query(
          `select from pma_segments.turns t join pma_segments.messages m on m.flow_id=t.flow_id and m.tenant_id=t.tenant_id and m.source_offset<=t.output_seal_offset and m.source_offset>coalesce((select max(p.output_seal_offset) from pma_segments.turns p where p.flow_id=t.flow_id and p.tenant_id=t.tenant_id and p.mailbox_position<t.mailbox_position),-1) where t.id=$1 and t.state='completed'
    and m.role='toolResult' and m.content like '%tool_operation_outcome_unknown%'`,
          [lost.turnId],
        )
      ).rowCount,
    60000,
  );
  assert.equal(
    peer.grants.filter(
      (g) => g.operation.scope.turnId === lost.turnId && g.operation.action === "execute",
    ).length,
    1,
  );
  console.log(
    JSON.stringify({
      event: "workspace.logical_handoff",
      partition: grant.source.partition,
      otherTurnCompletedWhileHeld: true,
      originalReply: true,
      chatSentPhysicalCancel: false,
      nextModelSawUnknown: true,
      lostBash: "unknown without redelivery",
      projectorRouteTable: false,
    }),
  );
}

async function replyThroughObservation({ db, pull, pool, peer, grant, until }) {
  const { topic, partition, offset } = grant.source;
  const snapshot = await until("Projector certifies the admitted Bash", async () => {
    const value = await pull();
    const proof = value.partitions.find((p) => p.partition === partition);
    return (
      proof?.throughObservationOffset != null &&
      BigInt(proof.throughObservationOffset) >= BigInt(offset) &&
      value
    );
  });
  const facts = new ObservedSessionFacts(db, topic);
  const store = new SessionObservationStore(db);
  const errors = [];
  let processed;
  const observers = new SessionObservers({
    positions: store,
    capacity: 2,
    readNext: (...args) => facts.readNext(...args),
    onError: (error) => errors.push(error),
    control: (tx, session, fact) => applyObservedSessionFact(tx, { topic }, session, fact),
    async external(_owner, _session, work) {
      const { source, operation } = work.command;
      const { observation: position, ...base } = source;
      assert.deepEqual(base, grant.source);
      assert.deepEqual(operation, grant.operation);
      assert.equal(position.sourceId, snapshot.sourceId);
      assert(await peer.handoff(work.command));
      processed = position;
    },
  });
  const routing = new SessionObserverRouting({
    store,
    observers,
    facts,
    pull,
    sourceId: snapshot.sourceId,
    firstOffsets: new Map([[partition, offset]]),
    intervalMs: 100,
    onError: (error) => errors.push(error),
  });
  const probe = await pool.connect();
  try {
    await probe.query("begin");
    await probe.query("lock table pma_segments.control_seal_positions in access exclusive mode");
    routing.start(); // Deliberately no notification for the archived Bash.
    await until("periodic Session observer read the original Bash reply route", () => {
      if (errors.length) throw errors[0];
      return processed;
    });
    const terminal = await until(
      "Session observer settles the seal with the old observer locked",
      async () => {
        if (errors.length) throw errors[0];
        return (
          await pool.query(
            `select t.output_seal_offset::text as offset,p.source_offset::text as observed
        from pma_segments.turns t join pma_segments.session_observation_positions p on p.source_id=$1 and p.partition=$2
          and p.tenant_id=t.tenant_id and p.session_id=$3 where t.id=$4 and t.state='completed'`,
            [
              snapshot.sourceId,
              partition,
              grant.operation.scope.sessionId,
              grant.operation.scope.turnId,
            ],
          )
        ).rows[0];
      },
    );
    assert.equal(terminal.observed, terminal.offset);
    const {
      rows: [old],
    } = await probe.query(
      `select through_offset::text as at from pma_segments.control_seal_positions
      where topic=$1 and partition=$2`,
      [topic, partition],
    );
    assert(!old || BigInt(old.at) < BigInt(terminal.offset));
  } finally {
    try {
      await routing.close();
    } finally {
      await probe.query("rollback");
      probe.release();
    }
  }
  console.log(
    JSON.stringify({
      event: "session.observed_tool_delivery",
      replyMatched: true,
      recoveredWithoutHint: true,
      settledWithoutLegacyObserver: true,
      ordinal: processed.ordinal,
    }),
  );
}

export async function checkObservedDeliveryUpgrade({ c, topic, owner, tenant, migrate }) {
  const flow = randomUUID();
  const intent = { toolName: "bash", operationId: randomUUID(), nativeCallId: "prior" };
  await c.query("insert into flows(tenant_id,flow_id) values($1,$2)", [tenant, flow]);
  const append = (seq, value, offset) =>
    c.query(`select append_flow_entries($1,$2,$3,$4,$5,0,$6)`, [
      tenant,
      flow,
      seq,
      JSON.stringify([
        {
          conversation: 1,
          ordinal: 0,
          role: "pma.tool-intent",
          task: seq + 1,
          assistant: 1,
          content: JSON.stringify(value),
        },
      ]),
      topic,
      offset,
    ]);
  await append(1, intent, "100");
  await c.query(
    `update public.supervisor_connections set state='expired',close_reason='heartbeat_timeout',closed_at=clock_timestamp()
    where worker_id=$1 and state='active'`,
    [owner],
  );
  await migrate();
  const enriched = {
    ...intent,
    delivery: { kind: "workspace", sourceId: "fixture", scope: { sessionId: flow } },
  };
  await append(1, enriched, "100");
  assert.deepEqual(
    (
      await c.query(
        `select content::jsonb as content from messages where tenant_id=$1 and flow_id=$2 and commit_seq=1`,
        [tenant, flow],
      )
    ).rows[0]?.content,
    intent,
  );
  const current = { ...enriched, operationId: randomUUID() };
  await append(2, current, "110");
  await append(2, current, "110");
  await assert.rejects(
    append(2, { ...current, delivery: { ...current.delivery, sourceId: "changed" } }, "110"),
    { code: "PZ002" },
  );
  // These fixture coordinates test the SQL replay contract without publishing
  // Kafka records. Remove them before the serving Projector validates history.
  await c.query("delete from messages where tenant_id=$1 and flow_id=$2", [tenant, flow]);
  await c.query("delete from flows where tenant_id=$1 and flow_id=$2", [tenant, flow]);
  console.log(
    JSON.stringify({
      event: "session.observed_tool_delivery_upgrade",
      historicalGrantReactivated: false,
      newGrantReplay: "unchanged",
      changedDelivery: "refused",
    }),
  );
}

// The controlled execution peer returns exactly the format emitted by the
// HTTPS completion receiver. The Worker, Pi, Kafka, PG and object store are real.
export async function checkWorkspaceImageReply({
  peer,
  store,
  pool,
  session,
  identity,
  fake,
  startWorker,
  claimedInput,
  until,
  api,
  killWorker,
  picture,
  sightings,
  restartCollector,
  readImage,
  brokers,
  topic,
  partitions,
  admin,
}) {
  const { readRetained } = await import("./check-derived-projection-position.mjs");
  const { kafkaProducerLane } = await import("@pi-cloud/protocol");
  const a = await startWorker(0);
  const prior = await claimedInput(session, fake.prompt("before_image"), randomUUID());
  const priorAnswer = await finished(prior.turnId);
  const { turnId } = await claimedInput(
    session,
    fake.prompt("picture_reply", { kind: "guest", rounds: 1, toolName: "read" }),
    randomUUID(),
  );
  const grant = await until("image tool admitted", () => peer.grants[0]);
  assert.equal(grant.operation.reply.toolName, "read");
  const ref = await store.put(
    { tenantId: identity.tenantId, runId: turnId },
    Buffer.from(picture, "base64"),
    "image/png",
  );
  await peer.reply(grant, [
    { type: "text", text: "picture from test guest" },
    { type: "pi_cloud_image_v1", attachment: ref },
  ]);
  async function finished(id) {
    return until(
      "completed Turn with an accepted final answer",
      async () =>
        (
          await pool.query(
            "select m.entry_id from pma_segments.turns t join pma_segments.messages m on m.flow_id=t.flow_id and m.tenant_id=t.tenant_id and m.source_offset<=t.output_seal_offset and m.source_offset>coalesce((select max(p.output_seal_offset) from pma_segments.turns p where p.flow_id=t.flow_id and p.tenant_id=t.tenant_id and p.mailbox_position<t.mailbox_position),-1) and m.role='assistant' where t.id=$1 and t.state='completed' order by m.commit_seq desc limit 1",
            [id],
          )
        ).rows[0]?.entry_id,
      90000,
    );
  }
  const anchor = await finished(turnId);
  const history = (
    await pool.query(
      "select content,attachment_refs from pma_segments.messages m join pma_segments.turns t on t.id=$1 and t.flow_id=m.flow_id and t.tenant_id=m.tenant_id where m.source_offset<=t.output_seal_offset and m.source_offset>coalesce((select max(p.output_seal_offset) from pma_segments.turns p where p.tenant_id=t.tenant_id and p.flow_id=t.flow_id and p.mailbox_position<t.mailbox_position),-1) and m.role='toolResult'",
      [turnId],
    )
  ).rows;
  assert.equal(history.length, 1);
  assert(!history[0].content.includes(picture));
  assert.deepEqual(history[0].attachment_refs[ref.id], ref);
  const lane = kafkaProducerLane(session, partitions);
  const bounds = (await admin.fetchTopicOffsets(topic)).find((p) => p.partition === lane);
  const records = await readRetained(brokers, topic, lane, Number(bounds.low), Number(bounds.high));
  assert(records.some((r) => r.value.includes(ref.id)));
  const maxRecord = Math.max(...records.map((r) => r.bytes));
  assert(maxRecord < 65536);
  assert(
    sightings.includes(true),
    "The Worker must restore the image before the next model request",
  );
  killWorker(a);
  await startWorker(1);
  const fork = (
    await api.forkConversation(session, turnId, String(anchor), undefined, randomUUID())
  ).session.sessionId;
  async function collectDue() {
    await pool.query(
      "update pma_segments.fork_gc set not_before=clock_timestamp() where tenant_id=$1",
      [identity.tenantId],
    );
    await restartCollector();
    await until(
      "due Flow collection completed",
      async () =>
        !(
          await pool.query(
            "select from pma_segments.fork_gc where tenant_id=$1 and not_before<=clock_timestamp() limit 1",
            [identity.tenantId],
          )
        ).rowCount,
    );
    await store.reap(0);
  }
  const early = (
    await api.forkConversation(session, prior.turnId, String(priorAnswer), undefined, randomUUID())
  ).session.sessionId;
  const outside = await readImage(early, ref.id);
  await outside.arrayBuffer();
  assert.equal(outside.status, 404, "A Fork before the result must not inherit a later image");
  await api.deleteConversation(early);
  await api.deleteConversation(session);
  await collectDue();
  const download = await readImage(fork, ref.id);
  assert.equal(download.status, 200);
  assert.equal(Buffer.from(await download.arrayBuffer()).toString("base64"), picture);
  const before = sightings.length;
  const child = await claimedInput(fork, fake.prompt("picture_fork"), randomUUID());
  await finished(child.turnId);
  assert(
    sightings.slice(before).includes(true),
    "The cold Fork model request must carry the same bytes",
  );
  await api.deleteConversation(fork);
  await collectDue();
  assert.equal(
    (
      await pool.query(
        "select from public.session_attachment_objects where tenant_id=$1 and id=$2",
        [identity.tenantId, ref.id],
      )
    ).rowCount,
    0,
  );
  console.log(
    JSON.stringify({
      event: "workspace.image_reply",
      deniedBeforeResult: true,
      readableAfterSourceGC: true,
      reclaimedAfterLastFork: true,
      imageBytes: ref.byteLength,
      maxRecord,
      bodyBytes: Buffer.byteLength(history[0].content),
      coldFork: true,
      requests: fake.metrics().completed,
    }),
  );
}

// A confirmed write with an unknown physical outcome must never be resent.
// Pi can continue with a different tool after the same Turn changes Worker.
export async function checkFileToolHandoff({
  peer,
  session,
  pool,
  startWorker,
  claimedInput,
  fake,
  until,
  killWorker,
}) {
  const a = await startWorker(0);
  const { turnId } = await claimedInput(
    session,
    fake.prompt("file_handoff", { kind: "guest", toolName: "workspace_files", rounds: 4 }),
    randomUUID(),
  );
  const first = await until("first file write accepted", () => peer.grants[0]);
  assert.equal(first.operation.reply.toolName, "write");
  await killWorker(a);
  await pool.query(
    "update public.session_leases set valid_until=clock_timestamp() where lease_id=$1",
    [first.operation.scope.writerId],
  );
  await startWorker(1);
  for (const [index, name] of ["edit", "read", "bash"].entries()) {
    const grant = await until(
      "next distinct file intent " + name,
      () => peer.grants[index + 1],
      90000,
    );
    assert.equal(grant.operation.reply.toolName, name);
    assert.equal(grant.operation.scope.turnId, turnId);
    assert(grant.operation.scope.fencingToken > first.operation.scope.fencingToken);
    await peer.reply(grant);
  }
  await until(
    "file Turn finished after takeover",
    async () =>
      (
        await pool.query("select from pma_segments.turns where id=$1 and state='completed'", [
          turnId,
        ])
      ).rowCount,
    90000,
  );
  const { rows } = await pool.query(
    "select content::jsonb as entry from pma_segments.messages m join pma_segments.turns t on t.id=$1 and t.flow_id=m.flow_id and t.tenant_id=m.tenant_id where m.source_offset<=t.output_seal_offset and m.source_offset>coalesce((select max(p.output_seal_offset) from pma_segments.turns p where p.tenant_id=t.tenant_id and p.flow_id=t.flow_id and p.mailbox_position<t.mailbox_position),-1) and m.role='toolResult' order by commit_seq,ordinal",
    [turnId],
  );
  assert.equal(rows.length, 4);
  assert(rows[0].entry.model[0].isError);
  assert(JSON.stringify(rows[0].entry).includes("previous Worker stopped"));
  assert.deepEqual(
    peer.grants.map((g) => g.operation.reply.toolName),
    ["write", "edit", "read", "bash"],
  );
  console.log(
    JSON.stringify({
      event: "workspace.file_takeover",
      writeOffers: 1,
      unknownResults: 1,
      totalOffers: peer.grants.length,
    }),
  );
}
