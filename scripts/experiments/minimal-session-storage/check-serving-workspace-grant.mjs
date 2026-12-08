import { browserPosition } from "./check-stop-position.mjs";
import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { KafkaToolReplyPublisher } from "@pi-cloud/event-log";
import { TOOL_PROGRESS_PATH, ToolPreviewBuffer, previewUpdate } from "@pi-cloud/protocol";
import { kafkaProducerLane } from "@pi-cloud/runtime-core/kafka-accepted-fact";
import { SandboxControlServer } from "../../../packages/sandbox-control/src/sandbox-control-server.ts";

// The private execution endpoint acknowledges the grant and deliberately holds
// physical work. The Worker, Tool host, API, Projector, database and both Kafka
// directions use the matched serving paths.
export async function heldWorkspaceExecution(
  token,
  brokers,
  { serviceToken, listWorkspaceDirectory, loseFirstAcknowledgement } = {},
) {
  const grants = [];
  let acknowledgementLost = false;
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
    async workspaceHandoff(grant) {
      if (
        loseFirstAcknowledgement &&
        grants.some(
          (seen) =>
            seen.operation.operationId === grant.operation.operationId &&
            seen.operation.action === grant.operation.action,
        )
      )
        return;
      grants.push(grant);
      if (loseFirstAcknowledgement && grant.confirmedHandoff && !acknowledgementLost) {
        acknowledgementLost = true;
        throw Error("Fixture lost Guest acknowledgement");
      }
    },
  });
  try {
    await replies.start();
    const url = await server.listen();
    return {
      url,
      grants,
      acknowledgementLost: () => acknowledgementLost,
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

export async function checkWorkspaceToolPreview({
  peer,
  api,
  session,
  fake,
  until,
  startWorker,
  claimedInput,
  projector,
  token,
}) {
  await startWorker(0);
  const input = await claimedInput(
    session,
    fake.prompt("live_bash_preview", { kind: "guest", rounds: 1 }),
    randomUUID(),
  );
  const grant = await until("Bash accepted by execution", () => peer.grants[0]);
  const op = grant.operation;
  const toolCallId = `task:${op.taskId}`;
  const watchers = [];
  const open = () => {
    const abort = new AbortController(),
      preview = new ToolPreviewBuffer(),
      events = [];
    const watcher = { abort, preview, events };
    watchers.push(watcher);
    watcher.stream = api.streamSession({
      sessionId: session,
      signal: abort.signal,
      onStatus() {},
      onSnapshot(snapshot) {
        watcher.snapshot = snapshot.conversation;
      },
      onOutput(event) {
        events.push(event);
      },
      onToolProgress(progress) {
        assert.equal(progress.turnId, input.inputId);
        assert.equal(progress.toolCallId, toolCallId);
        assert.equal(progress.operationId, op.operationId);
        preview.accept(progress.update);
      },
    });
    return watcher;
  };
  const post = ({ update, turnId = op.scope.turnId, credential = token }) =>
    fetch(new URL(TOOL_PROGRESS_PATH, projector), {
      method: "POST",
      headers: { authorization: `Bearer ${credential}`, "content-type": "application/json" },
      body: JSON.stringify({
        tenantId: op.scope.tenantId,
        partition: grant.source.partition,
        progress: {
          type: "tool.progress",
          version: 2,
          sessionId: session,
          turnId,
          toolCallId,
          operationId: op.operationId,
          update,
        },
      }),
    });
  try {
    const page = open();
    await until("snapshot contains the running tool", () =>
      page.snapshot?.turns.some(
        (turn) =>
          turn.openingInputId === input.inputId &&
          turn.transcript?.items.some(
            (item) => item.toolCallId === toolCallId && item.status === "running",
          ),
      ),
    );
    const prefix = "building fixture\n".repeat(16);
    const first = { revision: 1, text: prefix + "PREVIEW_ONLY 25%" };
    const reset = { kind: "reset", ...first };
    assert.equal((await post({ update: reset, credential: "invalid" })).status, 401);
    assert.equal((await post({ update: reset, turnId: randomUUID() })).status, 204);
    assert.equal((await post({ update: reset })).status, 204);
    await until("preview reached the open page", () => page.preview.current?.text === first.text);

    const next = { revision: 2, text: prefix + "PREVIEW_ONLY 50%" };
    const change = previewUpdate(first, next);
    assert.equal(change.kind, "delta");
    assert.equal((await post({ update: change })).status, 204);
    await until(
      "progress bar replaced on the open page",
      () => page.preview.current?.text === next.text,
    );

    const fresh = open();
    await until("second page subscribed mid-command", () => fresh.snapshot);
    const latest = { revision: 3, text: prefix + "PREVIEW_ONLY 75%" };
    assert.equal((await post({ update: { kind: "reset", ...latest } })).status, 204);
    await until("both pages receive the fresh preview", () =>
      watchers.every(({ preview }) => preview.current?.text === latest.text),
    );
    assert(!JSON.stringify(await api.getConversation(session)).includes("PREVIEW_ONLY"));
    await peer.reply(grant);
    await until("both pages receive the formal result", () =>
      watchers.every(({ events }) =>
        events.some(
          (event) => event.type === "tool.completed" && event.payload.toolCallId === toolCallId,
        ),
      ),
    );
    const late = { kind: "reset", revision: 4, text: "STALE_PREVIEW" };
    assert.equal((await post({ update: late })).status, 204);
    await until("both pages receive the seal", () =>
      watchers.every(({ events }) => events.some((event) => event.type === "turn.completed")),
    );
    assert(watchers.every(({ preview }) => preview.current?.revision === latest.revision));
    const history = await api.getConversation(session);
    assert(JSON.stringify(history).includes("GRANTED_WORKSPACE_RESULT"));
    assert(!JSON.stringify(history).includes("PREVIEW_ONLY"));
    console.log(
      JSON.stringify({
        event: "session.tool.preview",
        pages: watchers.length,
        persistedPreview: false,
        finalResults: 1,
      }),
    );
  } finally {
    for (const { abort } of watchers) abort.abort();
    await Promise.all(watchers.map(({ stream }) => stream));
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
  assert(grant.source.observation);
  await peer.reply(grant);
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
  if (process.argv.includes("--workspace-ack-loss")) assert(peer.acknowledgementLost());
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
  const { encodeFlowPosition } = await import("@pi-cloud/runtime-core/flow-history-position");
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
            "select m.flow_id,m.source_topic,m.source_partition,m.source_offset,m.ordinal from pma_segments.turns t join pma_segments.messages m on m.flow_id=t.flow_id and m.tenant_id=t.tenant_id and m.source_offset<=t.output_seal_offset and m.source_offset>coalesce((select max(p.output_seal_offset) from pma_segments.turns p where p.flow_id=t.flow_id and p.tenant_id=t.tenant_id and p.mailbox_position<t.mailbox_position),-1) and m.role='assistant' where t.id=$1 and t.state='completed' order by m.commit_seq desc limit 1",
            [id],
          )
        ).rows[0],
      90000,
    );
  }
  const anchor = await finished(turnId);
  const history = (
    await pool.query(
      "select m.content,a.attachment_id from pma_segments.messages m join pma_segments.flow_attachment_positions a using(tenant_id,flow_id,commit_seq,ordinal) join pma_segments.turns t on t.id=$1 and t.flow_id=m.flow_id and t.tenant_id=m.tenant_id where m.source_offset<=t.output_seal_offset and m.source_offset>coalesce((select max(p.output_seal_offset) from pma_segments.turns p where p.tenant_id=t.tenant_id and p.flow_id=t.flow_id and p.mailbox_position<t.mailbox_position),-1) and m.role='toolResult'",
      [turnId],
    )
  ).rows;
  assert.equal(history.length, 1);
  assert(!history[0].content.includes(picture));
  assert.equal(history[0].attachment_id, ref.id);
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
  const forkAtAnswer = async (row) =>
    (
      await api.forkAtPosition(
        session,
        encodeFlowPosition({
          version: 4,
          session,
          window: row.flow_id,
          source: row.flow_id,
          topic: row.source_topic,
          partition: row.source_partition,
          offset: String(row.source_offset),
          slot: row.ordinal,
        }),
        undefined,
        randomUUID(),
      )
    ).session.sessionId;
  const fork = await forkAtAnswer(anchor);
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
  const early = await forkAtAnswer(priorAnswer);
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
