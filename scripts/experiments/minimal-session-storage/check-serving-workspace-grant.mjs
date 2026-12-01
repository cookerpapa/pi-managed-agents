import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { KafkaToolReplyPublisher } from "@pi-cloud/event-log";
import { kafkaProducerLane } from "@pi-cloud/runtime-core/kafka-accepted-fact";
import { SandboxControlServer } from "../../../packages/sandbox-control/src/sandbox-control-server.ts";

// The private execution endpoint acknowledges the grant and deliberately holds
// physical work. The Worker, Tool host, API, Projector, database and both Kafka
// directions use the matched serving paths.
export async function heldWorkspaceExecution(token, brokers) {
  const grants = [];
  const replies = new KafkaToolReplyPublisher(brokers, "workspace-grant-check-" + randomUUID());
  const server = new SandboxControlServer({
    host: "127.0.0.1",
    port: 0,
    serviceToken: token,
    broker: { checkHealth: async () => {}, close: async () => {} },
    workspaceGrant: (g) => {
      grants.push(g);
      return true;
    },
  });
  try {
    await replies.start();
    return {
      url: await server.listen(),
      grants,
      reply: ({ operation: op }) =>
        replies.publish(op.reply.topic, {
          kind: "tool_result",
          operationId: op.operationId,
          sequence: 1,
          result: {
            toolCallId: op.reply.toolCallId,
            toolName: "bash",
            result: { content: [{ type: "text", text: "GRANTED_WORKSPACE_RESULT" }] },
            isError: false,
          },
        }),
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
        `select workspace_allocation_id,projection_tools->$2 as pending,to_regclass('pma_segments.workspace_route_spans') as legacy from pma_segments.turns where id=$1`,
        [first.turnId, String(op.taskId)],
      )
    ).rows[0];
  const row = await inspect();
  assert.equal(row.legacy, null);
  assert.equal(row.workspace_allocation_id, null);
  assert.equal(row.pending.operationId, op.operationId);
  assert.equal(row.pending.offset, grant.source.offset);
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
  assert.equal((await inspect()).pending.operationId, op.operationId);
  await peer.reply(grant);
  await until(
    "original Bash result in completed Turn",
    async () =>
      (
        await pool.query(
          `select from pma_segments.turns t join pma_segments.messages m on m.run_id=t.id where t.id=$1 and t.state='completed' and m.role='toolResult' and m.content like '%GRANTED_WORKSPACE_RESULT%'`,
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
  await api.cancelTurn(session, last.turnId, randomUUID());
  const cancel = await until(
    "original workspace cancellation",
    () => peer.grants.find((g) => g.operation.action === "cancel"),
    30000,
  );
  assert.equal(cancel.operation.operationId, peer.grants[1].operation.operationId);
  await until(
    "cancelled Turn settled",
    async () =>
      (
        await pool.query("select from pma_segments.turns where id=$1 and state='cancelled'", [
          last.turnId,
        ])
      ).rowCount,
  );
  assert.equal(peer.grants.filter((g) => g.operation.action === "execute").length, 2);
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
          `select from pma_segments.turns t join pma_segments.messages m on m.run_id=t.id where t.id=$1 and t.state='completed'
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
      originalCancel: true,
      lostBash: "unknown without redelivery",
      projectorRouteTable: false,
    }),
  );
}
