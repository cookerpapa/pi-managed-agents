import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { KafkaWorkerProducer } from "@pi-cloud/event-log";
import { kafkaProducerLane } from "@pi-cloud/runtime-core/kafka-accepted-fact";
import { openStore, paths } from "../../serving/independent-session/config.mjs";
import { SessionHistoryProjector } from "./independent-session-runtime.mjs";
import { nativeBashFact, nativeBashTrace } from "./native-bash-trace.mjs";
import { decodeWorkspaceFact, encodeWorkspaceFact } from "./workspace-operations.mjs";
import { readRetained } from "./check-derived-projection-position.mjs";

export async function checkWholeSessionGc({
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
}) {
  const newSession = async (label) =>
    (await api.createSession(project.projectId, project.workspaceId, label, "elastic")).sessionId;
  const untouched = await newSession("Empty and live"),
    discarded = await newSession("Empty and deleted"),
    worked = await newSession("Delete after work");
  const { turnId } = await send(worked, "last_before_delete");
  const {
    rows: [writer],
  } = await pool.query("select lease_id,fencing_token from pma_segments.turns where id=$1", [
    turnId,
  ]);
  const scope = {
    tenantId: identity.tenantId,
    sessionId: worked,
    piSessionId: worked,
    turnId,
    writerId: writer.lease_id,
    fencingToken: Number(writer.fencing_token),
  };
  const frames = await nativeBashTrace(scope, undefined, { requestId: randomUUID() });
  const op = randomUUID(),
    intent = frames
      .map((f) => nativeBashFact(scope, f, [], op, "pi-cloud.tool-replies.v4." + scope.writerId))
      .find((f) => f.workspaceOperations.length);
  assert(intent);
  const wire = encodeWorkspaceFact(intent),
    fact = decodeWorkspaceFact(Buffer.from(wire)).fact;
  const part = kafkaProducerLane(worked, partitions);
  const end = async () =>
    BigInt((await admin.fetchTopicOffsets(topic)).find((p) => p.partition === part).high);
  const reader = async () =>
    new SessionHistoryProjector({
      topic,
      partitions,
      pool: await openStore(
        { write: paths(pool.options.connectionString).write, topic, partitions },
        { historyProjection: true },
      ),
    });
  const refuse = async (p, offset) =>
    assert.equal(
      await p.consume(
        { topic, partition: part, offset, fact },
        () => true,
        () => assert.fail("Deleted writer acquired dispatch permission"),
      ),
      false,
    );
  const warm = await reader();
  try {
    await refuse(warm, await end());
    await api.deleteConversation(worked);
    await refuse(warm, await end());
  } finally {
    await warm.store.db.destroy();
  }
  await api.deleteConversation(discarded);
  const counts = async (id) =>
    (
      await pool.query(
        `select exists(select from public.sessions where id=$1) as public,
    exists(select from pma_segments.sessions where id=$1) as logical,
    exists(select from pma_segments.flows where flow_id=$1) as physical`,
        [id],
      )
    ).rows[0];
  for (const s of [discarded, worked]) {
    const {
      rows: [edit],
    } = await pool.query(
      `select old_flow_id,new_flow_id from pma_segments.session_history_edits where tenant_id=$1 and session_id=$2 and kind='delete'`,
      [identity.tenantId, s],
    );
    assert.equal(edit.old_flow_id, s);
    assert.equal(edit.new_flow_id, null);
    assert.deepEqual(await counts(s), { public: false, logical: false, physical: true });
  }
  await pool.query(
    "update pma_segments.fork_gc set not_before=now() where flow_id=any($1::uuid[])",
    [[discarded, worked]],
  );
  await restartCollector();
  await until(
    "retired Flows collected",
    async () => !(await counts(discarded)).physical && !(await counts(worked)).physical,
  );
  assert.deepEqual(await counts(untouched), { public: true, logical: true, physical: true });
  const cold = await reader(),
    producer = new KafkaWorkerProducer({
      brokers,
      topic,
      independentSessionLog: true,
      clientId: "test-deleted-session",
    });
  try {
    await producer.start();
    const before = await end();
    await producer.append(part, { sessionId: worked, factId: fact.factId, value: wire });
    const tail = await readRetained(brokers, topic, part, before, await end());
    const late = tail.find((r) => decodeWorkspaceFact(r.value).fact.factId === fact.factId);
    assert(late);
    const low = BigInt(
      (await admin.fetchTopicOffsets(topic)).find((p) => p.partition === part).low,
    );
    assert.equal(
      (await cold.replayOffsets([{ partition: part, low, high: await end() }])).get(part),
      low,
    );
    await refuse(cold, BigInt(late.offset));
    assert.deepEqual(await counts(worked), { public: false, logical: false, physical: false });
    assert.equal(
      (
        await pool.query("select from pma_segments.messages where tenant_id=$1 and flow_id=$2", [
          identity.tenantId,
          worked,
        ])
      ).rowCount,
      0,
    );
  } finally {
    await producer.close();
    await cold.store.db.destroy();
  }
}
