// Exercise physical history collection, real broker retention, and the serving recovery reader.
import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import kafkaNative from "@confluentinc/kafka-javascript";
import { KafkaWorkerProducer } from "@pi-cloud/event-log";
import { IndependentSessionRuntime } from "./independent-session-runtime.mjs";
import { decodeWorkspaceFact } from "./workspace-operations.mjs";
import { paths } from "../../serving/independent-session/config.mjs";
import pg from "pg";
import { kafkaProducerLane } from "@pi-cloud/runtime-core/kafka-accepted-fact";

export async function readRetained(brokers, topic, partition, from, to) {
  if (from === to) return [];
  const tap = new kafkaNative.KafkaConsumer(
    {
      "metadata.broker.list": brokers.join(","),
      "group.id": "cursor-check-" + randomUUID(),
      "enable.auto.commit": false,
    },
    {},
  );
  await new Promise((ok, fail) => tap.connect({}, (e) => (e ? fail(e) : ok())));
  try {
    tap.setDefaultConsumeTimeout(200);
    tap.assign([{ topic, partition, offset: Number(from) }]);
    const records = [],
      deadline = Date.now() + 12000;
    while (Date.now() < deadline && (!records.length || records.at(-1).offset < to - 1)) {
      const batch = await new Promise((ok, fail) =>
        tap.consume(128, (e, rows) => (e ? fail(e) : ok(rows))),
      );
      for (const { offset, value } of batch)
        if (offset >= from && offset < to) records.push({ offset, bytes: value.length, value });
    }
    return records;
  } finally {
    await new Promise((ok) => tap.disconnect(ok));
  }
}

export async function checkCursorGc({
  api,
  pool,
  session,
  project,
  identity,
  fake,
  startWorker,
  until,
  admin,
  topic,
  brokers,
  partitions,
  restartCollector,
}) {
  const c = await pool.connect();
  const partition = kafkaProducerLane(session, partitions);
  try {
    await c.query("set search_path=pma_segments,public");
    assert.equal(
      (await c.query("select to_regclass('pma_segments.accepted_fact_projection_offsets') retired"))
        .rows[0].retired,
      null,
    );
    const pos = async () =>
      Number(
        (
          await c.query(
            "select coalesce(max(source_offset)+1,0) as next_offset from messages where source_topic=$2 and source_partition=$1",
            [partition, topic],
          )
        ).rows[0].next_offset,
      );
    const bounds = async () =>
      (await admin.fetchTopicOffsets(topic)).find((b) => b.partition === partition);
    await startWorker(0);
    const chat = async (s, name) => {
      const receipt = await api.acceptTurn(s, fake.prompt(name), "turn:" + randomUUID());
      const turn = await until(
        "retained canonical answer and seal",
        async () =>
          (
            await c.query(
              `select t.id from turns t
        join user_or_agent_messages m on m.turn_id=t.id and m.starts_turn where m.session_id=$1 and (m.id=$2 or t.id=$3)
        and t.state='completed' and t.output_seal_offset is not null`,
              [s, receipt.inputId ?? null, receipt.turnId],
            )
          ).rows[0]?.id,
      );
      return turn;
    };
    await chat(session, "keep");
    const initial = await pos();
    let other;
    for (let i = 0; i < 100; i++) {
      const s = (
        await api.createSession(
          project.projectId,
          project.workspaceId,
          "Disposable history",
          "elastic",
        )
      ).sessionId;
      if (kafkaProducerLane(s, partitions) === partition) {
        other = s;
        break;
      }
    }
    assert(other);
    const first = await chat(other, "retired1");
    const last = await chat(other, "retired2");
    const high = await pos();
    assert(high > initial);
    const lastAnswer = async (turn) =>
      String(
        (
          await c.query(
            "select entry_id from messages where run_id=$1 and role='assistant' order by commit_seq desc limit 1",
            [turn],
          )
        ).rows[0].entry_id,
      );
    const anchor = await lastAnswer(first);
    const fork = (
      await api.forkConversation(
        other,
        last,
        await lastAnswer(last),
        undefined,
        "fork:" + randomUUID(),
      )
    ).session.sessionId;
    // This fork can prune inherited history before ever acquiring its own writer.
    await api.pruneConversation(fork, first, anchor, "prune:" + randomUUID());
    const {
      rows: [emptyFork],
    } = await c.query(
      `select s.retired_flow_fence,
      (select count(*)::int from turns t where t.tenant_id=s.tenant_id and t.session_id=s.flow_id) as own_turns
      from sessions s where s.tenant_id=$1 and s.id=$2`,
      [identity.tenantId, fork],
    );
    assert.equal(emptyFork.own_turns, 0);
    assert.equal(Number(emptyFork.retired_flow_fence), 0);
    assert(JSON.stringify(await api.getConversation(other)).includes("PMA_DONE retired2"));
    const key = "prune:" + randomUUID();
    await api.pruneConversation(other, first, anchor, key);
    const deadline = async () =>
      (
        await c.query(
          "select not_before::text as at from fork_gc where tenant_id=$1 and flow_id=$2",
          [identity.tenantId, other],
        )
      ).rows[0].at;
    const due = await deadline();
    assert((await api.pruneConversation(other, first, anchor, key)).replayed);
    assert.equal(await deadline(), due);
    const facts = await c.query(
      `select operation_key,anchor_turn_id,anchor_entry_id::text,old_flow_id,new_flow_id,
        q.not_before>=e.changed_at+interval '7 days' as grace
      from session_history_edits e join fork_gc q on (q.tenant_id,q.flow_id)=(e.tenant_id,e.old_flow_id)
      where e.session_id=$1 and e.kind='prune'`,
      [other],
    );
    assert.equal(facts.rowCount, 1);
    assert.equal(facts.rows[0].operation_key, key);
    assert.equal(facts.rows[0].anchor_turn_id, first);
    assert.equal(facts.rows[0].anchor_entry_id, anchor);
    assert.notEqual(facts.rows[0].new_flow_id, other);
    assert(facts.rows[0].grace);
    const afterHide = await pos();
    assert.equal(afterHide, high);
    await restartCollector();
    const stored = async (id) =>
      (await c.query("select count(*)::int as n from messages where run_id=$1", [id])).rows[0].n;
    assert((await stored(last)) > 0);
    // Accelerate only this isolated tenant's clock boundary. The actual command
    // executor must discover and drain due work through its startup pass.
    const collectDue = async () => {
      await c.query("update fork_gc set not_before=now()-interval '1 second' where tenant_id=$1", [
        identity.tenantId,
      ]);
      await restartCollector();
      await until(
        "maintenance collected all due work",
        async () =>
          !(
            await c.query("select from fork_gc where tenant_id=$1 and not_before<=now() limit 1", [
              identity.tenantId,
            ])
          ).rowCount,
        20000,
      );
    };
    await collectDue();
    assert((await stored(first)) > 0);
    assert.equal(await stored(last), 0);
    assert(JSON.stringify(await api.getConversation(fork)).includes("PMA_DONE retired1"));
    // The logical Session survives a prune. Exercise an old publication after
    // its Turn and seal have been collected, while the broker still retains it.
    const retainedBeforeDelete = await bounds();
    const retainedPublications = await readRetained(
      brokers,
      topic,
      partition,
      Number(retainedBeforeDelete.low),
      Number(retainedBeforeDelete.high),
    );
    async function replayRetired(watermarks, records, shouldSkip) {
      const overlap = new IndependentSessionRuntime({
        pool: new pg.Pool({ connectionString: paths(pool.options.connectionString).write }),
        topic,
        partitions,
      });
      try {
        await overlap.replayOffsets([
          { partition, low: BigInt(watermarks.low), high: BigInt(watermarks.high) },
        ]);
        let examined = 0;
        for (const item of records) {
          const fact = decodeWorkspaceFact(item.value).fact;
          if (!shouldSkip(fact)) continue;
          examined++;
          assert.equal(
            await overlap.consume(
              { fact, topic, partition, offset: BigInt(item.offset) },
              () => true,
              () => assert.fail("Retired operation requested dispatch permission"),
            ),
            false,
          );
        }
        assert(examined > 0);
      } finally {
        await overlap.store.db.destroy();
      }
    }
    await replayRetired(retainedBeforeDelete, retainedPublications, (f) => f.scope.runId === last);
    assert.equal(await stored(last), 0);
    const originalWire = retainedPublications.find((item) => {
      const { fact } = decodeWorkspaceFact(item.value);
      return (
        fact.kind === "durable_commit" &&
        fact.scope.runId === last &&
        fact.commit.writes.some((w) => w.type === "entry")
      );
    });
    assert(originalWire);
    const { fact: stale } = decodeWorkspaceFact(originalWire.value);
    const {
      rows: [current],
    } = await c.query(
      "select flow_id,retired_flow_fence from sessions where tenant_id=$1 and id=$2",
      [identity.tenantId, other],
    );
    assert.equal(current.flow_id, facts.rows[0].new_flow_id);
    assert.notEqual(current.flow_id, facts.rows[0].old_flow_id);
    assert.equal(Number(current.retired_flow_fence), stale.scope.fencingToken);
    const {
      rows: [remaining],
    } = await c.query(
      `select max(epoch)::int as epoch from (
      select source_generation as epoch from messages where tenant_id=$1 and source_session_id=$2
      union all select (content::jsonb->>'fencingToken')::bigint from messages where tenant_id=$1
        and sealed_writer_id is not null and content::jsonb->>'sessionId'=$2::text
    ) history`,
      [identity.tenantId, other],
    );
    assert(
      stale.scope.fencingToken > (remaining.epoch ?? 0),
      "Only the logical Session retains this generation",
    );
    const lateAt = BigInt((await bounds()).high);
    const delayed = new KafkaWorkerProducer({
      brokers,
      topic,
      clientId: "late-retired-worker-" + randomUUID(),
      independentSessionLog: true,
    });
    try {
      await delayed.start();
      await delayed.append(partition, {
        sessionId: other,
        factId: stale.factId,
        value: originalWire.value,
      });
    } finally {
      await delayed.close();
    }
    // A fresh Projector cannot use scheduling rows or the edit audit to decide
    // whether this newly appended record may write or acquire dispatch permission.
    const role = "fence_reader_" + randomUUID().replaceAll("-", "");
    await c.query("create role " + role);
    let cold;
    try {
      await c.query("grant usage on schema pma_segments to " + role);
      await c.query("grant select on pma_segments.sessions,pma_segments.messages to " + role);
      const url = new URL(paths(pool.options.connectionString).write);
      url.searchParams.set("options", "-c search_path=pma_segments,public -c role=" + role);
      cold = new IndependentSessionRuntime({
        pool: new pg.Pool({ connectionString: url.href }),
        topic,
        partitions,
      });
      for (const relation of ["turns", "public.session_leases", "session_history_edits"])
        await assert.rejects(cold.store.pool.query("select from " + relation + " limit 1"), {
          code: "42501",
        });
      assert.equal(
        await cold.consume(
          { fact: stale, topic, partition, offset: lateAt },
          () => true,
          () => assert.fail("Old writer acquired a new dispatch grant"),
        ),
        false,
      );
    } finally {
      await cold?.store.db.destroy();
      await c.query("drop owned by " + role);
      await c.query("drop role " + role);
    }
    const freshTurn = await chat(other, "after_prune");
    const fresh = (
      await c.query("select session_id,fencing_token from turns where id=$1", [freshTurn])
    ).rows[0];
    assert.equal(fresh.session_id, current.flow_id);
    assert(Number(fresh.fencing_token) > Number(current.retired_flow_fence));
    assert.equal(await stored(last), 0);

    console.log(
      JSON.stringify({
        event: "prune.retained_fence",
        retired: Number(current.retired_flow_fence),
        survivingHistoryGeneration: remaining.epoch,
        lateOffset: String(lateAt),
        fresh: Number(fresh.fencing_token),
        oldRows: await stored(last),
      }),
    );
    await api.deleteConversation(other);
    await api.deleteConversation(other);
    await collectDue();
    const shared = await pos();
    await api.deleteConversation(fork);
    await collectDue();
    const afterGc = await pos();
    assert.equal(afterGc, initial);
    assert.equal(await stored(first), 0);
    assert.equal(
      (await c.query("select from session_history_edits where requested_session_id=$1", [other]))
        .rowCount,
      2,
    );
    // The collector's grace may expire while Kafka still retains the retired
    // publications. Replay them with a fresh owner before advancing the broker floor.
    const before = await bounds();
    const tail = await readRetained(brokers, topic, partition, afterGc, Number(before.high));
    await replayRetired(before, tail, (fact) => fact.scope.sessionId === other);
    assert.equal(await stored(first), 0);
    assert.equal(await stored(last), 0);
    const cut = Number(before.high) - 3;
    assert(cut > afterGc);
    await admin.deleteTopicRecords({ topic, partitions: [{ partition, offset: String(cut) }] });
    const retained = await until("broker low watermark advanced", async () => {
      const b = await bounds();
      return Number(b.low) === cut && b;
    });
    const runtime = new IndependentSessionRuntime({
      pool: new pg.Pool({ connectionString: paths(pool.options.connectionString).write }),
      topic,
      partitions,
    });
    let start;
    try {
      const bounds = { partition, low: BigInt(retained.low), high: BigInt(retained.high) };
      const starts = await runtime.replayOffsets([bounds]);
      start = starts.get(partition);
      assert.equal(start, bounds.low);
      assert.equal(runtime.projection.view.next.get(partition), bounds.low);
      const expired = await runtime.replayOffsets([
        { partition, low: BigInt(high) + 1n, high: BigInt(high) + 2n },
      ]);
      assert.equal(expired.get(partition), BigInt(high) + 1n);
    } finally {
      await runtime.store.db.destroy();
    }
    const records = await readRetained(
      brokers,
      topic,
      partition,
      Math.max(afterGc, Number(retained.low)),
      Number(retained.high),
    );
    assert.deepEqual(
      records.map((r) => r.offset),
      [cut, cut + 1, cut + 2],
    );
    // Report separately the surviving broker suffix and the actual cold start.
    console.log(
      JSON.stringify({
        check: "retained source and physical collection",
        partition,
        initial,
        high,
        afterHide,
        shared,
        afterGc,
        kafkaLow: cut,
        kafkaEnd: Number(retained.high),
        coldStart: String(start),
        brokerRetainedRecords: records.length,
        bytes: records.reduce((n, r) => n + r.bytes, 0),
      }),
    );
  } finally {
    await c.query("reset search_path");
    c.release();
  }
}
