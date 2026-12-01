// Timing gates and write observers are installed only on the disposable serving database.
import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { createServer } from "node:http";
import { setTimeout as delay } from "node:timers/promises";
import pg from "pg";
import { kafkaProducerLane } from "@pi-cloud/runtime-core/kafka-accepted-fact";
import { toolReplyTopic } from "@pi-cloud/event-log";
import { ControlToolDispatcher } from "../../../packages/control-plane/src/control-tool-dispatcher.ts";
import { paths } from "../../serving/independent-session/config.mjs";
import { FamilyPresentation } from "./family-presentation.mjs";
import { captureNativeUsage } from "./native-usage-fixture.mjs";
import { encodeWorkspaceFact } from "./workspace-operations.mjs";

const partition = 0;
const gate = { a: 523101, b: 523102 };
async function wait(label, read) {
  const deadline = performance.now() + 30000;
  do {
    const result = await read();
    if (result) return result;
    await delay(20);
  } while (performance.now() < deadline);
  throw Error("Timed out waiting for " + label);
}

async function gateTarget(c, offset) {
  const signature = "project_ready(text,integer,bigint,bigint,jsonb,boolean,boolean,boolean)";
  const {
    rows: [{ ddl }],
  } = await c.query("select pg_get_functiondef($1::regprocedure) ddl", [
    "pma_segments." + signature,
  ]);
  await c.query("alter function " + signature + " rename to race_subject");
  const declaration = ddl.slice(0, ddl.indexOf("RETURNS text"));
  await c.query(`create table race_calls(actor text, outcome text);
    create table race_changes(actor text, phase text, operation text);
    create function observe_replayed_entry() returns trigger language plpgsql as $$
    begin
      insert into race_changes values(current_setting('application_name'),TG_WHEN,TG_OP);
      return new;
    end $$;`);
  for (const phase of ["before", "after"])
    await c.query(`create trigger race_${phase} ${phase} insert or update on messages
    for each row when (new.role='assistant' and new.source_partition=${partition} and new.source_offset=${offset})
    execute function observe_replayed_entry()`);
  await c.query(
    declaration +
      `RETURNS text LANGUAGE plpgsql AS $$
    declare actor text:=current_setting('application_name'); result text;
      target boolean:=p_partition=${partition} and exists(select from jsonb_array_elements(p_frames) f
        where (f->>'offset')::bigint=${offset} and exists(select from jsonb_array_elements(f->'ops') op where op->>'kind'='message'));
    begin
      if target then perform pg_advisory_xact_lock(case actor when 'projector-a' then ${gate.a} else ${gate.b} end); end if;
      result:=race_subject(p_topic,p_partition,p_expected,p_next,p_frames,p_relaxed,p_allow_finish,p_bulk_usage);
      if target then insert into race_calls values(actor,result); end if;
      return result;
    end $$`,
  );
}

export async function openRecordRace(url, order) {
  const pool = new pg.Pool({ connectionString: paths(url).write });
  const c = await pool.connect();
  const waiting = Promise.withResolvers(),
    bootstrap = Promise.withResolvers();
  const dispatchers = [],
    requests = [],
    replies = [];
  const server = createServer((req, res) => {
    requests.push(req.url);
    res.writeHead(200).end("ok");
  });
  let holdingBootstrap = false,
    headAtRecovery,
    targetOffset,
    oldError;
  const unlock = (key) => c.query("select pg_advisory_unlock($1)", [gate[key]]);
  const blocked = (actor, key) =>
    wait(
      actor + " blocked inside PG",
      async () =>
        (
          await c.query(
            "select from pg_locks l join pg_stat_activity a using(pid) where a.application_name=$1 and l.locktype='advisory' and not l.granted and l.objid=$2",
            [actor, gate[key]],
          )
        ).rowCount,
    );
  const finished = (actor) =>
    wait(
      actor + " committed the target statement",
      async () => (await c.query("select outcome from race_calls where actor=$1", [actor])).rows[0],
    );
  async function release() {
    bootstrap.resolve();
    c.release(true);
    await pool.end();
    await Promise.allSettled(dispatchers.map((d) => d.close()));
    if (server.listening) await new Promise((resolve) => server.close(resolve));
  }
  try {
    assert.equal(
      (
        await c.query(
          "select to_regclass('pma_segments.accepted_fact_projection_offsets') as retired",
        )
      ).rows[0].retired,
      null,
    );
    await new Promise((resolve, reject) =>
      server.once("error", reject).listen(0, "127.0.0.1", resolve),
    );
  } catch (error) {
    await release();
    throw error;
  }
  function observe(rt, id) {
    // A failed statement rolls back its audit row as well. Observe its original
    // driver rejection without catching or changing the transaction outcome.
    if (order === "after-seal" && id === "projector-a")
      rt.store.pool.on("connect", (client) => {
        const query = client.query.bind(client);
        client.query = (stmt, ...args) => {
          if (
            typeof stmt === "string" &&
            stmt.includes("project_ready(") &&
            args[0]?.[1] === partition &&
            Number(args[0]?.[3]) === targetOffset + 1
          )
            return query(stmt, ...args).catch((err) => {
              oldError = { code: err.code, message: err.message };
              throw err;
            });
          return query(stmt, ...args);
        };
      });
    const recover = rt.replayOffsets.bind(rt);
    rt.replayOffsets = async (bounds) => {
      if (id === "projector-b" && holdingBootstrap) {
        waiting.resolve();
        await bootstrap.promise;
      }
      const starts = await recover(bounds);
      if (id === "projector-b" && bounds.some((b) => b.partition === partition))
        headAtRecovery ??= Number(rt.projection.view.next.get(partition));
      return starts;
    };
    const executor = new ControlToolDispatcher({
      database: rt.store.db,
      partitions: rt.partitions,
      admittedHostTools: true,
      ownsPartition: (p) => rt.consumer?.ownsPartition(p) === true,
      execute: async (cmd, _current, signal) => {
        const response = await fetch(
          "http://127.0.0.1:" + server.address().port + "/" + cmd.operationId,
          { method: "POST", signal },
        );
        return { result: { content: [{ type: "text", text: await response.text() }] } };
      },
      publish: async (_topic, reply) => {
        replies.push(reply.operationId);
      },
    });
    dispatchers.push(executor);
    rt.hostTools = executor;
  }
  async function run({ a, member, producer, jobs, admin, topic, claimAfter }) {
    const scope = jobs.find((j) => kafkaProducerLane(j.scope.sessionId, 4) === partition).scope;
    const input = await a.rt.inputs.selectAt(scope, "start");
    assert(input);
    const { commits } = await captureNativeUsage(input.id, 1);
    const presentation = new FamilyPresentation();
    presentation.bind(1, scope);
    const init = presentation.prepare(commits[0]);
    assert.equal(init.display.length, 0);
    init.confirmed();
    const last = commits.at(-1);
    const nextSource = async () =>
      Number((await admin.fetchTopicOffsets(topic)).find((p) => p.partition === partition).offset);
    let toolOffset;
    const answer = last.writes.find(
      (w) => w.type === "entry" && w.value.kind === "pi.assistant",
    ).value;
    const operationId = randomUUID(),
      replyTopic = toolReplyTopic(randomUUID());
    const send = (f) =>
      producer.append(partition, {
        factId: f.factId,
        sessionId: scope.sessionId,
        value: encodeWorkspaceFact(f),
      });
    const publish = async (commit) => {
      const task = commit.writes.find(
        (w) =>
          w.type === "task" &&
          w.value.kind === "pi.tool" &&
          w.value.state.checkpoint?.phase === "execute",
      );
      if (task) toolOffset = await nextSource();
      const tools = task
        ? [
            {
              scope,
              target: "control",
              taskId: task.value.id,
              conversationId: 1,
              toolName: "inspect",
              contextAnchor: null,
              operationId,
              replyTopic,
              implementation: { releaseId: "inspect-1", generation: 1, replay: "never" },
            },
          ]
        : [];
      const batch = presentation.prepare(commit);
      await send({
        kind: "durable_commit",
        scope,
        commit,
        origins: [],
        tools,
        display: batch.display,
        cancellations: [],
        factId: randomUUID(),
        occurredAt: new Date().toISOString(),
      });
      batch.confirmed();
      if (task) await wait("first execution and reply", () => replies.includes(operationId));
    };
    for (const commit of commits.slice(1, -1)) await publish(commit);
    const offset = await nextSource();
    targetOffset = offset;
    await wait("original owner processed prefix", () =>
      a.counts.has(partition + "/" + (offset - 1)),
    );
    await gateTarget(c, offset);
    await c.query("select pg_advisory_lock($1), pg_advisory_lock($2)", [gate.a, gate.b]);
    holdingBootstrap = order === "before-read";
    await publish(last);
    await blocked("projector-a", "a");
    const incoming = member("projector-b");
    incoming.catch(() => {});
    if (holdingBootstrap) {
      await Promise.race([
        waiting.promise,
        delay(30000, undefined, { ref: false }).then(() => {
          throw Error("B did not enter recovery");
        }),
      ]);
      await unlock("a");
      await finished("projector-a");
      holdingBootstrap = false;
      bootstrap.resolve();
    }
    const b = await incoming;
    if (order === "before-read") await unlock("b");
    else {
      await blocked("projector-b", "b");
      assert(!(await b.rt.sealBounds()).partitions.some((p) => p.partition === partition));
      const first = order === "after-read" ? "a" : "b",
        second = first === "a" ? "b" : "a";
      await unlock(first);
      await finished("projector-" + first);
      if (order !== "after-seal") {
        await unlock(second);
        await finished("projector-" + second);
      }
    }
    await wait("replacement replayed target", () => b.counts.has(partition + "/" + offset));
    const terminal = {
      kind: "work_finished",
      scope,
      agentId: "root",
      factId: randomUUID(),
      occurredAt: new Date().toISOString(),
      nativeSequence: last.seq,
      baseSequence: presentation.sequences.get(scope.sessionId),
      terminal: { type: "turn.completed", payload: { stopReason: "stop" } },
    };
    await send(terminal);
    await send(terminal);
    await wait("replacement processed duplicate terminal", () =>
      b.counts.has(partition + "/" + (offset + 2)),
    );
    if (order === "after-seal") {
      await unlock("a");
      await wait(
        "original SQL returned after closure",
        async () =>
          oldError || (await c.query("select from race_calls where actor='projector-a'")).rowCount,
      );
    }
    assert.equal(
      oldError,
      undefined,
      "The retired Turn display mutation must not reject a duplicate answer",
    );
    assert(b.counts.get(partition + "/" + toolOffset) >= 1);
    const rows = (
      await c.query(
        "select content::jsonb as body,entry_id,source_offset,display_through from messages where run_id=$1 and role='assistant' and source_offset=$2",
        [scope.runId, offset],
      )
    ).rows;
    assert.equal(rows.length, 1);
    assert.deepEqual(rows[0].body, answer);
    assert.equal(Number(rows[0].entry_id), answer.id);
    assert.equal(Number(rows[0].display_through), terminal.baseSequence);
    const {
      rows: [coverage],
    } = await c.query(
      `select m.display_through as sealed,
      (m.content::jsonb->>'nativeSequence')::bigint as cutoff from messages m where m.run_id=$1 and m.sealed_writer_id=$2`,
      [scope.runId, scope.writerId],
    );
    assert.deepEqual(coverage, {
      sealed: String(terminal.baseSequence + 1),
      cutoff: String(last.seq),
    });
    assert.deepEqual(requests, ["/" + operationId]);
    await wait(
      "independent control observed effective seal",
      async () =>
        (await c.query("select 1 from turns where id=$1 and state='completed'", [scope.runId]))
          .rowCount,
    );
    const seal = (
      await c.query(
        `select state,(select count(*)::int from messages where run_id=t.id and role='pma.writer-seal') as seals from turns t where t.id=$1`,
        [scope.runId],
      )
    ).rows[0];
    assert.deepEqual(seal, { state: "completed", seals: 1 });
    assert.equal(b.reader.ownsPartition(partition), true);
    assert.equal(a.reader.ownsPartition(partition), false);
    const proof = (await b.rt.sealBounds()).partitions.find((p) => p.partition === partition);
    assert.equal(proof.throughSealOffset, String(offset + 1));
    assert(!(await a.rt.sealBounds()).partitions.some((p) => p.partition === partition));
    const calls = (await c.query("select actor,outcome from race_calls order by actor")).rows;
    const changes = (
      await c.query("select actor,phase,operation from race_changes order by actor,phase,operation")
    ).rows;
    assert.equal(
      calls.filter((q) => q.actor === "projector-b").length,
      order === "before-read" ? 0 : 1,
    );
    const inserts = changes.filter((row) => row.phase === "AFTER" && row.operation === "INSERT");
    assert.deepEqual(
      inserts.map((x) => x.actor),
      [["replacement-first", "after-seal"].includes(order) ? "projector-b" : "projector-a"],
    );
    assert.equal(
      changes.filter((row) => row.phase === "AFTER" && row.operation === "UPDATE").length,
      order !== "before-read" && !oldError ? 1 : 0,
    );
    assert(order === "before-read" ? headAtRecovery === offset + 1 : headAtRecovery <= offset);
    if (order === "after-seal") {
      // Both source records are accounted for while Kafka still retains them.
      // Advance only this disposable partition's low watermark, then cold-start
      // with no further publications. This models the result of time rotation.
      const next = offset + 3;
      assert.equal(
        Number(
          (await c.query("select retained_projection_next($1,$2) n", [topic, partition])).rows[0].n,
        ),
        next - 1,
      );
      if (b.rt.draftLog)
        await wait(
          "duplicate suffix committed to the shared changelog",
          async () =>
            (await b.rt.sealBounds()).partitions.find((p) => p.partition === partition)
              ?.draftThrough === String(next - 1),
        );
      await a.reader.close();
      await b.reader.close();
      await admin.deleteTopicRecords({ topic, partitions: [{ partition, offset: String(next) }] });
      await wait("rotated duplicate boundary", async () => {
        const p = (await admin.fetchTopicOffsets(topic)).find((o) => o.partition === partition);
        return Number(p.low) === next && Number(p.high) === next;
      });
      const cold = await member("projector-c");
      await cold.reader.waitForPartition(partition, 45000);
      assert.equal(cold.rt.projection.view.next.get(partition), BigInt(next));
      const later = await claimAfter(scope.sessionId);
      await c.query("update session_leases set valid_until=clock_timestamp() where lease_id=$1", [
        later.writerId,
      ]);
      const fault = (await cold.rt.leases.expired()).find(
        (s) => s.scope.writerId === later.writerId,
      );
      assert(fault);
      await send(fault);
      await cold.reader.waitForPartition(partition, 30000, BigInt(next));
      const proof = await cold.rt.sealBounds();
      const bound = proof.partitions.find((p) => p.partition === partition);
      assert.equal(bound.throughSealOffset, String(next));
      assert.equal(bound.replayFrom, String(next));
      if (cold.rt.draftLog) {
        assert.equal(bound.certifiedFrom, String(offset + 2));
        await wait(
          "range observer settled beyond the expired duplicate",
          async () =>
            (
              await c.query(
                "select through_offset from control_seal_positions where topic=$1 and partition=$2",
                [topic, partition],
              )
            ).rows[0]?.through_offset === String(next),
        );
        assert(
          (
            await c.query("select released_at from session_leases where lease_id=$1", [
              later.writerId,
            ])
          ).rows[0].released_at,
        );
      } else {
        await assert.rejects(
          c.query("select settle_session_seals($1,$2,$3,$4,$5,64)", [
            topic,
            partition,
            bound.replayFrom,
            bound.throughSealOffset,
            proof.databaseStart,
          ]),
          /Uncertified control seal prefix/,
        );
        assert.equal(
          (
            await c.query(
              "select through_offset from control_seal_positions where topic=$1 and partition=$2",
              [topic, partition],
            )
          ).rows[0].through_offset,
          String(offset + 1),
        );
        assert.equal(
          (
            await c.query("select released_at from session_leases where lease_id=$1", [
              later.writerId,
            ])
          ).rows[0].released_at,
          null,
        );
      }

      console.log(
        JSON.stringify({
          scenario: "retired-duplicate-suffix",
          effectiveSeal: offset + 1,
          duplicate: offset + 2,
          pgNext: next - 1,
          kafkaLow: next,
          coldReady: true,
          nextFault: next,
          controlAwaitingPrefix: !cold.rt.draftLog,
        }),
      );
    }
    console.log(
      JSON.stringify({
        order,
        position: "retained source",
        offset,
        headAtRecovery,
        calls,
        changes,
        oldError,
        readByB: b.counts.get(partition + "/" + offset),
        identicalAnswers: rows.length,
        httpCalls: requests.length,
        ...seal,
      }),
    );
  }
  return { observe, run, release };
}
