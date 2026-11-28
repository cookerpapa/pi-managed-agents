// Fault injection for the disposable #52 serving check. The two database arms
// use the installed projector function and native Kafka commits from real Pi.
import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import kafkaNative from "@confluentinc/kafka-javascript";
import { movingStarts } from "./moving-checkpoint.mjs";
import { kafkaProducerLane } from "@pi-cloud/runtime-core/kafka-accepted-fact";

const gate = 520379;
const functionType = "(text,integer,bigint,bigint,jsonb,boolean,boolean,boolean)";
function replaceOnce(text, search, replacement) {
  assert.equal(text.split(search).length, 2, "Unexpected installed projection SQL");
  return text.replace(search, replacement);
}

async function installProbe(client, derived, epochGuard = false) {
  await client.query("set search_path=pma_segments,public");
  const sql = (
    await client.query("select pg_get_functiondef($1::regprocedure) as ddl", [
      "pma_segments.project_ready" + functionType,
    ])
  ).rows[0].ddl;
  let body = replaceOnce(
    sql,
    "FUNCTION pma_segments.project_ready(",
    "FUNCTION pma_segments.cursor_check_body(",
  );
  const guard = `select next_offset into strict saved from accepted_fact_projection_offsets
       where topic=p_topic and partition=p_partition for update;
      if p_next<=saved then return 'covered'; end if;
      if saved<>p_expected then raise exception 'Partition owner or prefix changed' using errcode='40001'; end if;`;
  if (derived) {
    body = replaceOnce(body, guard, "");
    const advance =
      "update accepted_fact_projection_offsets set next_offset=p_next where topic=p_topic and partition=p_partition;";
    assert.equal(body.split(advance).length, 3);
    body = body.replaceAll(advance, "");
    assert(!body.includes("accepted_fact_projection_offsets"));
  }
  body = replaceOnce(
    body,
    "for frame in select value from jsonb_array_elements(p_frames) loop",
    `for frame in select value from jsonb_array_elements(p_frames) loop
    perform set_config('cursor_check.source_offset',frame->>'offset',true);
    perform set_config('cursor_check.partition',p_partition::text,true);
    perform set_config('cursor_check.topic',p_topic,true);`,
  );
  await client.query(`alter table messages add column probe_topic text, add column probe_partition int, add column probe_offset bigint;
    alter table messages alter probe_topic set default nullif(current_setting('cursor_check.topic',true),''),
      alter probe_partition set default nullif(current_setting('cursor_check.partition',true),'')::int,
      alter probe_offset set default nullif(current_setting('cursor_check.source_offset',true),'')::bigint;
    create index cursor_check_source on messages(probe_topic,probe_partition,probe_offset desc) where probe_offset is not null;
    create table cursor_check_gate(session_id uuid primary key);
    create sequence cursor_check_once;
    create sequence cursor_check_old_seq minvalue 0 start 0;
    create sequence cursor_check_old_offset minvalue 0 start 0;
    create table cursor_check_result(outcome text);
    create view cursor_check_head as
      select i.topic,p as partition,greatest(coalesce((select max(m.probe_offset) from messages m
        where m.probe_topic=i.topic and m.probe_partition=p),-1),
        coalesce((select max(t.output_seal_offset) from turns t where t.output_first_topic=i.topic
          and t.output_first_partition=p),-1))+1 as next_offset
      from installation i cross join lateral generate_series(0,i.partitions-1) p`);
  if (derived) {
    // Bootstrap and boundary callbacks in the current image address this name.
    // They see only offsets derived from retained data; there is no cursor table.
    await client.query(`drop table accepted_fact_projection_offsets;
      create view accepted_fact_projection_offsets as select * from cursor_check_head;
      create function cursor_check_noop() returns trigger language plpgsql as $$begin return new; end$$;
      create trigger cursor_check_noop instead of insert or update on accepted_fact_projection_offsets
        for each row execute function cursor_check_noop()`);
  }
  if (epochGuard) {
    assert(derived);
    // A fixed pair of identities for this experiment. The new consumer can
    // execute SQL only after Kafka has reassigned the test partition to it.
    await client.query(`create table cursor_check_epoch(partition int primary key, owner text not null);
      insert into cursor_check_epoch select p,'cursor-old' from installation i cross join lateral generate_series(0,i.partitions-1) p`);
    const start = "for frame in select value from jsonb_array_elements(p_frames) loop";
    body = replaceOnce(
      body,
      start,
      `if current_setting('application_name')='cursor-new' and exists (
          select from cursor_check_epoch where partition=p_partition and owner='cursor-old') then
          perform pg_advisory_xact_lock(520380,p_partition);
          update cursor_check_epoch set owner='cursor-new' where partition=p_partition and owner='cursor-old';
        else
          perform pg_advisory_xact_lock_shared(520380,p_partition);
        end if;
        if not exists(select from cursor_check_epoch where partition=p_partition and owner=current_setting('application_name')) then
          return 'obsolete'; end if;
        ` + start,
    );
  }
  await client.query(body);
  const signature = sql.slice(0, sql.indexOf("RETURNS text"));
  await client.query(
    signature +
      `RETURNS text LANGUAGE plpgsql AS $probe$
    declare snap jsonb; waiting boolean:=false; result text;
    begin
      select f into snap from jsonb_array_elements(p_frames) with ordinality a(f,n)
        join turns t on t.id=(f#>>'{snapshot,run}')::uuid
        join cursor_check_gate g on g.session_id=t.session_id
        where exists(select from jsonb_array_elements(f->'ops') op cross join lateral
          jsonb_array_elements(case when op->>'kind'='message' then (op#>>'{args,4}')::jsonb else '[]'::jsonb end) m
          where m->>'role'='assistant') order by n desc limit 1;
      if found then
        waiting:=nextval('cursor_check_once')=1;
        if waiting then
          perform setval('cursor_check_old_seq',(snap#>>'{snapshot,state,seq}')::bigint);
          perform setval('cursor_check_old_offset',(snap->>'offset')::bigint);
          perform pg_advisory_xact_lock(${gate});
        end if;
      end if;
      if waiting then
        begin
          result:=cursor_check_body(p_topic,p_partition,p_expected,p_next,p_frames,p_relaxed,p_allow_finish,p_bulk_usage);
        exception when others then result:='rejected/'||SQLSTATE||'/'||SQLERRM; end;
      else
        result:=cursor_check_body(p_topic,p_partition,p_expected,p_next,p_frames,p_relaxed,p_allow_finish,p_bulk_usage);
      end if;
      if waiting then insert into cursor_check_result values(result); end if;
      return result;
    end $probe$`,
  );
}

export async function installDerivedRecoveryCheck(pool) {
  const c = await pool.connect();
  try {
    await installProbe(c, true);
  } finally {
    await c.query("reset search_path");
    c.release();
  }
}

export async function checkCursorOwner({
  pool,
  api,
  session,
  fake,
  tool,
  remoteCalls,
  startWorker,
  pause,
  resume,
  startReplacement,
  until,
  derived,
  epochGuard,
}) {
  const c = await pool.connect();
  let held = false;
  const paused = [];
  try {
    await installProbe(c, derived, epochGuard);
    await c.query("insert into cursor_check_gate values($1)", [session]);
    await c.query("select pg_advisory_lock($1)", [gate]);
    held = true;
    await startWorker(0);
    await api.acceptTurn(
      session,
      fake.prompt("owner_race", { kind: "mcp", rounds: 8, toolName: tool, firstByteMs: 650 }),
      "turn:" + randomUUID(),
    );
    const oldBackend = await until(
      "old SQL already in PG, before its first owner update",
      async () => {
        return (
          await c.query(
            "select pid from pg_stat_activity where pg_backend_pid()=any(pg_blocking_pids(pid)) and query like '%project_ready%' limit 1",
          )
        ).rows[0]?.pid;
      },
    );
    const old = (
      await c.query(
        "select s.last_value as seq,o.last_value as offset from cursor_check_old_seq s,cursor_check_old_offset o",
      )
    ).rows[0];
    const oldProjector = await pause("projector");
    paused.push(oldProjector);
    await startReplacement();
    const head = async () =>
      (
        await c.query(
          "select state,lease_id,projection_first,projection_state->>'seq' as seq from turns where session_id=$1 order by mailbox_position desc limit 1",
          [session],
        )
      ).rows[0];
    const newer = await until(
      "new real Kafka owner advanced the same live Turn",
      async () => {
        const value = await head();
        return value?.state === "running" && Number(value.seq) > Number(old.seq) && value;
      },
      60000,
    );
    await until("second MCP call admitted by replacement", () => remoteCalls() === 2, 20000);
    const consistent = await head();
    assert.equal(consistent.lease_id, newer.lease_id);
    await c.query("select pg_advisory_unlock($1)", [gate]);
    held = false;
    const outcome = await until(
      "old transaction completed",
      async () => (await c.query("select outcome from cursor_check_result")).rows[0]?.outcome,
      15000,
    );
    const after = await head();
    const unsafe = derived && !epochGuard;
    assert.equal(after.lease_id, consistent.lease_id);
    assert.equal(Number(after.seq) < Number(consistent.seq), unsafe);
    assert.equal(outcome, unsafe ? "applied" : epochGuard ? "obsolete" : "covered");
    assert.equal(after.seq, unsafe ? old.seq : consistent.seq);
    assert.equal(remoteCalls(), 2);
    console.log(
      JSON.stringify({
        check: "inflight PG statement across real Kafka reassignment",
        derived,
        epochGuard,
        mcpCalls: remoteCalls(),
        oldBackend,
        oldOffset: old.offset,
        oldSeq: old.seq,
        newSeq: consistent.seq,
        afterSeq: after.seq,
        newFirst: consistent.projection_first,
        afterFirst: after.projection_first,
        outcome,
      }),
    );
  } finally {
    if (held) await c.query("select pg_advisory_unlock($1)", [gate]);
    for (const name of paused.reverse()) await resume(name);
    await c.query("reset search_path");
    c.release();
  }
}

async function readRetained(brokers, topic, partition, from, to) {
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
        if (offset >= from && offset < to) records.push({ offset, bytes: value.length });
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
    await installProbe(c, true);
    const pos = async () =>
      Number(
        (await c.query("select next_offset from cursor_check_head where partition=$1", [partition]))
          .rows[0].next_offset,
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
    const anchor = String(
      (
        await c.query(
          "select entry_id from messages where run_id=$1 and role='assistant' order by commit_seq desc limit 1",
          [first],
        )
      ).rows[0].entry_id,
    );
    const fork = (
      await api.forkConversation(other, first, anchor, undefined, "fork:" + randomUUID())
    ).session.sessionId;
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
    await api.deleteConversation(other);
    await api.deleteConversation(other);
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
    const before = await bounds();
    const cut = Number(before.high) - 3;
    assert(cut > afterGc);
    await admin.deleteTopicRecords({ topic, partitions: [{ partition, offset: String(cut) }] });
    const retained = await until("broker low watermark advanced", async () => {
      const b = await bounds();
      return Number(b.low) === cut && b;
    });
    const [[, , currentStart]] = await movingStarts(
      c,
      topic,
      [{ partition, low: BigInt(retained.low), high: BigInt(retained.high) }],
      true,
    );
    assert(
      currentStart instanceof Error,
      "An expired derived position must not silently skip an unexplained gap",
    );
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
    // The caller knows this prefix was projected and then collected. A real
    // bootstrap must independently establish that before clamping to Kafka low.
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
        currentBootstrap: currentStart.message,
        reread: records.length,
        bytes: records.reduce((n, r) => n + r.bytes, 0),
      }),
    );
  } finally {
    await c.query("reset search_path");
    c.release();
  }
}
