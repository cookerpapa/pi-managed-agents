import { randomUUID } from "node:crypto";
import { DatabaseSync } from "node:sqlite";
import { SQLITE_MIGRATIONS } from "@earendil-works/pi-durable/storage/sqlite";
import { Kysely, PostgresDialect } from "kysely";
import pg from "pg";
import { afterAll, beforeAll, expect, it } from "vitest";
import { agentVersion } from "../../experiments/minimal-session-storage/agent-configuration.mjs";
import { SegmentHistoryReader } from "../../experiments/minimal-session-storage/segment-history-reader.mjs";
import { workspaceHandoffStore } from "../../../packages/sandbox-control/src/workspace-handoff-store.ts";
import { testKafka } from "../../lib/test-kafka.mjs";
import { testPostgres } from "../../lib/test-postgres.mjs";
import { openStore, paths } from "./config.mjs";
import { migrate } from "./migrate.mjs";
import { ObservedToolDeliveries } from "./observed-tool-delivery.mjs";

import { visiblePresentationSource } from "../../../packages/control-plane/src/visible-message-page.ts";
import { kafkaProducerLane } from "@pi-cloud/protocol";

let fixture, kafka, admin, projector;
const topic = "pma.segment.batch-" + randomUUID().slice(0, 8);

beforeAll(async () => {
  const results = await Promise.allSettled([testPostgres({}), testKafka()]);
  [fixture, kafka] = results.map((result) => result.value);
  for (const result of results) if (result.status === "rejected") throw result.reason;
  const config = {
    url: fixture.url,
    ...paths(fixture.url),
    topic,
    partitions: 4,
    brokers: kafka.brokers,
  };
  await migrate(config);
  admin = new pg.Pool({ connectionString: config.write });
  projector = await openStore(config, { historyProjection: true });
}, 120_000);

afterAll(async () => {
  await Promise.all([projector?.end(), admin?.end()]);
  await Promise.all([fixture?.close(), kafka?.close()]);
}, 30_000);

async function flow(tenant = randomUUID()) {
  const id = randomUUID();
  await admin.query("insert into flows(tenant_id,flow_id) values($1,$2)", [tenant, id]);
  return [tenant, id];
}

function entry(id, text, ordinal = 0) {
  return { id, conversation: 1, role: "assistant", content: JSON.stringify({ text }), ordinal };
}

function append(target, seq, entries, manualTask) {
  return { kind: "message", args: [...target, seq, JSON.stringify(entries)], manualTask };
}

function frame(offset, ...ops) {
  return { offset, generation: 7, ops };
}

async function project(...frames) {
  const { rows } = await projector.query("select * from project_flow_frames($1,0,$2::jsonb)", [
    topic,
    JSON.stringify(frames),
  ]);
  return rows[0];
}

async function history([tenant, id]) {
  const { rows } = await admin.query(
    "select source_offset::text as offset, commit_seq::text as seq, ordinal, role from messages where tenant_id=$1 and flow_id=$2 order by source_offset,ordinal",
    [tenant, id],
  );
  return rows;
}

it("installs the Pi Durable task columns and index keys in PostgreSQL", async () => {
  const sqlite = new DatabaseSync(":memory:");
  try {
    for (const migration of SQLITE_MIGRATIONS)
      for (const statement of migration.statements) sqlite.exec(statement);
    const columns = sqlite.prepare("pragma table_info('tasks')").all();
    const indexes = sqlite
      .prepare("pragma index_list('tasks')")
      .all()
      .map(({ name }) => ({
        name,
        columns: sqlite
          .prepare("select name from pragma_index_info(?) order by seqno")
          .all(name)
          .map((r) => r.name),
      }));
    const postgres = await admin.query(`select column_name, data_type, is_nullable
      from information_schema.columns where table_schema='pma_segments' and table_name='tasks'
      order by ordinal_position`);
    expect(postgres.rows.map((r) => r.column_name)).toEqual(columns.map((r) => r.name));
    expect(postgres.rows.map((r) => r.data_type)).toEqual([
      "bigint",
      "bigint",
      "text",
      "text",
      "integer",
      "integer",
      "text",
    ]);
    expect(postgres.rows.every((r) => r.is_nullable === "NO")).toBe(true);
    const actualIndexes = await admin.query(`select index_class.relname as name,
      array_agg(a.attname::text order by k.position) as columns
      from pg_index i join pg_class index_class on index_class.oid=i.indexrelid
      cross join lateral unnest(i.indkey) with ordinality k(attnum,position)
      join pg_attribute a on a.attrelid=i.indrelid and a.attnum=k.attnum
      where i.indrelid='tasks'::regclass and not i.indisprimary
      group by index_class.relname`);
    const byName = (a, b) => a.name.localeCompare(b.name);
    expect(actualIndexes.rows.sort(byName)).toEqual(indexes.sort(byName));
    expect(
      (
        await admin.query(
          "select pg_get_constraintdef(oid) as definition from pg_constraint where conrelid='tasks'::regclass and contype='p'",
        )
      ).rows,
    ).toEqual([{ definition: "PRIMARY KEY (id)" }]);
    await expect(
      admin.query("insert into tasks values(1,1,'pi.tool','waiting',0,0,'not JSON')"),
    ).rejects.toMatchObject({ code: "23514" });
    expect((await admin.query("select from tasks")).rowCount).toBe(0);
  } finally {
    sqlite.close();
  }
});

it("retains source positions and ordered idempotence across several appends", async () => {
  const a = await flow(),
    b = await flow();
  const first = entry(10, "First");
  const frames = [
    frame(10, append(a, 1, [first, entry(11, "Second", 1)])),
    frame(11, append(b, 1, [entry(10, "Another tenant")])),
    frame(12, append(a, 2, [entry(12, "Third")])),
    frame(13, append(a, 1, [first])),
  ];
  expect(await project(...frames)).toEqual({ outcome: "applied", mode: "off" });
  expect(await project(...frames)).toEqual({ outcome: "applied", mode: "off" });
  expect(await history(a)).toEqual([
    { offset: "10", seq: "1", ordinal: 0, role: "assistant" },
    { offset: "10", seq: "1", ordinal: 1, role: "assistant" },
    { offset: "12", seq: "2", ordinal: 0, role: "assistant" },
  ]);
  expect(await history(b)).toEqual([{ offset: "11", seq: "1", ordinal: 0, role: "assistant" }]);
});

it("persists the accepted generation on every row in a frame and preserves the original position on replay", async () => {
  const target = await flow();
  const [tenant, flowId] = target;
  const read = () =>
    admin.query(
      "select source_generation::int as generation from messages where tenant_id=$1 and flow_id=$2 order by source_offset,ordinal",
      target,
    );
  const messages = append(target, 1, [entry(10, "First"), entry(11, "Second", 1)]);
  const catalog = {
    kind: "catalog-selection",
    args: [tenant, flowId, { generation: 1 }],
  };
  await project(
    { ...frame(14, messages), generation: 3 },
    { ...frame(15, catalog), generation: 4 },
  );
  await project({ ...frame(16, messages), generation: 4 });
  expect((await read()).rows).toEqual([{ generation: 3 }, { generation: 3 }, { generation: 4 }]);
  await expect(
    project({ ...frame(17, append(target, 2, [entry(12, "Missing")])), generation: null }),
  ).rejects.toMatchObject({ code: "23502" });
  expect((await read()).rowCount).toBe(3);
});

it("stores message metadata with the original native text and replaces the message triggers", async () => {
  const a = await flow();
  const [tenant, flowId] = a;
  const session = randomUUID(),
    turn = randomUUID(),
    input = randomUUID(),
    asset = randomUUID();
  await admin.query(
    "insert into sessions(tenant_id,id,flow_id,family_id,agent_name,desired_model) values($1,$2,$3,$2,'root','{}')",
    [tenant, session, flowId],
  );
  await admin.query(
    "insert into turns(id,tenant_id,flow_id,mailbox_position,state) values($1,$2,$3,1,'queued')",
    [turn, tenant, flowId],
  );
  const opening = { initial: true, position: 1, acceptedAt: "2026-12-08T00:00:00Z" };
  await admin.query(
    `insert into user_or_agent_messages(tenant_id,session_id,id,sender_id,source,mode,request_key,body,
      fingerprint,turn_id,state,starts_turn,opening_display)
      values($1,$2,$3::uuid,$1,'user','input',$3::uuid::text,'original','fixture',$4,'sending',true,$5)`,
    [tenant, session, input, turn, opening],
  );
  const payload = JSON.stringify({
    id: 10,
    kind: "pi.user",
    model: [{ role: "user", content: "native\u0000\ud800" }],
  });
  const refs = { [asset]: { id: asset, mimeType: "image/png" } };
  const adopted = { ...entry(10, ""), role: "user", input, content: payload, refs };
  await project(frame(130, append(a, 1, [adopted])));
  const read = () =>
    admin
      .query(
        "select message_history_body(content) as body,message_history_metadata(content) as metadata from messages where tenant_id=$1 and flow_id=$2 and commit_seq=1",
        a,
      )
      .then((result) => result.rows[0]);
  const expected = {
    body: payload,
    metadata: {
      inputId: input,
      inputDisplay: { ...opening, source: "user", text: "original" },
    },
  };
  expect(await read()).toEqual(expected);
  await admin.query("update user_or_agent_messages set state='placed',native_id=10 where id=$1", [
    input,
  ]);
  await project(frame(131, append(a, 1, [adopted])));
  expect(await read()).toEqual(expected);
  await project(frame(132, append(a, 2, [{ ...adopted, id: 11 }])));
  expect(
    (
      await admin.query(
        "select count(*)::int as n from messages where tenant_id=$1 and flow_id=$2",
        a,
      )
    ).rows[0].n,
  ).toBe(2);
  const attachmentPositions = async () =>
    (
      await admin.query(
        "select attachment_id,commit_seq::int as seq from flow_attachment_positions where tenant_id=$1 and flow_id=$2 order by commit_seq",
        a,
      )
    ).rows;
  expect(await attachmentPositions()).toEqual([
    { attachment_id: asset, seq: 1 },
    { attachment_id: asset, seq: 2 },
  ]);
  await admin.query("delete from messages where tenant_id=$1 and flow_id=$2 and commit_seq=1", a);
  expect(await attachmentPositions()).toEqual([{ attachment_id: asset, seq: 2 }]);
  expect(
    (
      await admin.query(
        `select tgname from pg_trigger where tgrelid='messages'::regclass and not tgisinternal`,
      )
    ).rowCount,
  ).toBe(0);
  expect(
    (
      await admin.query(`select from pg_attribute where attrelid='messages'::regclass and not attisdropped
    and attname in ('navigation_caption','input_display','source_input_id','attachment_refs')`)
    ).rowCount,
  ).toBe(0);
});

it("takes the presentation boundary from visible source facts and skips quiet native commits", async () => {
  const target = await flow();
  let session = randomUUID();
  while (kafkaProducerLane(session, 4) !== 0) session = randomUUID();
  await project(
    frame(140, append(target, 1, [entry(10, "visible")])),
    frame(
      142,
      append(target, 2, [
        { conversation: 1, role: "pi.native", ordinal: -1, content: '{"writes":[]}' },
      ]),
    ),
  );
  expect(
    await visiblePresentationSource(new SegmentHistoryReader(admin, true).db, ...target, session),
  ).toEqual({
    topic,
    partition: 0,
    offset: "140",
  });
});

it("observes two embedded tools in order and rejects conflicting replay without another PG row", async () => {
  const target = await flow(),
    session = { tenantId: target[0], sessionId: randomUUID() };
  const owner = { sourceId: randomUUID(), partition: 0, term: "1" };
  const scope = { ...session, turnId: randomUUID(), writerId: randomUUID(), fencingToken: 7 };
  const writes = [],
    intents = [];
  for (const ordinal of [1, 3]) {
    const taskId = 20 + ordinal,
      operationId = randomUUID(),
      call = "call-" + ordinal;
    const reply = {
      topic: "pi-cloud.tool-replies.v4." + randomUUID(),
      partition: 0,
      offset: "0",
      deadlineAt: Date.now() + 10000,
      toolCallId: call,
      toolName: "bash",
    };
    writes.push({
      ordinal,
      write: {
        type: "task",
        value: {
          id: taskId,
          conversationId: 1,
          kind: "pi.tool",
          input: { assistant: 10, callId: call },
          state: {
            status: "running",
            checkpoint: { phase: "execute", arguments: { command: `command-${ordinal}\0` } },
          },
        },
      },
    });
    intents.push({
      ordinal,
      taskId,
      operationId,
      assistantEntry: 10,
      toolName: "bash",
      nativeCallId: call,
      conversationId: 1,
      sequence: 1,
      delivery: {
        kind: "workspace",
        scope,
        sourceId: owner.sourceId,
        reference: {
          taskId,
          operationId,
          conversationId: 1,
          action: "execute",
          reply,
          timeoutMs: 1000,
          maximumOutputBytes: 1024,
        },
      },
    });
  }
  const content = JSON.stringify({ writes });
  const native = (selected = intents) => ({
    conversation: 1,
    role: "pi.native",
    ordinal: -1,
    content,
    tool_intents: selected,
  });
  const commit = (offset, selected) =>
    project(frame(offset, append(target, 1, [native(selected)])));
  await commit(150);
  await commit(151);
  expect(await history(target)).toEqual([
    { offset: "150", seq: "1", ordinal: -1, role: "pi.native" },
  ]);
  const bound = { firstOffset: "150", throughOffset: "151" };
  const tools = new ObservedToolDeliveries(new SegmentHistoryReader(admin, true).db, topic);
  expect(await tools.discover(owner, bound, 10)).toEqual([{ ...session, first: "150" }]);
  const a = await tools.readNext(owner, session, undefined, bound);
  const b = await tools.readNext(owner, session, a, bound);
  expect([a.ordinal, b.ordinal]).toEqual([1, 3]);
  expect(b.command.operation.args.command).toBe("command-3\0");
  expect(b.command.operation.operationId).toBe(intents[1].operationId);
  expect(await tools.readNext(owner, session, b, bound)).toBeUndefined();
  const changed = [intents[0], { ...intents[1], operationId: randomUUID() }];
  await expect(commit(152, changed)).rejects.toMatchObject({ code: "PZ002" });

  const archived = await flow();
  const archive = (offset, value) => project(frame(offset, append(archived, 1, [native(value)])));
  await archive(
    153,
    intents.map(({ delivery, ...intent }) => intent),
  );
  await archive(154, intents);
  expect(await tools.discover(owner, { firstOffset: "153", throughOffset: "154" }, 10)).toEqual([]);
});

it("rolls back the entire projection when a later append conflicts", async () => {
  const a = await flow();
  await project(frame(20, append(a, 1, [entry(10, "Original")])));
  const setInbox = { kind: "inbox", args: [...a, 1, 5, 2, 0, []] };
  await expect(
    project(
      frame(21, append(a, 2, [entry(11, "Discard on conflict")])),
      frame(22, setInbox),
      frame(23, append(a, 1, [entry(10, "Conflicting replay")])),
    ),
  ).rejects.toMatchObject({ code: "PZ002" });
  expect(await history(a)).toEqual([{ offset: "20", seq: "1", ordinal: 0, role: "assistant" }]);
  const { rows } = await admin.query(
    "select native_inbox_id from flows where tenant_id=$1 and flow_id=$2",
    a,
  );
  expect(rows[0].native_inbox_id).toBeNull();
});

it("flushes pending history before checking a dependent compaction operation", async () => {
  const a = await flow();
  const compact = (role) => ({
    conversation: 1,
    compact_task_id: 7,
    role,
    content: "{}",
    ordinal: 0,
  });
  await project(
    frame(30, append(a, 1, [compact("pma.compact-submission")], 7)),
    frame(31, append(a, 2, [compact("pma.compact-task")])),
    frame(32, append(a, 3, [compact("pma.compact-submission")], 7)),
    frame(33, append(a, 4, [entry(20, "After compaction")])),
  );
  expect(await history(a)).toEqual([
    { offset: "31", seq: "2", ordinal: 0, role: "pma.compact-task" },
    { offset: "32", seq: "3", ordinal: 0, role: "pma.compact-submission" },
    { offset: "33", seq: "4", ordinal: 0, role: "assistant" },
  ]);
});

it("keeps compaction selection on the task without a standalone range record", async () => {
  const a = await flow();
  const checkpoint = { phase: "summarize", firstKept: 6, tail: 9 };
  const task = {
    role: "pma.compact-task",
    conversation: 1,
    compact_task_id: 7,
    content: JSON.stringify({ record: { state: { checkpoint } } }),
    ordinal: 0,
  };
  await project(frame(41, append(a, 1, [task])), frame(42, append(a, 2, [entry(10, "After")])));
  const {
    rows: [row],
  } = await projector.query(
    "select content::jsonb#>'{record,state,checkpoint}' as checkpoint from messages where tenant_id=$1 and flow_id=$2 and compact_task_id=7",
    a,
  );
  expect(row.checkpoint).toEqual(checkpoint);
  expect(
    (
      await projector.query(
        "select entry_id::int from message_entries where tenant_id=$1 and flow_id=$2",
        a,
      )
    ).rows,
  ).toEqual([{ entry_id: 10 }]);
  expect(
    (
      await admin.query(`select to_regclass('flow_compact_range') as "index",exists(
      select from pg_attribute where attrelid='messages'::regclass and attname='compact_range_task_id' and not attisdropped
    ) as column`)
    ).rows,
  ).toEqual([{ index: null, column: false }]);
  await expect(
    projector.query(
      `insert into messages(tenant_id,flow_id,commit_seq,ordinal,role,content,
        source_topic,source_partition,source_offset,source_generation)
        values($1,$2,3,0,'pma.compact-range','{}',$3,0,43,7)`,
      [...a, topic],
    ),
  ).rejects.toMatchObject({ code: "23514" });
});

it("replays the native retry checkpoint once and rejects conflicting payloads", async () => {
  const a = await flow();
  const retry = (until) => ({
    role: "pi.native",
    conversation: 1,
    content: JSON.stringify({
      writes: [
        {
          ordinal: 0,
          write: {
            type: "task",
            value: {
              id: 7,
              kind: "pi.generation",
              state: { status: "running", checkpoint: { phase: "retry", attempt: 1, until } },
            },
          },
        },
      ],
    }),
    ordinal: -1,
  });
  await project(frame(47, append(a, 1, [retry(2000)])));
  await project(frame(48, append(a, 1, [retry(2000)])));
  await expect(project(frame(49, append(a, 1, [retry(2100)])))).rejects.toMatchObject({
    code: "PZ002",
  });
  expect(await history(a)).toEqual([{ offset: "47", seq: "1", ordinal: -1, role: "pi.native" }]);
});

it("derives the next Pi object number at a seal from retained records after compaction", async () => {
  const a = await flow();
  const native = (write) => ({
    conversation: 1,
    ordinal: -1,
    role: "pi.native",
    content: JSON.stringify({ writes: [{ ordinal: 0, write }] }),
  });
  const summary = {
    ...entry(42, "Summary"),
    role: "pi.compaction",
    content: JSON.stringify({ id: 42, kind: "pi.compaction", head: 40 }),
  };
  const task = (id) => native({ type: "task", value: { id, input: { text: "x\u0000\uD800" } } });
  await project(
    frame(70, append(a, 1, [summary])),
    frame(71, append(a, 2, [task(45)])),
    frame(72, append(a, 3, [task(8)])),
    frame(73, append(a, 4, [native({ type: "document.create", record: { id: 55 } })])),
    frame(74, append(a, 5, [native({ type: "document.retire", id: 55 }), entry(60, "New entry")])),
  );
  const nextId = async (seq) =>
    (await projector.query("select segment_next_native_id($1,$2,$3)::int as id", [...a, seq]))
      .rows[0].id;
  expect(await nextId(1)).toBe(43);
  expect(await nextId(3)).toBe(46);
  expect(await nextId(4)).toBe(56);
  expect(await nextId(5)).toBe(61);
  expect(
    (
      await admin.query(`select from pg_attribute where attrelid='messages'::regclass
      and attname='native_max_id' and not attisdropped`)
    ).rowCount,
  ).toBe(0);
});

it("loads the latest visible context marker by role, including a Fork before a reset", async () => {
  const original = await flow();
  const fork = await flow(original[0]);
  const marker = (id, role, head) => ({
    ...entry(id, ""),
    role,
    content: JSON.stringify({
      id,
      kind: role,
      head,
      model: [{ role: "user", content: "x\u0000" }],
    }),
  });
  await project(
    frame(80, append(original, 1, [marker(42, "pi.compaction", 20)])),
    frame(81, append(original, 2, [entry(50, "ordinary")])),
    frame(82, append(original, 3, [marker(60, "pi.reset", 60)])),
  );
  await admin.query(
    `insert into flow_segments(tenant_id,destination_flow,segment_no,source_flow,first_entry,through_seq,
      through_position,through_ordinal,cut_topic,cut_partition,cut_offset)
      values($1,$3,1,$2,1,1,1,0,$4,0,80)`,
    [...original, fork[1], topic],
  );
  const history = new SegmentHistoryReader(admin, true);
  expect(await history.contextFloor(history.db, original[0], { flow_id: original[1] })).toBe(60);
  expect(await history.contextFloor(history.db, fork[0], { flow_id: fork[1] })).toBe(20);
});

it("recovers the world document from the latest creation and its own retirement", async () => {
  const a = await flow();
  const create = (id) => ({
    type: "document.create",
    record: { id, kind: "pi-cloud.runtime_world_state" },
  });
  const retire = (id) => ({ type: "document.retire", id });
  const native = (...writes) => ({
    conversation: 1,
    ordinal: -1,
    role: "pi.native",
    content: JSON.stringify({ writes: writes.map((write, ordinal) => ({ ordinal, write })) }),
  });
  await project(
    frame(90, append(a, 1, [native(create(5))])),
    frame(91, append(a, 2, [native(retire(4))])),
    frame(92, append(a, 3, [native(retire(5))])),
    frame(93, append(a, 4, [native(create(6), retire(6))])),
    frame(94, append(a, 5, [native(create(7))])),
  );
  const address = async (seq) =>
    (
      await projector.query("select id::int,commit_seq::int from native_world_at($1,$2,$3)", [
        ...a,
        seq,
      ])
    ).rows[0];
  expect(await address(0)).toBeUndefined();
  expect(await address(2)).toEqual({ id: 5, commit_seq: 1 });
  expect(await address(3)).toBeUndefined();
  expect(await address(4)).toBeUndefined();
  expect(await address(5)).toEqual({ id: 7, commit_seq: 5 });
  expect(
    (
      await admin.query(`select from pg_attribute where attrelid='messages'::regclass and not attisdropped
      and attname in ('context_head','native_max_id','native_world_change')`)
    ).rowCount,
  ).toBe(0);
});

it("registers late workspace bindings from the admitted Turn across a history cut", async () => {
  const [tenant, oldFlow] = await flow();
  const [, newFlow] = await flow(tenant);
  const [, otherFlow] = await flow(tenant);
  const session = randomUUID(),
    other = randomUUID(),
    turn = randomUUID(),
    writer = randomUUID(),
    workspace = randomUUID(),
    allocation = randomUUID(),
    owner = randomUUID(),
    prune = randomUUID();
  const domain = (await admin.query("select id from public.sandbox_domains order by id limit 1"))
    .rows[0].id;
  const grant = {
    workspaceId: workspace,
    computeSessionId: workspace,
    sandboxDomainId: domain,
    cwd: "/workspace",
    executionMode: "elastic",
    tools: ["bash"],
  };
  await admin.query("insert into public.tenants(id,slug) values($1,$2)", [
    tenant,
    "late-" + tenant,
  ]);
  await admin.query(
    "insert into public.workspaces(id,tenant_id,sandbox_domain_id,name) values($1,$2,$3,'Original workspace')",
    [workspace, tenant, domain],
  );
  await admin.query(
    `insert into sessions(tenant_id,id,flow_id,family_id,agent_name,desired_model,desired_workspace)
    values($1,$2,$3,$2,'root','{}',$6),($1,$4,$5,$4,'root','{}',$6)`,
    [tenant, session, oldFlow, other, otherFlow, grant],
  );
  await admin.query(
    `insert into turns(id,tenant_id,flow_id,mailbox_position,state,model_snapshot,started_at)
    values($1,$2,$3,1,'cancelled','{}',now())`,
    [turn, tenant, oldFlow],
  );
  const workspaceIntent = {
    ordinal: 0,
    taskId: 10,
    assistantEntry: 9,
    toolName: "bash",
    operationId: randomUUID(),
    delivery: {
      kind: "workspace",
      scope: {
        tenantId: tenant,
        sessionId: session,
        turnId: turn,
        writerId: writer,
        fencingToken: 7,
      },
      reference: { action: "execute" },
    },
  };
  await project(
    frame(
      100,
      append([tenant, oldFlow], 1, [
        {
          conversation: 1,
          role: "pi.native",
          ordinal: -1,
          content: '{"writes":[]}',
          tool_intents: [workspaceIntent],
        },
      ]),
    ),
  );
  const control = await admin.connect();
  try {
    await control.query("begin");
    await control.query(
      `insert into history_prune_requests(operation_id,tenant_id,session_id,request_key,
      fingerprint,old_flow,new_flow,generation,anchor)
      values($1,$2,$3,'cut','cut',$4,$5,8,'anchor')`,
      [prune, tenant, session, oldFlow, newFlow],
    );
    await control.query("update sessions set pending_prune=$1 where id=$2", [prune, session]);
    await control.query("select set_config('pma.observed_prune',$1,true)", [prune]);
    await control.query("update sessions set flow_id=$1,pending_prune=null where id=$2", [
      newFlow,
      session,
    ]);
    await control.query("delete from history_prune_requests where operation_id=$1", [prune]);
    await control.query("commit");
  } finally {
    await control.query("rollback");
    control.release();
  }
  await admin.query(
    `insert into public.sandbox_control_instances(instance_id,sandbox_domain_id,owner_base_url,
      state,lease_expires_at,last_heartbeat_at) values($1,$2,'http://fixture.invalid','ready',now()+interval '1 minute',now())`,
    [owner, domain],
  );
  await admin.query(
    `insert into public.workspace_runtimes(workspace_runtime_id,sandbox_domain_id,owner_instance_id,
      owner_base_url,tenant_id,project_id,workspace_id,compute_session_id,supervisor_id,boot_id,sandbox_id,
      session_id,turn_id,lease_id,fencing_token,turn_context_sha256,execution_context_sha256,environment_sha256,state,run_id)
      values($1,$2,$3,'http://fixture.invalid',$4,$5,$5,$5,'fixture',$3,$3,$6,$7,$8,7,
        repeat('a',64),repeat('b',64),repeat('c',64),'reserved',$7)`,
    [allocation, domain, owner, tenant, workspace, session, turn, writer],
  );
  const bind = (sessionId, allowedTools = ["bash"]) =>
    admin.query(
      `insert into public.sandbox_tool_bindings(binding_id,tenant_id,run_id,writer_id,sandbox_domain_id,
      owner_instance_id,descriptor,snapshot,pi_session_id)
      values($1,$2,$3,$4,$5,$6,'{}',$7,$8) returning pi_session_id`,
      [
        randomUUID(),
        tenant,
        turn,
        writer,
        domain,
        owner,
        {
          assignment: { sessionId, workspaceId: workspace },
          physicalActivationId: allocation,
          allowedTools,
        },
        sessionId,
      ],
    );
  expect((await bind(session)).rows).toEqual([{ pi_session_id: session }]);
  await expect(bind(other)).rejects.toThrow("Turn cannot admit this physical workspace allocation");
  await expect(bind(session, ["edit"])).rejects.toThrow(
    "Turn cannot admit this physical workspace allocation",
  );
});

it("accepts only one pinned Guest for a Workspace position", async () => {
  const database = new Kysely({ dialect: new PostgresDialect({ pool: admin }) });
  const work = workspaceHandoffStore(database);
  const operation = { operationId: randomUUID(), reply: { deadlineAt: Date.now() + 30000 } };
  const scope = {
    tenantId: randomUUID(),
    sessionId: randomUUID(),
    sourceId: "pin-source",
    ordinal: 0,
    term: "1",
  };
  const grant = {
    source: { partition: 1, offset: "100", observation: scope },
    operation: { ...operation, scope: { tenantId: scope.tenantId, sessionId: scope.sessionId } },
  };
  await admin.query(
    `insert into session_workspace_handoffs(source_id,partition,tenant_id,session_id,
    source_offset,ordinal,operation_id,deadline_at,attempts) values($1,1,$2,$3,100,0,$4,$5,1)`,
    [
      scope.sourceId,
      scope.tenantId,
      scope.sessionId,
      operation.operationId,
      operation.reply.deadlineAt,
    ],
  );
  const targets = ["guest-boot-a", "guest-boot-b"];
  const pinned = await Promise.all(targets.map((target) => work.pin(grant, target)));
  expect(pinned.filter(Boolean)).toHaveLength(1);
  const { guest_key: original } = await work.pending(grant);
  const later = { ...grant, source: { ...grant.source, observation: { ...scope, term: "2" } } };
  expect(await work.pin(later, original)).toBe(true);
  expect(
    await work.pin(
      later,
      targets.find((target) => target !== original),
    ),
  ).toBe(false);
  const failure = {
    code: "tool_execution_not_started",
    effect: "not_started",
    message: "Guest refused launch.",
  };
  await work.refuse(later, failure);
  expect(await work.pending(later)).toEqual({ guest_key: original });
  await work.refuse(later, failure, original);
  expect(await work.pending(later)).toBeUndefined();
  expect(await work.pin(later, original)).toBe(false);
});

it("rejects non-root entries without storing a conversation column", async () => {
  const a = await flow();
  await expect(
    project(frame(51, append(a, 1, [{ ...entry(6, "Invalid"), conversation: 2 }]))),
  ).rejects.toMatchObject({ code: "PZ002" });
  expect(await history(a)).toEqual([]);
  await project(frame(52, append(a, 1, [entry(6, "Root")])));
  expect(await history(a)).toEqual([{ offset: "52", seq: "1", ordinal: 0, role: "assistant" }]);
  expect(
    (
      await admin.query(`select count(*)::int as n from pg_attribute where
        attrelid in ('messages'::regclass,'flow_segments'::regclass)
        and attname='conversation_id' and not attisdropped`)
    ).rows[0].n,
  ).toEqual(0);
});

it("stores the native Agent document ID with configuration and retirement at their original positions", async () => {
  const a = await flow(),
    fork = await flow(a[0]),
    state = {};
  const scope = { tenantId: a[0], piSessionId: a[1] };
  const document = {
    kind: "base",
    version: 1,
    value: { model: { modelId: "old" }, instructions: "x\u0000\uD800" },
  };
  const original = JSON.stringify(document);
  const updated = JSON.stringify({
    ...document,
    value: { ...document.value, model: { modelId: "new" } },
  });
  const create = await agentVersion(
    projector,
    state,
    scope,
    1,
    {
      type: "document.create",
      record: { id: 4 },
      content: document,
    },
    1,
    0,
    true,
  );
  await project(frame(60, append(a, 1, [create])));
  delete state.agentValues;
  const change = await agentVersion(
    projector,
    state,
    scope,
    2,
    {
      type: "document.change",
      id: 4,
      content: { kind: "delta", version: 1, ops: [["s", ["model", "modelId"], "new"]] },
    },
    1,
    0,
    true,
  );
  const retire = await agentVersion(
    projector,
    state,
    scope,
    3,
    {
      type: "document.retire",
      id: 4,
    },
    1,
    0,
    true,
  );
  await project(frame(61, append(a, 2, [change])), frame(62, append(a, 3, [retire])));
  const payload = (
    await admin.query(
      `select content::jsonb as payload from messages
    where tenant_id=$1 and flow_id=$2 and role='pi.agent' order by commit_seq`,
      a,
    )
  ).rows;
  expect(payload.map((row) => row.payload)).toEqual([
    { documentId: 4, document: original },
    { documentId: 4, document: updated },
    { documentId: 4, document: null },
  ]);
  await admin.query(
    `update flows set agent_base_stream=$2,agent_base_seq=1,agent_base_ordinal=0
    where tenant_id=$1 and flow_id=$3`,
    [...a, fork[1]],
  );
  const {
    rows: [config],
  } = await projector.query(
    "select flow_id,commit_seq,document_id,content from fork_agent_at($1,$2,1,3)",
    fork,
  );
  expect(config).toEqual({ flow_id: a[1], commit_seq: "1", document_id: "4", content: original });
  const {
    rows: [retired],
  } = await projector.query("select document_id,content from agent_config_at($1,$2,1,3)", a);
  expect(retired).toEqual({ document_id: "4", content: "null" });
  await project(
    frame(
      63,
      append(a, 1, [
        { ...create, content: JSON.stringify({ document: original, documentId: 4 }, null, 2) },
      ]),
    ),
  );
  await expect(
    project(
      frame(
        64,
        append(a, 1, [
          { ...create, content: JSON.stringify({ document: original, documentId: 5 }) },
        ]),
      ),
    ),
  ).rejects.toMatchObject({ code: "PZ002" });
  expect(
    (
      await admin.query(`select from pg_attribute where attrelid='messages'::regclass
      and attname='document_id' and not attisdropped`)
    ).rowCount,
  ).toBe(0);
});
