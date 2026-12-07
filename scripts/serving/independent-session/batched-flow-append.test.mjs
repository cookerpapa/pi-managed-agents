import { randomUUID } from "node:crypto";
import pg from "pg";
import { afterAll, beforeAll, expect, it } from "vitest";
import { testKafka } from "../../lib/test-kafka.mjs";
import { testPostgres } from "../../lib/test-postgres.mjs";
import { openStore, paths } from "./config.mjs";
import { migrate } from "./migrate.mjs";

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
  return { offset, ops };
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
