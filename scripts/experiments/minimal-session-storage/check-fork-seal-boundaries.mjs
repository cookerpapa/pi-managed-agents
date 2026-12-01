// A message's object ID can be reserved before its commit. Exercise both
// coordinates against the actual installed Fork routine and the Pi cold reader.
import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import pg from "pg";
import { createDatabase } from "@pi-cloud/database";
import { MemoryStorage } from "@earendil-works/pi-durable";
import { BACKGROUND_CONTEXT as ctx } from "@earendil-works/chord/context";
import { createPrivateTenant } from "../../../packages/control-plane/src/tenant-administration.ts";
import { migrate } from "../../serving/independent-session/migrate.mjs";
import { paths } from "../../serving/independent-session/config.mjs";
import { testPostgres } from "../../lib/test-postgres.mjs";
import { SegmentHistoryReader } from "./segment-history-reader.mjs";

const fixture = await testPostgres({});
const admin = createDatabase({ connectionString: fixture.url });
const pool = new pg.Pool({ connectionString: paths(fixture.url).write });
const history = new SegmentHistoryReader(pool);
try {
  await migrate({ url: fixture.url, topic: "pma.segment.fork-cut", partitions: 1 });
  const { tenantId: t } = await createPrivateTenant(admin, {
    slug: "fork-seal-bounds",
    ownerDisplayName: "Test",
  });
  const src = randomUUID(),
    one = randomUUID(),
    two = randomUUID(),
    later = randomUUID(),
    seal = randomUUID();
  await pool.query("insert into flows(tenant_id,flow_id) values($1,$2)", [t, src]);
  await pool.query(
    "insert into sessions(tenant_id,id,flow_id,family_id,agent_name,desired_model) values($1,$2,$2,$2,'root','{}')",
    [t, src],
  );
  for (const [pos, run] of [one, two, later].entries())
    await pool.query(
      "insert into turns(id,tenant_id,session_id,mailbox_position,idempotency_key,initial_input,state,settled_at) values($1,$2,$3,$4,$1,'Study','completed',now())",
      [run, t, src, pos + 1],
    );
  async function entry(run, id, seq, role, text) {
    const content = role === "assistant" ? [{ type: "text", text }] : text;
    const body = {
      id,
      conversationId: 1,
      kind: "pi." + role,
      model: [
        { role, content, timestamp: 1, ...(role === "assistant" ? { stopReason: "stop" } : {}) },
      ],
    };
    await pool.query(
      "insert into messages(tenant_id,pi_session_id,run_id,entry_id,conversation_id,role,commit_seq,ordinal,content) values($1,$2,$3,$4,1,$5,$6,0,$7)",
      [t, src, run, id, role, seq, JSON.stringify(body)],
    );
  }
  await entry(one, 80, 2, "user", "Earlier publication, higher ID");
  await entry(two, 60, 4, "assistant", "Selected answer");
  await entry(later, 100, 7, "user", "Freshly minted next opening");
  await pool.query(
    "update messages set source_input_id=$3,input_display=$4 where tenant_id=$1 and pi_session_id=$2 and entry_id=100",
    [
      t,
      src,
      randomUUID(),
      { source: "user", initial: true, position: 3, acceptedAt: new Date().toISOString() },
    ],
  );
  await entry(later, 42, 8, "user", "Reserved early, published too late");
  await pool.query(
    `insert into messages(tenant_id,pi_session_id,run_id,entry_id,conversation_id,role,commit_seq,ordinal,content)
    select $1,$2,$3,n+100,1,'user',n+10,0,jsonb_build_object('id',n+100,'conversationId',1,'kind','pi.user','model',
      jsonb_build_array(jsonb_build_object('role','user','content','later','timestamp',n)))::text from generate_series(1,25000) n`,
    [t, src, later],
  );
  await pool.query("analyze messages");
  const web = async (dest) =>
    (
      await pool.query("select fork_web_window($1,$2,$3,60,$4,$5,'fixture') as ok", [
        t,
        src,
        two,
        dest,
        randomUUID(),
      ])
    ).rows[0].ok;
  assert.equal(await web(randomUUID()), false, "A completed control row alone authorized a Fork");
  await pool.query(
    `insert into messages(tenant_id,pi_session_id,run_id,role,content,sealed_writer_id,source_topic,source_partition,source_offset)
    values($1,$2,$3,'pma.writer-seal',$4,$5,'pma.segment.fork-cut',0,40)`,
    [
      t,
      src,
      two,
      JSON.stringify({
        sealId: seal,
        nativeSequence: 6,
        outcome: "completed",
        nativeTerminal: "turn.completed",
      }),
      randomUUID(),
    ],
  );
  await pool.query(
    "update turns set output_seal_id=$2,output_seal_offset=41,output_sealed_at=clock_timestamp() where id=$1",
    [two, seal],
  );
  assert.equal(await web(randomUUID()), false, "A seal at another offset authorized a Fork");
  await pool.query("update turns set output_seal_offset=40 where id=$1", [two]);
  const timings = [];
  let captured;
  for (let i = 0; i < 13; i++) {
    const dest = randomUUID(),
      at = performance.now();
    assert.equal(await web(dest), true);
    if (i) timings.push(performance.now() - at);
    captured = dest;
  }
  const segment = (
    await pool.query(
      "select last_entry,through_seq from flow_segments where tenant_id=$1 and destination_flow=$2",
      [t, captured],
    )
  ).rows[0];
  assert.deepEqual(segment, { last_entry: "80", through_seq: "6" });
  const records = await history.contextPrefix(t, captured);
  assert.deepEqual(
    records.map((r) => r.entry.id),
    [60, 80],
  );
  const memory = new MemoryStorage();
  await history.hydrate(t, captured, memory);
  assert(memory.nextId > 80);
  assert.equal(await memory.entry(1, 42, ctx), undefined);
  assert.equal(
    (
      await pool.query(
        "select count(*)::int n from messages where tenant_id=$1 and pi_session_id=$2",
        [t, captured],
      )
    ).rows[0].n,
    0,
  );
  const request = randomUUID();
  assert.equal(
    (
      await pool.query("select pin_message_fork($1,$2,$3,$4,1,60,'request',4) ok", [
        t,
        src,
        request,
        two,
      ])
    ).rows[0].ok,
    true,
  );
  const clipped = (
    await pool.query("select last_entry,through_seq from flow_segments where destination_flow=$1", [
      request,
    ])
  ).rows[0];
  assert.deepEqual(clipped, { last_entry: "60", through_seq: "4" });
  timings.sort((a, b) => a - b);
  console.log(
    JSON.stringify({
      olderVisibleId: 80,
      lateExcludedId: 42,
      web: segment,
      request: clipped,
      childNextId: memory.nextId,
      unrelatedLaterEntries: 25000,
      samples: timings.length,
      forkMedianMs: (timings[5] + timings[6]) / 2,
      forkMaxMs: timings.at(-1),
    }),
  );
} finally {
  await admin.destroy();
  await history.db.destroy();
  await fixture.close();
}
