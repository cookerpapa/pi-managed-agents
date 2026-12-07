// Exercise the same reader as the serving Session API on a long, synthetic history.
import { testPostgres } from "../../lib/test-postgres.mjs";
import { migrateHistoricalFixture as migrate } from "../../serving/independent-session/migrate.mjs";
import { paths } from "../../serving/independent-session/config.mjs";
import { visibleMessagePage } from "../../../packages/control-plane/src/visible-message-page.ts";
import { createDatabase } from "@pi-cloud/database";
import { createPrivateTenant } from "../../../packages/control-plane/src/tenant-administration.ts";
import { encodeHistoryPosition } from "../../../packages/runtime-core/src/history-position.ts";
import { Kysely, PostgresDialect } from "kysely";
import pg from "pg";
import { randomUUID } from "node:crypto";
import assert from "node:assert/strict";
const fixture = await testPostgres({}, {});
const c = new pg.Client({ connectionString: fixture.url }),
  pool = new pg.Pool({ connectionString: paths(fixture.url).write });
let logs = [];
const reader = new Kysely({
  dialect: new PostgresDialect({ pool }),
  log(e) {
    if (e.level === "query") logs.push(e.query);
  },
});
const admin = createDatabase({ connectionString: fixture.url });
try {
  await migrate({ url: fixture.url, topic: "pma.segment.webcost", partitions: 1 });
  await c.connect();
  await c.query("set search_path=pma_segments,public");
  const { tenantId: t } = await createPrivateTenant(admin, {
      slug: "cost-test",
      ownerDisplayName: "Test",
    }),
    s = randomUUID(),
    r = randomUUID();
  await c.query("insert into flows(tenant_id,flow_id) values($1,$2)", [t, s]);
  await c.query(
    "insert into sessions(tenant_id,id,flow_id,family_id,agent_name,desired_model) values($1,$2,$2,$2,'root','{}')",
    [t, s],
  );
  await c.query(
    "insert into turns(id,tenant_id,session_id,mailbox_position,idempotency_key,initial_input,state,settled_at) values($1,$2,$3,1,$1,'Study','completed',now())",
    [r, t, s],
  );
  await c.query(
    `insert into messages(tenant_id,pi_session_id,run_id,entry_id,conversation_id,role,commit_seq,ordinal,display_through,content,input_display)
   select $1,$2,$3,n,1,case when n=1 then 'user' else 'assistant' end,n,0,n,jsonb_build_object('id',n,'conversationId',1,'kind',case when n=1 then 'pi.user' else 'pi.assistant' end,'model',
    jsonb_build_array(jsonb_build_object('role',case when n=1 then 'user' else 'assistant' end,'content',case when n=1 then '"first"'::jsonb else jsonb_build_array(jsonb_build_object('type','text','text',n::text||repeat('z',1000))) end,'timestamp',1)))::text,
    case when n=1 then jsonb_build_object('initial',true,'source','user','position',1,'acceptedAt','2026-01-01T00:00:00.000Z') end
   from generate_series(1,25000) n`,
    [t, s, r],
  );
  const other = randomUUID();
  await c.query("insert into flows(tenant_id,flow_id) values($1,$2)", [t, other]);
  await c.query(
    "insert into sessions(tenant_id,id,flow_id,family_id,agent_name,desired_model) values($1,$2,$2,$2,'root','{}')",
    [t, other],
  );
  await c.query(
    `insert into turns(id,tenant_id,session_id,mailbox_position,idempotency_key,initial_input,state,settled_at)
   select gen_random_uuid(),$1,$2,n,gen_random_uuid(),'other','completed',now() from generate_series(1,2048) n`,
    [t, other],
  );
  await c.query(
    `insert into messages(tenant_id,pi_session_id,run_id,role,content,sealed_writer_id,source_topic,source_partition,source_offset)
   select tenant_id,session_id,id,'pma.writer-seal',jsonb_build_object('nativeSequence',mailbox_position,'outcome','completed')::text,
     gen_random_uuid(),'pma.segment.webcost',0,mailbox_position from turns where tenant_id=$1 and session_id=$2`,
    [t, other],
  );
  await c.query(
    `insert into messages(tenant_id,pi_session_id,run_id,role,content,source_topic,source_partition,source_offset)
   select tenant_id,pi_session_id,run_id,'pma.interrupted-text','{"blocks":[]}',source_topic,source_partition,source_offset from messages
     where tenant_id=$1 and pi_session_id=$2 and sealed_writer_id is not null and source_offset%8=0`,
    [t, other],
  );
  await c.query("analyze messages");
  const anchor = encodeHistoryPosition({
    version: 2,
    sessionId: s,
    flowId: s,
    storageId: s,
    originSessionId: s,
    turnId: r,
    sequence: 12000,
    ordinal: 0,
  });
  for (const [name, q] of [
    ["latest", {}],
    ["middle", { before: anchor }],
  ]) {
    let samples = [],
      capture;
    for (let k = 0; k < 13; k++) {
      logs = [];
      const start = performance.now();
      const v = await visibleMessagePage(reader, t, s, s, q, {});
      const ms = performance.now() - start;
      assert.equal(v.turns[0].transcript.items.length, 64);
      if (k) samples.push(ms);
      capture = logs.slice();
    }
    const plans = [];
    for (const q of capture) {
      const {
        rows: [r],
      } = await c.query("explain(analyze,buffers,format json) " + q.sql, q.parameters);
      const plan = r["QUERY PLAN"][0];
      // Assert work on the underlying message table. Wall time also includes
      // planning, the PG client and transcript validation, and varies by host.
      const nodes = [plan.Plan];
      for (const node of nodes) {
        nodes.push(...(node.Plans ?? []));
        if (node["Relation Name"] === "messages") {
          const examined =
            (node["Actual Rows"] + (node["Rows Removed by Filter"] ?? 0)) * node["Actual Loops"];
          assert(
            examined <= 130,
            `${name}: ${node["Node Type"]} on messages examined ${examined} rows`,
          );
        }
      }
      plans.push({
        executionMs: plan["Execution Time"],
        sharedBlocks: plan.Plan["Shared Hit Blocks"] + plan.Plan["Shared Read Blocks"],
      });
    }
    samples.sort((a, b) => a - b);
    console.log(
      JSON.stringify({
        page: name,
        samples: samples.length,
        medianMs: (samples[5] + samples[6]) / 2,
        maxMs: samples.at(-1),
        queries: plans.length,
        selection: plans[name === "latest" ? 1 : 2],
        bodies: plans.at(-1),
      }),
    );
  }
} finally {
  await admin.destroy();
  await reader.destroy();
  await c.end();
  await fixture.close();
}
