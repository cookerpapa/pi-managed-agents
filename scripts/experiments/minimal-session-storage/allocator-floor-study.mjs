// Measure only the incremental indexed row update on an isolated candidate schema.
// The enclosing transaction amortizes commit and network costs across the batch.
import { testPostgres } from "../../lib/test-postgres.mjs";
import { installPagingProjection } from "./flow-paging-fixture.mjs";
import { installForkTables, setForkLayout } from "./fork-storage.mjs";
import { installWorkspaceRoutes } from "./workspace-route-spans.mjs";
import { installIndependentSessionLeases } from "./independent-session-leases.mjs";
import { createDatabase, runMigrations } from "@pi-cloud/database";
import pg from "pg";
import assert from "node:assert/strict";
const fixture = await testPostgres({}, { statementStats: true });
const db = createDatabase({ connectionString: fixture.url }),
  url = new URL(fixture.url);
url.searchParams.set("options", "-c search_path=cost,public");
const pool = new pg.Pool({ connectionString: url.href, max: 1 });
try {
  await runMigrations(db, "up");
  await pool.query("create extension pg_stat_statements");
  await pool.query("create schema cost");
  await installPagingProjection(pool);
  await installForkTables(pool);
  await setForkLayout(pool, true, false);
  await installWorkspaceRoutes(pool);
  await installIndependentSessionLeases(pool);
  const tenant = "00000000-0000-4000-8000-000000000001";
  await pool.query(
    "insert into flows(tenant_id,flow_id) select $1,md5(i::text)::uuid from generate_series(1,100000) i",
    [tenant],
  );
  await pool.query("vacuum analyze flows");
  await pool.query(
    "create function trial(t uuid, floor bigint,n int) returns void language plpgsql as $$ begin for i in 1..n loop update flows set native_id_floor=floor where tenant_id=t and flow_id=md5((i*7919%100000+1)::text)::uuid and native_id_floor<floor; end loop; end $$",
  );
  for (const floor of [10, 20, 30, 40]) {
    await pool.query("select pg_stat_statements_reset()");
    await pool.query("select trial($1,$2,5000)", [tenant, floor]);
    const {
      rows: [r],
    } = await pool.query(
      "select calls,total_exec_time/calls as ms,wal_bytes/calls as wal,rows from pg_stat_statements where query like 'update flows set native_id_floor=floor%'",
    );
    assert.equal(Number(r?.rows), 5000);
    console.log(JSON.stringify({ floor, ...r }));
  }
} finally {
  await pool.end();
  await db.destroy();
  await fixture.close();
}
