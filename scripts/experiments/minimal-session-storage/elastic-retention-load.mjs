// Run from the repository root with node --import tsx. Always owns its PG container.
import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { setTimeout as delay } from "node:timers/promises";
import pg from "pg";
import { createDatabase, runMigrations } from "@pi-cloud/database";
import { createPrivateTenant } from "../../../packages/control-plane/src/tenant-administration.ts";
import { ControlPlaneStore } from "../../../packages/control-plane/src/control-plane-store.ts";
import { confirmElasticToolUse } from "../../../packages/sandbox-control/src/resource-idle-expiry.ts";
import { ToolRetentionCache } from "../../../packages/sandbox-control/src/tool-retention-cache.ts";
import { testPostgres } from "../../lib/test-postgres.mjs";

const count = 200_000;
const domain = "sandbox-domain-0001";
const fixture = await testPostgres({});
const admin = new pg.Client({ connectionString: fixture.url });
function databaseUrl(name) {
  const url = new URL(fixture.url);
  url.pathname = "/" + name;
  return url.href;
}
async function seed() {
  await admin.query("create database renewal_seed");
  const url = databaseUrl("renewal_seed");
  const db = createDatabase({ connectionString: url });
  const client = new pg.Client({ connectionString: url });
  try {
    await runMigrations(db, "up");
    const account = await createPrivateTenant(db, {
      slug: "retention-load",
      ownerDisplayName: "Fixture",
    });
    const store = new ControlPlaneStore({ database: db, ...account });
    const project = await store.createProject({ name: "VM retention", source: { kind: "empty" } });
    const owner = randomUUID();
    await client.connect();
    await client.query(
      `insert into sandbox_control_instances(instance_id,sandbox_domain_id,owner_base_url,state,lease_expires_at,last_heartbeat_at,updated_at)
      values($1,$2,'http://owner.test','ready',now()+interval '1 day',now(),now())`,
      [owner, domain],
    );
    await client.query(
      `insert into workspace_runtimes(workspace_runtime_id,tenant_id,project_id,workspace_id,compute_session_id,sandbox_domain_id,owner_instance_id,owner_base_url,
      supervisor_id,boot_id,sandbox_id,run_id,session_id,turn_id,lease_id,fencing_token,turn_context_sha256,execution_context_sha256,environment_sha256,
      runtime_id,runtime_name,runtime_capsule,state,creation_spec,idle_expires_at)
      select gen_random_uuid(),$1,$2,$3,gen_random_uuid(),$4,$5,'http://owner.test','fixture',gen_random_uuid(),gen_random_uuid(),gen_random_uuid(),
      gen_random_uuid(),gen_random_uuid(),gen_random_uuid(),1,repeat('a',64),repeat('b',64),repeat('c',64),
      gen_random_uuid()::text,'vm-'||i,repeat('r',256),'allocated','{"retentionWindowMs":1800000}'::jsonb,'2000-01-01'::timestamptz
      from generate_series(1,$6::int) i`,
      [account.tenantId, project.projectId, project.workspaceId, domain, owner, count],
    );
    await client.query("vacuum (freeze,analyze) workspace_runtimes");
    await client.query("checkpoint");
    const { rows } = await client.query(
      'select tenant_id as "tenantId",workspace_runtime_id as id from workspace_runtimes order by md5(workspace_runtime_id::text)',
    );
    assert.equal(rows.length, count);
    return rows;
  } finally {
    await db.destroy();
    await client.end();
  }
}
async function counters(client) {
  const {
    rows: [r],
  } = await client.query(`select pg_current_wal_insert_lsn() - '0/0'::pg_lsn as wal,
    substring(s from 'usage_usec ([0-9]+)') as cpu,substring(s from 'throttled_usec ([0-9]+)') as throttled
    from pg_read_file('/sys/fs/cgroup/cpu.stat') s`);
  return { cpu: Number(r.cpu), wal: Number(r.wal), throttled: Number(r.throttled) };
}
const p95 = (values) => values.toSorted((a, b) => a - b)[Math.ceil(values.length * 0.95) - 1];
async function trial(targets, { batch, seconds, round }) {
  // Clone the same clean indexed heap; setup, CHECKPOINT, and validation are outside the sample.
  await admin.query("create database renewal_trial template renewal_seed");
  const url = databaseUrl("renewal_trial"),
    client = new pg.Client({ connectionString: url });
  const db = createDatabase({ connectionString: url, maxConnections: 4 });
  try {
    await client.connect();
    await client.query("select count(*) from workspace_runtimes");
    await Promise.all(
      Array.from({ length: 4 }, () =>
        db.selectFrom("workspace_runtimes").select("workspace_runtime_id").limit(1).execute(),
      ),
    );
    const before = await counters(client),
      start = performance.now();
    let next = 0,
      confirmed = 0;
    const times = [],
      lags = [];
    async function lane() {
      while (next < targets.length) {
        const i = next;
        next += batch;
        const scheduled = start + (seconds * 1000 * i) / targets.length;
        const untilStart = scheduled - performance.now();
        if (seconds && untilStart >= 1) await delay(untilStart);
        const selected = targets.slice(i, i + batch),
          begin = performance.now();
        const result = await confirmElasticToolUse(db, [domain], selected);
        times.push(performance.now() - begin);
        if (seconds) lags.push(Math.max(0, begin - scheduled));
        assert.equal(result.length, selected.length);
        confirmed += result.length;
      }
    }
    await Promise.all(Array.from({ length: 4 }, lane));
    const elapsed = (performance.now() - start) / 1000,
      after = await counters(client);
    assert.equal(confirmed, targets.length);
    const validated = await client.query(
      "select count(*)::int n from workspace_runtimes where idle_expires_at>'2000-01-01'",
    );
    assert.equal(validated.rows[0].n, confirmed);
    console.log(
      JSON.stringify({
        round,
        batch,
        seconds,
        confirmed,
        transactions: times.length,
        wallSec: +elapsed.toFixed(3),
        cpuSec: (after.cpu - before.cpu) / 1e6,
        throttledSec: (after.throttled - before.throttled) / 1e6,
        walBytes: after.wal - before.wal,
        callP95Ms: +p95(times).toFixed(3),
        scheduleLagP95Ms: seconds ? +p95(lags).toFixed(3) : null,
      }),
    );
  } finally {
    await db.destroy();
    await client.end();
    await admin.query("drop database renewal_trial");
  }
}
// One steady-state minute of activity. Prime the actual Tool host caches with
// PG-confirmed deadlines staggered across ten one-minute cohorts. Revisit each
// allocation once on the same host, including cohorts that need fresh proof.
async function steadyWindow(targets) {
  const url = databaseUrl("renewal_seed"),
    client = new pg.Client({ connectionString: url });
  const db = createDatabase({ connectionString: url, maxConnections: 4 });
  let transactions = 0,
    confirmations = 0;
  const caches = Array.from(
    { length: 64 },
    () =>
      new ToolRetentionCache(async (batch) => {
        transactions++;
        confirmations += batch.length;
        return confirmElasticToolUse(db, [domain], batch);
      }),
  );
  const group = 32,
    groups = Math.ceil(targets.length / group);
  try {
    await client.connect();
    const t0 = Date.now();
    // Set the earliest cohort far enough ahead that all caches can be primed.
    const cutoff = t0 + 45000;
    await client.query(
      `with cohorts as materialized (
       select workspace_runtime_id, mod(row_number() over(order by md5(workspace_runtime_id::text))-1,10) as cohort from workspace_runtimes
     ) update workspace_runtimes r set idle_expires_at=to_timestamp($1::double precision/1000)+interval '20 minutes'+cohort*interval '1 minute'
       from cohorts c where c.workspace_runtime_id=r.workspace_runtime_id`,
      [cutoff],
    );
    async function visit(paced) {
      let index = 0;
      const started = performance.now();
      async function lane() {
        while (index < groups) {
          const n = index++;
          if (paced) {
            const wait = started + (60000 * n) / groups - performance.now();
            if (wait >= 1) await delay(wait);
          }
          const cache = caches[n % caches.length];
          const values = await Promise.all(
            targets.slice(n * group, (n + 1) * group).map((t) => cache.admit(t)),
          );
          assert(values.every(Boolean));
        }
      }
      await Promise.all(Array.from({ length: 4 }, lane));
    }
    await visit(false);
    assert.equal(confirmations, targets.length);
    assert(Date.now() < cutoff, "prime took longer than the first cohort window");
    await delay(cutoff - Date.now() + 100);
    transactions = 0;
    confirmations = 0;
    const marker = (await client.query("select pg_current_xact_id()::text as id")).rows[0].id;
    const before = await counters(client),
      start = performance.now();
    await visit(true);
    const wallSec = (performance.now() - start) / 1000,
      after = await counters(client);
    const updated = (
      await client.query(
        "select count(*)::int n from workspace_runtimes where xmin::text::bigint>=$1::bigint",
        [marker],
      )
    ).rows[0].n;
    assert(updated >= 19000 && updated <= 22000);
    console.log(
      JSON.stringify({
        tools: targets.length,
        hosts: caches.length,
        transactions,
        confirmations,
        updated,
        wallSec,
        cpuSec: (after.cpu - before.cpu) / 1e6,
        walBytes: after.wal - before.wal,
      }),
    );
  } finally {
    await db.destroy();
    await client.end();
  }
}
try {
  await admin.connect();
  const targets = await seed();
  if (process.argv.includes("--steady-window")) {
    await steadyWindow(targets);
  } else if (process.argv.includes("--accounting")) {
    const { checkSandboxAccounting } = await import("./sandbox-accounting-read-load.mjs");
    await checkSandboxAccounting(databaseUrl("renewal_seed"));
  } else if (process.argv.includes("--small-batches")) {
    await trial(targets, { batch: 8, seconds: 60, round: 1 });
    await trial(targets, { batch: 32, seconds: 60, round: 1 });
    await trial(targets, { batch: 1, seconds: 60, round: 1 });
  } else {
    for (const round of [1, 2]) {
      await trial(targets, { batch: 256, seconds: 60, round });
      await trial(targets, { batch: 32, seconds: 0, round });
      await trial(targets.slice(0, 8192), { batch: 1, seconds: 0, round });
    }
  }
} finally {
  await admin.end();
  await fixture.close();
}
