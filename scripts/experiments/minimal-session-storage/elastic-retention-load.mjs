// Run from the repository root with node --import tsx. Always owns its PG container.
import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { setTimeout as delay } from "node:timers/promises";
import pg from "pg";
import { createDatabase, runMigrations } from "@pi-cloud/database";
import { createPrivateTenant } from "../../../packages/control-plane/src/tenant-administration.ts";
import { ControlPlaneStore } from "../../../packages/control-plane/src/control-plane-store.ts";
import { confirmElasticToolUse } from "../../../packages/sandbox-control/src/resource-idle-expiry.ts";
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
try {
  await admin.connect();
  const targets = await seed();
  if (process.argv.includes("--accounting")) {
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
