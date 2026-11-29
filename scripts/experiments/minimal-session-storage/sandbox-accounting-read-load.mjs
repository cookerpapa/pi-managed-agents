// Measurements use the database seeded by elastic-retention-load --accounting.
import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import pg from "pg";
import { performance } from "node:perf_hooks";
import { createDatabase } from "@pi-cloud/database";
import { ResourceMeteringService } from "@pi-cloud/accounting";
import { ServiceMinuteCollector } from "../../../packages/accounting/src/service-minute-collector.ts";

async function checkCollector(c, db) {
  await c.query("update workspace_runtimes set idle_expires_at=now()+interval '30 minutes'");
  await c.query(`insert into resource_metering_resources(id,tenant_id,workspace_id,kind,resource_id,context,context_hash,service_contract)
    select 'compute:'||workspace_runtime_id,tenant_id,workspace_id,'compute',workspace_runtime_id::text,
      jsonb_build_object('kind','compute','resourceId',workspace_runtime_id,'tenantId',tenant_id,'workspaceId',workspace_id),
      encode(sha256(convert_to(format('{"kind":"compute","resourceId":"%s","tenantId":"%s","workspaceId":"%s"}',workspace_runtime_id,tenant_id,workspace_id),'UTF8')),'hex'),
      jsonb_build_object('billing','platform','sourceKind','workspace','sourceId',workspace_runtime_id,
        'quantity',jsonb_build_object('kind','compute','cpuMillis',2000,'memoryBytes',1073741824))
    from workspace_runtimes`);
  await c.query(`insert into compute_service_periods(tenant_id,resource_key,opened_at,observed_at,settled_through,needs_settlement)
    select tenant_id,id,now()-interval '1 minute',now(),now()-interval '1 minute',true from resource_metering_resources`);
  await c.query("vacuum analyze workspace_runtimes");
  await c.query("vacuum analyze compute_service_periods");
  await c.query("vacuum analyze resource_metering_resources");
  const collector = new ServiceMinuteCollector(db);
  let previous = 200000;
  try {
    for (let round = 1; round <= 3; round++) {
      const start = performance.now();
      await collector.tick();
      const elapsed = performance.now() - start;
      const {
        rows: [r],
      } =
        await c.query(`select (select count(*) from compute_service_periods where needs_settlement)::int as pending,
        (select count(*) from resource_metering_events)::int as receipts`);
      assert(previous > r.pending && r.receipts + r.pending === 200000);
      console.log(
        JSON.stringify({
          round,
          collectorMs: +elapsed.toFixed(1),
          settled: previous - r.pending,
          pending: r.pending,
        }),
      );
      previous = r.pending;
    }
  } finally {
    await collector.close();
  }
}
async function checkStatements(c, db) {
  const [one, ten] = [randomUUID(), randomUUID()];
  const end = "2026-10-31T00:00:00.000Z";
  await c.query(
    `create temporary table statement_fixture as
    select gen_random_uuid() as id,case when n=1 then $1::uuid when n<=11 then $2::uuid else gen_random_uuid() end as tenant,
    gen_random_uuid() as workspace,case when n=1 then 43200 else 1440 end as minutes from generate_series(1,111) n`,
    [one, ten],
  );
  await c.query(`insert into resource_metering_resources(id,tenant_id,workspace_id,kind,resource_id,context,context_hash)
    select 'compute:'||id,tenant,workspace,'compute',id::text,jsonb_build_object('kind','compute','resourceId',id,'tenantId',tenant,'workspaceId',workspace),
      encode(sha256(convert_to(format('{"kind":"compute","resourceId":"%s","tenantId":"%s","workspaceId":"%s"}',id,tenant,workspace),'UTF8')),'hex')
    from statement_fixture`);
  await c.query(
    `insert into resource_metering_events(id,resource_key,tenant_id,workspace_id,resource_kind,from_at,to_at,quality,payload,payload_hash,valuation)
    select gen_random_uuid(),r.id,f.tenant,f.workspace,'compute',x.t,x.t+interval '1 minute','confirmed',
      jsonb_build_object('resource',r.context,'basis','platform_service_minute_v1','state','running','quality','confirmed','from',x.t,'to',x.t+interval '1 minute','quantity',
        '{"kind":"compute","cpuMillis":2000,"memoryBytes":1073741824}'::jsonb),repeat('a',64),
      jsonb_build_array(jsonb_build_object('from',x.t,'to',x.t+interval '1 minute','customer','{"state":"priced","currency":"USD","amountPico":"7"}'::jsonb,
        'upstream_estimate','{"state":"unpriced","reason":"no_rate"}'::jsonb))
    from statement_fixture f join resource_metering_resources r on r.id='compute:'||f.id
    cross join lateral generate_series(1,f.minutes) n
    cross join lateral (select $1::timestamptz-n*interval '1 minute' as t) x order by x.t,f.id`,
    [end],
  );
  await c.query("vacuum analyze resource_metering_resources");
  await c.query("vacuum analyze resource_metering_events");
  const scenarios = [
    [one, 1, 60],
    [one, 1, 1440],
    [ten, 10, 1440],
    [one, 1, 43200],
  ];
  const times = scenarios.map(() => []);
  const service = new ResourceMeteringService(db);
  for (let round = 0; round < 13; round++)
    for (let i = 0; i < scenarios.length; i++) {
      const j = (round + i) % scenarios.length,
        [tenant, resources, minutes] = scenarios[j];
      const from = new Date(Date.parse(end) - minutes * 60000).toISOString();
      const start = performance.now();
      const page = await service.statement(tenant, {
        from,
        to: end,
        resourceKind: "compute",
        limit: 50,
      });
      const elapsed = performance.now() - start;
      assert.equal(page.items.length, resources);
      assert.equal(page.next, null);
      assert(
        page.items.every(
          (r) =>
            r.confirmedMilliseconds === String(minutes * 60000) &&
            r.charges.some((ch) => ch.kind === "customer" && ch.amountPico === String(minutes * 7)),
        ),
      );
      if (round >= 2) times[j].push(elapsed);
    }
  for (const [j, [, resources, minutes]] of scenarios.entries()) {
    const ordered = times[j].toSorted((a, b) => a - b);
    console.log(
      JSON.stringify({
        resources,
        minutes,
        receipts: resources * minutes,
        trials: ordered.length,
        wallMedianMs: +ordered[5].toFixed(2),
      }),
    );
  }
  // Collect plans outside the timing loop. Report the scans, loops and I/O without payloads.
  let query;
  const traced = new ResourceMeteringService(
    db.withPlugin({
      transformQuery({ node, queryId }) {
        query = db.getExecutor().compileQuery(node, queryId);
        return node;
      },
      async transformResult({ result }) {
        return result;
      },
    }),
  );
  const scans = (node) => [
    ...(node["Relation Name"]
      ? [
          {
            relation: node["Relation Name"],
            kind: node["Node Type"],
            index: node["Index Name"],
            rows: node["Actual Rows"],
            loops: node["Actual Loops"],
            removed: node["Rows Removed by Filter"],
          },
        ]
      : []),
    ...(node.Plans ?? []).flatMap(scans),
  ];
  for (const [tenant, resources, minutes] of scenarios) {
    await traced.statement(tenant, {
      from: new Date(Date.parse(end) - minutes * 60000).toISOString(),
      to: end,
      resourceKind: "compute",
      limit: 50,
    });
    const { rows } = await c.query(
      "explain (analyze,buffers,timing off,format json) " + query.sql,
      query.parameters,
    );
    const plan = rows[0]["QUERY PLAN"][0].Plan;
    if (process.argv.includes("--compare-tenant-filter")) {
      // Diagnostic SQL only. Keep all prices, quality states and the public paging predicate.
      assert.equal(query.parameters[0], tenant);
      let narrowed = query.sql;
      for (const predicate of ["where e.resource_key=r.id", "where e.from_at>="]) {
        assert.equal(
          narrowed.split(predicate).length,
          2,
          "Update the diagnostic against the current query",
        );
        narrowed = narrowed.replace(
          predicate,
          predicate.replace("where ", "where e.tenant_id=$1::uuid and "),
        );
      }
      function ordered(r) {
        return {
          ...r,
          charges: r.charges?.toSorted((a, b) =>
            JSON.stringify(a).localeCompare(JSON.stringify(b)),
          ),
        };
      }
      const timings = [[], []];
      for (let pass = 0; pass < 9; pass++) {
        const outputs = [];
        for (const i of pass % 2 ? [1, 0] : [0, 1]) {
          const start = performance.now();
          const { rows } = await c.query(i ? narrowed : query.sql, query.parameters);
          const elapsed = performance.now() - start;
          outputs[i] = rows.map(ordered);
          if (pass >= 2) timings[i].push(elapsed);
        }
        assert.deepEqual(outputs[0], outputs[1]);
      }
      console.log(
        JSON.stringify({
          resources,
          minutes,
          equalTenantResults: true,
          sqlMedianMs: timings.map((t) => +t.toSorted((a, b) => a - b)[3].toFixed(2)),
        }),
      );
    }
    console.log(
      JSON.stringify({
        resources,
        minutes,
        sharedReads: plan["Shared Read Blocks"],
        tempWritten: plan["Temp Written Blocks"],
        scans: scans(plan),
      }),
    );
  }
}
export async function checkSandboxAccounting(url) {
  const db = createDatabase({ connectionString: url, maxConnections: 4 });
  const c = new pg.Client({ connectionString: url });
  try {
    await c.connect();
    await checkCollector(c, db);
    await checkStatements(c, db);
  } finally {
    await db.destroy();
    await c.end();
  }
}
