import { sql } from "kysely";
// Pass a clean local copy of the pinned CLIProxyAPI repository. Apply the same
// source overlays as the image in a disposable checkout, never in the source.
import assert from "node:assert/strict";
import { randomBytes } from "node:crypto";
import { execFileSync } from "node:child_process";
import { copyFile, mkdir, mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { createDatabase } from "@pi-cloud/database";
import { ModelMeteringService } from "@pi-cloud/accounting";
import { parseModelBillingPage } from "@pi-cloud/protocol";
import { migrateHistoricalFixture as migrate } from "../../serving/independent-session/migrate.mjs";
import { testPostgres } from "../../lib/test-postgres.mjs";

const source = process.argv[2];
assert(source, "Pass a local CLIProxyAPI checkout with the image's pinned commit");
const deploy = resolve("deploy/provider-gateway");
const dockerfile = await readFile(join(deploy, "Dockerfile"), "utf8");
const revision = /^ARG CLI_PROXY_SOURCE_REVISION=(\w+)$/m.exec(dockerfile)[1];
const cwd = await mkdtemp(join(tmpdir(), "gateway-receipts-"));
const fixture = await testPostgres({});
const db = createDatabase({ connectionString: fixture.url });
try {
  execFileSync("git", ["clone", "--quiet", "--no-checkout", resolve(source), cwd]);
  execFileSync("git", ["checkout", "--quiet", "--detach", revision], { cwd });
  await mkdir(join(cwd, "internal/picloudmetering"), { recursive: true });
  for (const name of ["metering.go", "metering_journal.go", "metering_test.go"])
    await copyFile(join(deploy, name), join(cwd, "internal/picloudmetering", name));
  await copyFile(
    join(deploy, "usage_capture.go"),
    join(cwd, "sdk/cliproxy/usage/picloud_capture.go"),
  );
  await copyFile(
    join(deploy, "usage_capture_stream.go"),
    join(cwd, "sdk/cliproxy/auth/usage_capture_stream.go"),
  );
  execFileSync("git", ["apply", join(deploy, "metering.patch")], { cwd });

  const password = randomBytes(48).toString("base64url");
  const receiptPasswordFile = join(cwd, "fixture-password");
  await writeFile(receiptPasswordFile, password, { mode: 0o600 });
  const config = {
    url: fixture.url,
    topic: "pma.segment.fixture",
    partitions: 4,
    receiptPasswordFile,
  };
  // A preexisting login of the same name must keep its authority and password.
  await sql`create role pma_model_receipts nologin`.execute(db);
  await assert.rejects(migrate(config), /already managed outside this installation/);
  await sql`drop role pma_model_receipts`.execute(db);
  await migrate(config);
  await migrate(config);
  const writer = new URL(fixture.url);
  writer.username = "pma_model_receipts";
  writer.password = password;
  execFileSync("go", ["test", "./internal/picloudmetering", "-count=1"], {
    cwd,
    env: { ...process.env, PMA_TEST_RECEIPT_DSN: writer.href },
    stdio: "inherit",
  });
  const events = await db
    .selectFrom("model_metering_events")
    .select(["kind", "valuation"])
    .execute();
  assert.deepEqual(
    events.map((e) => e.kind).sort(),
    [
      "started",
      "attempt",
      "usage",
      "finished",
      "started",
      "attempt",
      "usage",
      "finished",
      "started",
      "interrupted",
    ].sort(),
  );
  assert(events.every((e) => e.valuation === null));
  const meter = new ModelMeteringService(db);
  const [owner] = await db
    .selectFrom("model_invocations")
    .select("tenant_id")
    .innerJoin("model_metering_events", "invocation_id", "model_invocations.id")
    .where("kind", "=", "usage")
    .execute();
  const options = { from: "2000-01-01", to: "2100-01-01", limit: 10 };
  const reports = async () =>
    parseModelBillingPage(await meter.list(owner.tenant_id, options)).items;
  let rows = await reports();
  assert.equal(rows.length, 2);
  assert(rows.every((r) => r.usage[0].valuation.customer.reason === "valuation_pending"));
  assert.equal(await meter.valuePending(), 2);
  assert.equal(await meter.valuePending(), 0);
  rows = await reports();
  assert.equal(new Set(rows.map((r) => r.context.runId)).size, 1);
  assert.deepEqual(
    rows
      .map((r) => [
        r.context.execution.fencingToken,
        r.usage[0].usage.tokens.total,
        r.usage[0].eligibility.state,
      ])
      .sort(),
    [
      [1, 7, "pending"],
      [2, 10, "pending"],
    ],
  );
  console.log(
    "Ten distinct gateway facts committed without Metering; both generations retained, lost acknowledgements deduplicated, two valuations applied once.",
  );
} finally {
  await db.destroy();
  await fixture.close();
  await rm(cwd, { recursive: true, force: true });
}
