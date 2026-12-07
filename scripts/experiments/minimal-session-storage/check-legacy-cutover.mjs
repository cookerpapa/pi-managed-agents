import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { mkdtemp, writeFile, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import pg from "pg";
import { createDatabase, runMigrations } from "@pi-cloud/database";
import { PostgresAttachmentStore } from "@pi-cloud/session-attachments";
import { ControlPlaneStore } from "../../../packages/control-plane/src/control-plane-store.ts";
import { createPrivateTenant } from "../../../packages/control-plane/src/tenant-administration.ts";
import {
  legacyInventory,
  retireLegacyAndInstall,
} from "../../serving/independent-session/legacy-retirement.mjs";
import { migrate } from "../../serving/independent-session/migrate.mjs";
import { testKafka } from "../../lib/test-kafka.mjs";
import { testPostgres } from "../../lib/test-postgres.mjs";

const fixture = await testPostgres({});
const dir = await mkdtemp(join(tmpdir(), "pma-retirement-"));
const db = createDatabase({ connectionString: fixture.url });
const c = new pg.Client({ connectionString: fixture.url });
let kafka;
try {
  await c.connect();
  await runMigrations(db, "up");
  const identity = await createPrivateTenant(db, {
    slug: "cutover-check",
    ownerDisplayName: "Release acceptance",
  });
  const store = new ControlPlaneStore({ database: db, ...identity });
  const project = await store.createProject({ name: "Keep workspace", source: { kind: "empty" } });
  const session = await store.createSession(
    project.projectId,
    project.workspaceId,
    "Retire history",
    "elastic",
  );
  const run = await store.acceptTurn(session.sessionId, randomUUID(), {
    prompt: "Historical input",
  });
  const plan = await legacyInventory(c);
  const attachment = randomUUID();
  await c.query(
    `insert into public.session_attachment_objects(tenant_id,id,source_work_id,state,sha256,byte_length,mime_type,write_completed_at)
   values($1,$2,$3,'ready',repeat('a',64),20,'text/plain',now())`,
    [identity.tenantId, attachment, run.runId],
  );
  await c.query(
    "insert into public.session_attachment_references(tenant_id,session_id,attachment_id) values($1,$2,$3)",
    [identity.tenantId, session.sessionId, attachment],
  );
  const path = join(dir, "legacy.json");
  await writeFile(path, JSON.stringify(plan), { mode: 0o600 });
  kafka = await testKafka({});
  const config = {
    brokers: kafka.brokers,
    url: fixture.url,
    topic: "pma.segment.cutover-check",
    partitions: 4,
    retirementPlanFile: path,
  };
  await assert.rejects(migrate({ ...config, retirementPlanFile: undefined }), /inventory/);
  await assert.rejects(migrate(config), /active|unfinished/);
  // This fixture is draining the old installation, before the first candidate Turn exists.
  await c.query(
    "update public.runs set state='cancelled',ready_at=null,settled_at=now() where id=$1",
    [run.runId],
  );
  await c.query("update sessions set state='idle' where id=$1", [session.sessionId]);
  await assert.rejects(
    retireLegacyAndInstall(c, plan, async () => {
      throw Error("injected installation failure");
    }),
    /injected installation failure/,
  );
  assert.deepEqual(await legacyInventory(c), plan);
  await migrate(config);
  await migrate(config);
  assert.deepEqual((await legacyInventory(c)).sessions, []);
  for (const [table, id] of [
    ["workspaces", project.workspaceId],
    ["users", identity.ownerUserId],
    ["model_profiles", identity.defaultModelProfileId],
  ]) {
    assert.equal((await c.query(`select from public.${table} where id=$1`, [id])).rowCount, 1);
  }
  assert.equal(
    (
      await c.query("select from session_attachment_references where attachment_id=$1", [
        attachment,
      ])
    ).rowCount,
    0,
  );
  assert.equal(
    (await c.query("select from session_attachment_objects where id=$1", [attachment])).rowCount,
    1,
  );
  const removed = [];
  const attachments = new PostgresAttachmentStore(
    db,
    { delete: async (...args) => removed.push(args) },
    db,
    "pma_segments",
  );
  assert.equal(await attachments.reap(0), 1);
  assert.equal(removed.length, 1);
  assert.equal(
    (await c.query("select from session_attachment_objects where id=$1", [attachment])).rowCount,
    0,
  );
  console.log(
    "Matched retirement: exact inventory, active-turn refusal, atomic rollback, retained identity and Workspace, reference-based blob cleanup, and retry passed.",
  );
} finally {
  await c.end();
  await db.destroy();
  await rm(dir, { recursive: true });
  await Promise.all([fixture.close(), kafka?.close()]);
}
