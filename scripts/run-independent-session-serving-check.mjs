import { browserPosition } from "./experiments/minimal-session-storage/check-stop-position.mjs";
import { installationVersion, paths } from "./serving/independent-session/config.mjs";
import WebSocket from "ws";
import { independentSessionImages } from "./lib/independent-session-images.mjs";
// Isolated database and RF3 brokers; the only external dependency is the
// explicitly configured provider. No credentials, prompts or responses are reported.
import assert from "node:assert/strict";
import { execFileSync, spawnSync } from "node:child_process";
import { randomUUID, randomBytes, randomInt, scryptSync, createHash } from "node:crypto";
import { mkdtemp, chmod, writeFile, readFile, rm } from "node:fs/promises";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import { tmpdir } from "node:os";
import { setTimeout as delay } from "node:timers/promises";
import { createServer } from "node:net";
import pg from "pg";
import kafkaNative from "@confluentinc/kafka-javascript";
import { httpMcpFixture } from "../packages/control-plane/test/mcp/http-fixture.ts";
import { McpConnectionService } from "../packages/control-plane/src/mcp/connection-service.ts";
import { McpCredentialVault } from "../packages/control-plane/src/mcp/credential-vault.ts";
import { SESSION_LOG_KAFKA_BATCH_BYTES } from "@pi-cloud/protocol";
import { createDatabase } from "@pi-cloud/database";
import { createPrivateTenant } from "../packages/control-plane/src/tenant-administration.ts";
import { PiCloudApi } from "../packages/web-ui/src/api.ts";
import { kafkaProducerLane } from "@pi-cloud/runtime-core/kafka-accepted-fact";
import { testPostgres } from "./lib/test-postgres.mjs";
import { distribution } from "./lib/runtime-load-scheduler.mjs";
import { createUnsettledTurnIndex } from "./experiments/minimal-session-storage/independent-session-leases.mjs";
import { checkTerminalOrder } from "./experiments/minimal-session-storage/check-terminal-order.mjs";
import { defaultSessionClaimBatch } from "./experiments/minimal-session-storage/segment-wake.mjs";
import {
  checkStreamHandoff,
  checkStreamReplay,
} from "./experiments/minimal-session-storage/check-stream-handoff.mjs";
import {
  checkScheduledSteer,
  checkServingTurnReferences,
  checkServingSessionDefaults,
} from "./experiments/minimal-session-storage/check-serving-turn-references.mjs";
import { servingLoadFixture } from "./serving/independent-session/load-fixture.mjs";
import { withChromePage } from "./lib/chrome-cdp.mjs";
import { testKafka } from "./lib/test-kafka.mjs";
const machineFaultRecovery = process.argv.includes("--machine-fault-recovery");
const machineFaultHandoff =
  machineFaultRecovery && process.argv.includes("--machine-fault-handoff");
const tag = process.argv[2],
  load = process.argv[3] === "--load",
  browserFixture = process.argv.includes("--browser-fixture"),
  capacity = load
    ? Number(process.env.PI_CLOUD_CHECK_WORKER_SLOTS ?? (machineFaultRecovery ? 1 : 64))
    : 4;
if (!Number.isSafeInteger(capacity) || capacity < 1 || capacity > 64)
  throw Error("Invalid load Worker capacity");
const mixed = load && process.argv.includes("--mixed");
const cutoverCheck = process.argv.includes("--verify-observer-cutover");
const observerPredecessor = process.env.PI_CLOUD_CHECK_OBSERVER_PREVIOUS_IMAGE;
if (cutoverCheck && !/^[a-z0-9][a-z0-9_.-]{0,90}$/.test(observerPredecessor ?? ""))
  throw Error(
    "Specify PI_CLOUD_CHECK_OBSERVER_PREVIOUS_IMAGE for checks that exercise the v66 predecessor",
  );
let servingTag = cutoverCheck ? observerPredecessor : tag;
let unified = !cutoverCheck;
const profileClaims = load && process.argv.includes("--profile-claims");
const probe = "scripts/experiments/minimal-session-storage/claim-timing-probe.mjs";
let provider = process.env.PI_CLOUD_PROVIDER_GATEWAY_URL,
  keyFile = process.env.PI_CLOUD_PROVIDER_GATEWAY_API_KEY_FILE;
if (!tag || (!load && !browserFixture && (!provider || !keyFile)))
  throw Error("Specify the image tag and upstream URL/key file");
const clean = [],
  names = [],
  suffix = randomUUID().slice(0, 8),
  topic = "pma.segment." + suffix,
  partitions = 4;
// These addresses are handed to child processes later. A port chosen from
// the host's outbound ephemeral pool can become a client socket in between.
const firstPort = randomInt(16000, 32000);
let attemptedPorts = 0;
async function port() {
  while (attemptedPorts < 16000) {
    const candidate = 16000 + ((firstPort - 16000 + attemptedPorts++) % 16000);
    const server = createServer();
    try {
      await new Promise((resolve, reject) => {
        server.once("error", reject);
        server.listen(candidate, "127.0.0.1", resolve);
      });
    } catch (error) {
      if (error.code === "EADDRINUSE") continue;
      throw error;
    }
    await new Promise((resolve) => server.close(resolve));
    return candidate;
  }
  throw Error("No local port available for the serving fixture");
}
async function until(label, fn, ms = 120000) {
  const end = Date.now() + ms;
  while (Date.now() < end) {
    const v = await fn();
    if (v) return v;
    await delay(200);
  }
  throw Error("Timed out: " + label);
}
const docker = (args, options = {}) =>
  execFileSync("docker", args, { encoding: "utf8", ...options });
try {
  const profileSql = mixed && process.argv.includes("--profile-projection-sql");
  const profileQueue = process.argv.includes("--profile-terminal-queue");
  assert(!profileQueue || (mixed && !profileSql), "Profile the mixed queue separately from SQL");
  const profileMessages = process.argv.includes("--profile-message-queue");
  const queueRecords = Number(process.env.PI_CLOUD_CHECK_QUEUE_RECORDS ?? 256);
  assert(
    !profileMessages ||
      (mixed &&
        !profileSql &&
        !profileQueue &&
        process.argv.includes("--native-partition-queues") &&
        [256, 1024].includes(queueRecords)),
    "Use a separate native queue capacity comparison",
  );
  const pgFix = await testPostgres(
    {},
    { statementStats: profileSql, crashable: process.argv.includes("--control-seal-observation") },
  );
  clean.push(() => pgFix.close());
  if (load && process.env.PI_CLOUD_CHECK_PG_CPUS)
    await pgFix.setCpuLimit(Number(process.env.PI_CLOUD_CHECK_PG_CPUS));
  const kafka = await testKafka({});
  clean.push(() => kafka.close());
  const tmp = await mkdtemp(join(tmpdir(), "pma-serving-"));
  clean.push(() => rm(tmp, { recursive: true, force: true }));
  await chmod(tmp, 0o711);
  const config = {
    DATABASE_URL_FILE: "/run/pma/database",
    PI_CLOUD_SEGMENT_TOPIC: topic,
    PI_CLOUD_SEGMENT_PARTITIONS: String(partitions),
    PI_CLOUD_KAFKA_BROKERS: kafka.brokers.join(","),
  };
  async function file(name, contents) {
    const f = join(tmp, name);
    await writeFile(f, contents, { mode: 0o400 });
    return f;
  }
  const dbFile = await file("database", pgFix.url),
    management = await file("management", randomBytes(40).toString("base64url")),
    enroll = await file("enroll", randomBytes(40).toString("base64url"));
  let fake;
  const offeredDirectories = [];
  const pictureCheck = process.argv.includes("--workspace-image-reply");
  let picture, imageFixture, imageKey;
  const sightings = [];
  const retryText = process.argv.includes("--model-stream-retry") ? "今天是个好" : undefined;
  const retryInputs = [];
  const skillHandoff = process.argv.includes("--skill-proposal-handoff");
  const skillCheck = process.argv.includes("--skill-read") || skillHandoff;
  if (pictureCheck || skillCheck || process.argv.includes("--scoped-directories")) {
    const { testImageStore } = await import("./lib/test-image-store.mjs");
    const { fixturePng } = await import("./lib/fixture-png.mjs");
    if (pictureCheck) picture = fixturePng(1200);
    imageFixture = await testImageStore();
    clean.push(() => imageFixture.close());
    const { accessKeyId, secretAccessKey } = imageFixture.options;
    imageKey = await file("image-key", JSON.stringify({ accessKeyId, secretAccessKey }));
  }
  if (load || browserFixture) {
    const key = randomBytes(32).toString("hex");
    fake = await servingLoadFixture(
      key,
      process.argv.includes("--scoped-directories") ||
        process.argv.includes("--stop-after-loss") ||
        process.argv.includes("--workspace-first-binding") ||
        process.argv.includes("--mcp-inflight-handoff") ||
        process.argv.includes("--mcp-selection")
        ? (body) => {
            // Retain only the fixture's tool names and whether its synthetic Skill was shown.
            offeredDirectories.push({
              tools: body.tools?.map((t) => t.name) ?? [],
              changedMcp:
                body.tools
                  ?.filter((t) => t.description?.includes("MCP service address changed"))
                  .map((t) => t.name) ?? [],
              skill: JSON.stringify(body).includes("SCOPED_SKILL_CHECK"),
              stoppedToolUnknown: JSON.stringify(body.input).includes(
                "The execution result is unknown",
              ),
              sawInterrupted: JSON.stringify(body.input).includes("PMA_DONE handoff_text"),
              interruptedCopies:
                JSON.stringify(body.input).split("PMA_DONE handoff_text").length - 1,
              incremental: !!body.previous_response_id,
              sawUnknownMcp: JSON.stringify(body.input).includes(
                "result was recorded. The operation may have run",
              ),
              sawOriginalMcp: JSON.stringify(body.input).includes("RECOVER_ORIGINAL_MCP"),
            });
          }
        : retryText
          ? (body) => retryInputs.push({ input: body.input, previous: body.previous_response_id })
          : pictureCheck
            ? (body) => sightings.push(JSON.stringify(body.input).includes(picture))
            : undefined,
      {
        rejectFirstRequest: process.argv.includes("--after-failed-turn"),
        interruptFirstText: retryText,
      },
    );
    clean.push(() => fake.close());
    provider = fake.url;
    keyFile = await file("load-key", key);
  }
  const mount = (host, name) => [
    "--mount",
    "type=bind,src=" + host + ",dst=/run/pma/" + name + ",readonly",
  ];
  const mgEnv = { PI_CLOUD_SUPERVISOR_MANAGEMENT_TOKEN_FILE: "/run/pma/management" },
    enEnv = { PI_CLOUD_SUPERVISOR_ENROLLMENT_TOKEN_FILE: "/run/pma/enroll" };
  const matchedControl = process.env.PI_CLOUD_CHECK_CONTROL_IMAGE;
  const matchedWorker = process.env.PI_CLOUD_CHECK_WORKER_IMAGE;
  assert(Boolean(matchedControl) === Boolean(matchedWorker), "Specify both matched role images");
  function role(name, roleName, env, files, command = [], imageTag = servingTag) {
    const spec = independentSessionImages.find(([role]) => role === roleName);
    const matched =
      spec && imageTag === tag && (spec[1] === "worker" ? matchedWorker : matchedControl);
    const label = "pma-" + name + "-" + suffix;
    docker([
      "run",
      "-d",
      "--network",
      "host",
      "--add-host",
      "pma-segment-" + suffix + "-0:127.0.0.1",
      "--add-host",
      "pma-segment-" + suffix + "-1:127.0.0.1",
      "--name",
      label,
      "--user",
      process.getuid() + ":" + process.getgid(),
      ...Object.entries({ ...config, ...env }).flatMap(([k, v]) => ["-e", k + "=" + v]),
      ...(imageFixture && ["worker", "api", "tool-host"].includes(roleName)
        ? [
            "-e",
            "PI_CLOUD_IMAGE_S3_ENDPOINT=" + imageFixture.options.endpoint,
            "-e",
            "PI_CLOUD_IMAGE_S3_BUCKET=" + imageFixture.options.bucket,
            "-e",
            "PI_CLOUD_IMAGE_S3_CREDENTIALS_FILE=/run/pma/image-key",
            ...mount(imageKey, "image-key"),
          ]
        : []),
      ...mount(dbFile, "database"),
      ...files,
      (roleName === "projector" &&
        imageTag === tag &&
        process.env.PI_CLOUD_CHECK_PROJECTOR_IMAGE) ||
        matched ||
        "pi-managed-agents/segment-" + roleName + ":" + imageTag,
      ...(matched && !command.length ? ["/app/" + spec[2]] : command),
    ]);
    names.push(label);
    clean.push(() => docker(["rm", "-f", label]));
    return label;
  }
  const priorImage = process.env.PI_CLOUD_CHECK_QUEUE_UPGRADE_FROM;
  if (priorImage) assert(/^[a-z0-9][a-z0-9_.-]{0,90}$/.test(priorImage));
  const migration = role(
    "migration",
    "migrate",
    priorImage &&
      !process.argv.includes("--resource-upgrade") &&
      !process.argv.includes("--prune-upgrade") &&
      !process.argv.includes("--agent-revision-upgrade") &&
      !process.argv.includes("--conversation-id-upgrade") &&
      !process.argv.includes("--dedicated-identity-upgrade") &&
      !process.argv.includes("--session-merge-upgrade") &&
      !process.argv.includes("--session-state-upgrade") &&
      !process.argv.includes("--parent-call-id-upgrade") &&
      !process.argv.includes("--directory-recovery-upgrade") &&
      !process.argv.includes("--machine-fault-upgrade") &&
      !process.argv.includes("--sidebar-activity") &&
      !process.argv.includes("--mailbox-upgrade") &&
      !process.argv.includes("--binding-upgrade") &&
      !process.argv.includes("--receipt-upgrade") &&
      !process.argv.includes("--retired-fence-upgrade") &&
      !process.argv.includes("--native-tool-intent-upgrade") &&
      !process.argv.includes("--attachment-read-upgrade")
      ? { PI_CLOUD_SEGMENT_TOPIC: topic + "-prior" }
      : {},
    [],
    [],
    priorImage ?? servingTag,
  );
  const exit = docker(["wait", migration]).trim();
  assert.equal(exit, "0", "migration failed");
  const db = createDatabase({ connectionString: pgFix.url });
  clean.push(() => db.destroy());
  const pool = new pg.Pool({ connectionString: pgFix.url });
  clean.push(() => pool.end());
  const receiptGateway = load && process.argv.includes("--gateway-receipts");
  if (receiptGateway) {
    const { startReceiptGateway } =
      await import("./experiments/minimal-session-storage/check-serving-gateway-receipts.mjs");
    const gateway = await startReceiptGateway({
      image: process.env.PI_CLOUD_CHECK_PROVIDER_IMAGE,
      tmp,
      docker,
      clean,
      db,
      pgUrl: pgFix.url,
      upstream: fake.upstreamUrl,
      upstreamKeyFile: keyFile,
      port: await port(),
      until,
      modelId: process.env.PI_CLOUD_CHECK_MODEL ?? "gpt-6.1-sol",
    });
    provider = gateway.url;
    keyFile = gateway.keyFile;
  }
  const {
    rows: [{ installed: claimIndexInstalled }],
  } = await pool.query(
    "select exists(select from pg_index where indexrelid=to_regclass('pma_segments.turns_unsettled_by_session') and indisvalid) as installed",
  );
  // Allows the historical serving images to participate in the same A/B study.
  const indexStudy = load && process.argv.includes("--index-unsettled") && !claimIndexInstalled;
  if (indexStudy) {
    const c = await pool.connect();
    try {
      await c.query("begin");
      await c.query("set local search_path=pma_segments,public");
      await createUnsettledTurnIndex(c);
      await c.query("commit");
    } catch (e) {
      await c.query("rollback");
      throw e;
    } finally {
      c.release();
    }
  }
  const pass = randomBytes(26).toString("base64url"),
    salt = randomBytes(16).toString("base64url"),
    username = "canary-" + suffix;
  const identity = await createPrivateTenant(db, {
    slug: "serving-" + suffix,
    ownerDisplayName: "Staging",
    webAccount: {
      username,
      role: "owner",
      passwordSalt: salt,
      passwordHash: scryptSync(pass, salt, 32, { N: 16384, r: 8, p: 1 }).toString("base64url"),
      scryptN: 16384,
      scryptR: 8,
      scryptP: 1,
    },
    initialModel: {
      provider: "openai-codex",
      modelId: process.env.PI_CLOUD_CHECK_MODEL ?? "gpt-6.1-sol",
    },
  });
  const operator = await createPrivateTenant(db, {
    slug: "operator-" + suffix,
    ownerDisplayName: "Staging operator",
  });
  if (priorImage) {
    const { registerTestWorker } =
      await import("../packages/control-plane/test/fixtures/registered-worker.ts");
    const owner = randomUUID(),
      boot = randomUUID(),
      logical = randomUUID(),
      first = randomUUID(),
      second = randomUUID(),
      input = randomUUID();
    await db
      .insertInto("workers")
      .values({
        id: owner,
        supervisor_id: owner,
        boot_id: boot,
        state: "ready",
        max_concurrent_sessions: 1,
      })
      .execute();
    await registerTestWorker(db, owner);
    const c = await pool.connect();
    try {
      await c.query("set search_path=pma_segments,public");
      const before = (await c.query("select version from installation")).rows[0].version;
      if (before === 81 && process.argv.includes("--native-tool-intent-upgrade")) {
        await c.query("insert into flows(tenant_id,flow_id) values($1,$2)", [
          identity.tenantId,
          logical,
        ]);
        const tool = (ordinal) => ({
          ordinal,
          conversationId: 1,
          taskId: 20 + ordinal,
          assistantEntry: 10,
          operationId: randomUUID(),
          nativeCallId: `call-${ordinal}`,
          toolName: "bash",
          sequence: 1,
        });
        const active = {
          ...tool(1),
          delivery: { sourceId: randomUUID(), scope: { sessionId: logical } },
        };
        const archived = tool(3);
        const body = JSON.stringify({
          writes: [active, archived].map((i) => ({
            ordinal: i.ordinal,
            write: {
              type: "task",
              value: { id: i.taskId, conversationId: 1, kind: "pi.tool" },
            },
          })),
        });
        const native = { conversation: 1, role: "pi.native", ordinal: -1, content: body };
        const old = [
          native,
          ...[active, archived].map((i) => ({
            conversation: 1,
            role: "pma.tool-intent",
            ordinal: i.ordinal,
            task: i.taskId,
            assistant: i.assistantEntry,
            content: JSON.stringify(
              Object.fromEntries(Object.entries(i).filter(([key]) => key !== "ordinal")),
            ),
          })),
        ];
        const append = (offset, rows) =>
          c.query("select * from project_flow_frames($1,0,$2::jsonb)", [
            topic,
            JSON.stringify([
              {
                offset,
                generation: 1,
                ops: [
                  { kind: "message", args: [identity.tenantId, logical, 1, JSON.stringify(rows)] },
                ],
              },
            ]),
          ]);
        await append(100, old);
        const read = () =>
          c.query(
            `select source_offset::int as offset,ordinal,content::jsonb as intent
          from chat_history_records where tenant_id=$1 and flow_id=$2 order by ordinal`,
            [identity.tenantId, logical],
          );
        const expected = (await read()).rows;
        const upgrade = (label) => {
          const name = role(label, "migrate", {}, []);
          const status = docker(["wait", name]).trim();
          if (status !== "0" && label.startsWith("drained")) console.error(docker(["logs", name]));
          return status;
        };
        assert.notEqual(upgrade("live-native-tool-intent-guard"), "0");
        assert.equal((await c.query("select version from installation")).rows[0].version, 81);
        await c.query(
          "update public.supervisor_connections set state='expired',close_reason='heartbeat_timeout',closed_at=clock_timestamp() where worker_id=$1",
          [owner],
        );
        assert.equal(upgrade("drained-native-tool-intent-upgrade"), "0");
        assert.equal(
          (await c.query("select version from installation")).rows[0].version,
          installationVersion,
        );
        assert.deepEqual((await read()).rows, expected);
        const physical = await c.query(
          `select role,message_history_body(content) as body from messages
          where tenant_id=$1 and flow_id=$2`,
          [identity.tenantId, logical],
        );
        assert.deepEqual(physical.rows, [{ role: "pi.native", body }]);
        await append(101, [
          { ...native, tool_intents: [active, { ...archived, delivery: active.delivery }] },
        ]);
        assert.deepEqual((await read()).rows, expected);
        const observed = await c.query(
          "select ordinal from tool_observations where flow_id=$1 order by ordinal",
          [logical],
        );
        assert.deepEqual(observed.rows, [{ ordinal: 1 }]);
        // The migration fixture wrote PG positions directly. Remove them before
        // starting a Projector on the real, initially empty Session topic.
        await c.query("delete from messages where tenant_id=$1 and flow_id=$2", [
          identity.tenantId,
          logical,
        ]);
        await c.query("delete from flows where tenant_id=$1 and flow_id=$2", [
          identity.tenantId,
          logical,
        ]);
        console.log(
          JSON.stringify({
            event: "native_tool_intent_upgrade",
            from: before,
            to: installationVersion,
            oldRows: old.length,
            newRows: physical.rowCount,
          }),
        );
      } else if (before === 63 && process.argv.includes("--machine-fault-upgrade")) {
        await c.query(
          "update public.supervisor_connections set state='expired',close_reason='heartbeat_timeout',closed_at=clock_timestamp() where worker_id=$1 and state='active'",
          [owner],
        );
        const name = role("machine-v63", "migrate", {}, []);
        const status = docker(["wait", name]).trim();
        if (status !== "0") console.error(docker(["logs", name]));
        assert.equal(status, "0");
      } else if (before === 62 && process.argv.includes("--directory-recovery-upgrade")) {
        const { checkDirectoryRecoveryUpgrade } =
          await import("./experiments/minimal-session-storage/check-directory-recovery.mjs");
        await checkDirectoryRecoveryUpgrade({
          c,
          identity,
          owner,
          migrate: (label) => {
            const name = role(label, "migrate", {}, []);
            const status = docker(["wait", name]).trim();
            if (status !== "0") console.error(docker(["logs", name]));
            return status;
          },
        });
      } else if (before === 61 && process.argv.includes("--parent-call-id-upgrade")) {
        const { checkParentCallIdUpgrade } =
          await import("./experiments/minimal-session-storage/check-session-merge-upgrade.mjs");
        await checkParentCallIdUpgrade({
          c,
          identity,
          owner,
          migrate: (label) => {
            const name = role(label, "migrate", {}, []);
            const status = docker(["wait", name]).trim();
            if (label === "drained-v61" && status !== "0") console.error(docker(["logs", name]));
            return status;
          },
        });
      } else if (before === 60 && process.argv.includes("--session-state-upgrade")) {
        const { checkSessionStateUpgrade } =
          await import("./experiments/minimal-session-storage/check-session-merge-upgrade.mjs");
        await checkSessionStateUpgrade({
          c,
          identity,
          owner,
          migrate: (label) => {
            const name = role(label, "migrate", {}, []);
            const status = docker(["wait", name]).trim();
            if (label === "drained-v60" && status !== "0") console.error(docker(["logs", name]));
            return status;
          },
        });
      } else if (before === 58 && process.argv.includes("--session-merge-upgrade")) {
        const { checkSessionMergeUpgrade } =
          await import("./experiments/minimal-session-storage/check-session-merge-upgrade.mjs");
        await checkSessionMergeUpgrade({
          c,
          db,
          identity,
          owner,
          migrate: (label) => {
            const name = role(label, "migrate", {}, []);
            const status = docker(["wait", name]).trim();
            if (label === "drained-v58" && status !== "0") console.error(docker(["logs", name]));
            return status;
          },
        });
      } else if (before === 57 && process.argv.includes("--dedicated-identity-upgrade")) {
        const { checkDedicatedIdentityUpgrade } =
          await import("./experiments/minimal-session-storage/check-reviewed-history-upgrade.mjs");
        await checkDedicatedIdentityUpgrade({
          c,
          db,
          identity,
          owner,
          migrate: (label) => docker(["wait", role(label, "migrate", {}, [])]).trim(),
        });
      } else if (
        (before === 56 && process.argv.includes("--conversation-id-upgrade")) ||
        (before === 55 && process.argv.includes("--agent-revision-upgrade"))
      ) {
        const { checkSessionIdentityColumnUpgrade } =
          await import("./experiments/minimal-session-storage/check-reviewed-history-upgrade.mjs");
        await checkSessionIdentityColumnUpgrade({
          c,
          db,
          identity,
          owner,
          fromVersion: before,
          migrate: (label) => {
            const name = role(label, "migrate", {}, []);
            const status = docker(["wait", name]).trim();
            if (label === `drained-v${before}` && status !== "0")
              console.error(docker(["logs", name]));
            return status;
          },
        });
      } else if (before === 54 && process.argv.includes("--sidebar-activity")) {
        const { checkActivityUpgrade } =
          await import("./experiments/minimal-session-storage/check-sidebar-activity.mjs");
        await checkActivityUpgrade({
          c,
          db,
          identity,
          owner,
          migrate: (label) => docker(["wait", role(label, "migrate", {}, [])]).trim(),
        });
      } else if (before === 53 && process.argv.includes("--prune-upgrade")) {
        const { checkBindingTimeUpgrade } =
          await import("./experiments/minimal-session-storage/check-reviewed-history-upgrade.mjs");
        await checkBindingTimeUpgrade({
          c,
          db,
          identity,
          owner,
          migrate: (label) => docker(["wait", role(label, "migrate", {}, [])]).trim(),
        });
      } else if (before === 52 && process.argv.includes("--prune-upgrade")) {
        const { checkPublicCounterUpgrade } =
          await import("./experiments/minimal-session-storage/check-reviewed-history-upgrade.mjs");
        await checkPublicCounterUpgrade({
          c,
          db,
          identity,
          owner,
          migrate: (label) => docker(["wait", role(label, "migrate", {}, [])]).trim(),
        });
      } else if (before === 51 && process.argv.includes("--prune-upgrade")) {
        const { checkReviewedHistoryUpgrade } =
          await import("./experiments/minimal-session-storage/check-reviewed-history-upgrade.mjs");
        await checkReviewedHistoryUpgrade({
          client: c,
          db,
          identity,
          owner,
          migrate: (label) => {
            const name = role(label, "migrate", {}, []),
              status = docker(["wait", name]).trim();
            if (label === "drained-v51" && status !== "0") console.error(docker(["logs", name]));
            return status;
          },
        });
      } else if (before === 50 && process.argv.includes("--prune-upgrade")) {
        const { checkPruneFloorUpgrade } =
          await import("./experiments/minimal-session-storage/check-prune-floor-upgrade.mjs");
        await checkPruneFloorUpgrade({
          client: c,
          db,
          identity,
          owner,
          migrate: (label) => docker(["wait", role(label, "migrate", {}, [])]).trim(),
        });
      } else if (before === 49 && process.argv.includes("--prune-upgrade")) {
        const { ExecutionLogTopic } =
          await import("../packages/runtime-core/src/execution-log-topic.ts");
        const { KafkaWorkerProducer } = await import("@pi-cloud/event-log");
        const { kafkaProducerLane } = await import("@pi-cloud/runtime-core/kafka-accepted-fact");
        const { encodeWorkspaceFact } =
          await import("./experiments/minimal-session-storage/workspace-operations.mjs");
        const source = new ExecutionLogTopic(
          {
            brokers: kafka.brokers,
            topic,
            partitions,
            replicas: 3,
            independentSessionLog: true,
            clientId: "legacy-prune-fixture",
          },
          7 * 24 * 60 * 60 * 1000,
        );
        const producer = new KafkaWorkerProducer({
          brokers: kafka.brokers,
          topic,
          independentSessionLog: true,
          clientId: "legacy-finished-fixture",
        });
        const part = kafkaProducerLane(logical, partitions);
        try {
          await source.start();
          await producer.start();
          const scope = {
            tenantId: identity.tenantId,
            sessionId: logical,
            piSessionId: logical,
            turnId: first,
            writerId: owner,
            fencingToken: 1,
          };
          const fact = {
            kind: "work_finished",
            scope,
            factId: randomUUID(),
            agentId: "root",
            occurredAt: new Date().toISOString(),
            baseSequence: 0,
            nativeSequence: 0,
            terminal: { type: "turn.completed", payload: { stopReason: "stop" } },
          };
          await producer.append(part, {
            sessionId: logical,
            factId: fact.factId,
            value: encodeWorkspaceFact(fact),
          });
          await c.query("insert into flows(tenant_id,flow_id) values($1,$2)", [
            identity.tenantId,
            logical,
          ]);
          await c.query("insert into fork_gc(tenant_id,flow_id) values($1,$2)", [
            identity.tenantId,
            logical,
          ]);
          await c.query(
            "update public.supervisor_connections set expires_at=clock_timestamp()+interval '2 minutes' where worker_id=$1 and state='active'",
            [owner],
          );
          assert.notEqual(docker(["wait", role("undrained-v49", "migrate", {}, [])]).trim(), "0");
          assert.equal((await c.query("select version from installation")).rows[0].version, 49);
          await c.query(
            "update public.supervisor_connections set state='expired',close_reason='heartbeat_timeout',closed_at=clock_timestamp() where worker_id=$1 and state='active'",
            [owner],
          );
          const upgraded = role("drained-v49", "migrate", {}, []);
          assert.equal(docker(["wait", upgraded]).trim(), "0", docker(["logs", upgraded]));
          const { rows } = await c.query(
            "select source_id,partition,through_offset from prune_gc_bounds where flow_id=$1",
            [logical],
          );
          assert.deepEqual(rows, [
            { source_id: await source.identity(), partition: part, through_offset: "0" },
          ]);
          assert.equal(
            (await c.query("select version from installation")).rows[0].version,
            installationVersion,
          );
          console.log("v49 prune upgrade preserved outstanding GC and required writer drain");
        } finally {
          await producer.close();
          await source.close();
        }
      } else if (before === 48 && process.argv.includes("--resource-upgrade")) {
        await c.query(
          "update public.supervisor_connections set expires_at=clock_timestamp()+interval '2 minutes' where worker_id=$1 and state='active'",
          [owner],
        );
        assert.notEqual(docker(["wait", role("live-v48", "migrate", {}, [])]).trim(), "0");
        assert.equal((await c.query("select version from installation")).rows[0].version, 48);
        await c.query(
          "update public.supervisor_connections set state='expired',close_reason='heartbeat_timeout',closed_at=clock_timestamp() where worker_id=$1 and state='active'",
          [owner],
        );
        assert.equal(docker(["wait", role("drained-v48", "migrate", {}, [])]).trim(), "0");
        assert.equal(
          (await c.query("select version from installation")).rows[0].version,
          installationVersion,
        );
        await c.query("select due_at from elastic_turn_uses limit 0");
        console.log("drained_v48_resource_upgrade_passed");
      } else if (before === 47 && process.argv.includes("--mailbox-upgrade")) {
        assert.equal(
          (
            await c.query(
              "select to_regclass('public.subagent_supervisor_requests') is not null present",
            )
          ).rows[0].present,
          true,
        );
        await c.query("select run_id,turn_id from public.active_execution_scopes limit 0");
        await c.query(
          "create role scope_column_reader; grant select(turn_id,run_id) on public.active_execution_scopes to scope_column_reader with grant option",
        );
        await c.query(
          "update public.supervisor_connections set expires_at=clock_timestamp()+interval '2 minutes' where worker_id=$1 and state='active'",
          [owner],
        );
        assert.notEqual(docker(["wait", role("undrained-v47", "migrate", {}, [])]).trim(), "0");
        assert.equal((await c.query("select version from installation")).rows[0].version, 47);
        await c.query("select run_id from public.active_execution_scopes limit 0");
        await c.query(
          "update public.supervisor_connections set state='expired',close_reason='heartbeat_timeout',closed_at=clock_timestamp() where worker_id=$1 and state='active'",
          [owner],
        );
        assert.equal(docker(["wait", role("scope-upgrade", "migrate", {}, [])]).trim(), "0");
        assert.equal(
          (await c.query("select version from installation")).rows[0].version,
          installationVersion,
        );
        assert.deepEqual(
          (
            await c.query(
              "select has_column_privilege('scope_column_reader','public.active_execution_scopes','turn_id','select with grant option') allowed,has_column_privilege('scope_column_reader','public.active_execution_scopes','lease_id','select') overbroad",
            )
          ).rows,
          [{ allowed: true, overbroad: false }],
        );
        console.log("drained_v47_scope_upgrade_passed");
      } else if (before === 46 && process.argv.includes("--mailbox-upgrade")) {
        await c.query(
          "update public.supervisor_connections set expires_at=clock_timestamp()+interval '2 minutes' where worker_id=$1 and state='active'",
          [owner],
        );
        assert.notEqual(docker(["wait", role("undrained-v46", "migrate", {}, [])]).trim(), "0");
        assert.equal((await c.query("select version from installation")).rows[0].version, 46);
        await c.query(
          "update public.supervisor_connections set state='expired',close_reason='heartbeat_timeout',closed_at=clock_timestamp() where worker_id=$1 and state='active'",
          [owner],
        );
        assert.equal(docker(["wait", role("management-upgrade", "migrate", {}, [])]).trim(), "0");
        assert.equal(
          (await c.query("select version from installation")).rows[0].version,
          installationVersion,
        );
        assert(
          (
            await c.query(
              "select 1 from pg_constraint where conrelid='public.outbox'::regclass and conname='outbox_session_management'",
            )
          ).rowCount,
        );
        console.log("drained_v46_session_management_upgrade_passed");
      } else if (before === 45 && process.argv.includes("--mailbox-upgrade")) {
        await c.query(
          "update public.supervisor_connections set expires_at=clock_timestamp()+interval '2 minutes' where worker_id=$1 and state='active'",
          [owner],
        );
        assert.notEqual(docker(["wait", role("undrained-v45", "migrate", {}, [])]).trim(), "0");
        assert.equal((await c.query("select version from installation")).rows[0].version, 45);
        await c.query(
          "update public.supervisor_connections set state='expired',close_reason='heartbeat_timeout',closed_at=clock_timestamp() where worker_id=$1 and state='active'",
          [owner],
        );
        assert.equal(
          docker(["wait", role("position-stop-upgrade", "migrate", {}, [])]).trim(),
          "0",
        );
        assert.equal(
          (
            await c.query(
              "select to_regclass('pma_segments.session_stop_request') as old,version from installation",
            )
          ).rows[0].old,
          null,
        );
        assert.equal(
          (await c.query("select version from installation")).rows[0].version,
          installationVersion,
        );
        console.log("drained_v45_position_stop_upgrade_passed");
      } else if (before === 44 && process.argv.includes("--mailbox-upgrade")) {
        await c.query("insert into flows(tenant_id,flow_id) values($1,$2)", [
          identity.tenantId,
          logical,
        ]);
        await c.query(
          "insert into sessions(tenant_id,id,flow_id,family_id,agent_name,agent_mail_paused) values($1,$2,$2,$2,'root',true)",
          [identity.tenantId, logical],
        );
        await c.query(
          "update public.supervisor_connections set expires_at=clock_timestamp()+interval '2 minutes' where worker_id=$1 and state='active'",
          [owner],
        );
        assert.notEqual(docker(["wait", role("undrained-v44", "migrate", {}, [])]).trim(), "0");
        assert.equal((await c.query("select version from installation")).rows[0].version, 44);
        await c.query(
          "update public.supervisor_connections set state='expired',close_reason='heartbeat_timeout',closed_at=clock_timestamp() where worker_id=$1 and state='active'",
          [owner],
        );
        assert.equal(docker(["wait", role("ordered-stop-upgrade", "migrate", {}, [])]).trim(), "0");
        assert.equal(
          (await c.query("select version from installation")).rows[0].version,
          installationVersion,
        );
        assert.equal(
          (
            await c.query(
              "select from pg_attribute where attrelid='turns'::regclass and attname='stop_on_resume' and not attisdropped",
            )
          ).rowCount,
          0,
        );
        assert.deepEqual(
          (
            await c.query(
              "select s.agent_mail_paused,w.phase from sessions s join session_work_status w on w.tenant_id=s.tenant_id and w.session_id=s.id where s.tenant_id=$1 and s.id=$2",
              [identity.tenantId, logical],
            )
          ).rows,
          [{ agent_mail_paused: true, phase: "idle" }],
        );
        console.log("v44 ordered Stop upgrade enforced drain and retained the paused Session.");
      } else if (before === 43 && process.argv.includes("--mailbox-upgrade")) {
        const fixture = [identity.tenantId, logical, second];
        await c.query(
          "insert into flows(tenant_id,flow_id) select $1,f from unnest($2::uuid[]) f",
          [fixture[0], [logical, second]],
        );
        await c.query(
          "insert into sessions(tenant_id,id,flow_id,family_id,agent_name,desired_model,agent_mail_paused) select $1,f,f,f,'root',$3::jsonb,f=$4 from unnest($2::uuid[]) f",
          [fixture[0], [logical, second], JSON.stringify({ modelId: "model-A" }), second],
        );
        for (const [sessionId, source] of [
          [logical, "user"],
          [second, "agent"],
        ]) {
          await c.query(
            "insert into user_or_agent_messages(tenant_id,session_id,id,sender_id,source,mode,request_key,body,fingerprint,state) values($1,$2,$2,$2,$3,'follow_up','upgrade','unread','v43','pending')",
            [fixture[0], sessionId, source],
          );
        }
        await c.query(
          "update public.supervisor_connections set expires_at=clock_timestamp()+interval '2 minutes' where worker_id=$1 and state='active'",
          [owner],
        );
        assert.notEqual(docker(["wait", role("undrained-v43", "migrate", {}, [])]).trim(), "0");
        assert.equal((await c.query("select version from installation")).rows[0].version, 43);
        await c.query(
          "update public.supervisor_connections set state='expired',close_reason='heartbeat_timeout',closed_at=clock_timestamp() where worker_id=$1 and state='active'",
          [owner],
        );
        assert.equal(docker(["wait", role("control-turn-upgrade", "migrate", {}, [])]).trim(), "0");
        const pending = async () =>
          (
            await c.query(
              "select id,flow_id,model_snapshot->>'modelId' as model,lease_id,started_at from turns where tenant_id=$1 and state='queued' order by mailbox_position,id",
              [fixture[0]],
            )
          ).rows;
        const [opened] = await pending();
        assert.equal((await pending()).length, 1);
        assert.equal(opened.flow_id, logical);
        assert.equal(opened.model, "model-A");
        assert.equal(opened.lease_id, null);
        assert.equal(opened.started_at, null);
        assert.equal(
          (
            await c.query(
              "select turn_id from user_or_agent_messages where id=$1 and starts_turn",
              [logical],
            )
          ).rows[0].turn_id,
          opened.id,
        );
        assert.equal(
          docker(["wait", role("control-turn-upgrade-retry", "migrate", {}, [])]).trim(),
          "0",
        );
        assert.deepEqual(await pending(), [opened]);
        assert.equal(
          (
            await c.query(
              "select from pg_attribute where attrelid='turns'::regclass and not attisdropped and attname in ('idempotency_key','ready_at')",
            )
          ).rowCount,
          0,
        );
        // The remaining serving checks start Workers. Remove only the two
        // synthetic admissions used to inspect the old, unclaimed mailbox.
        await c.query(
          "delete from user_or_agent_messages where tenant_id=$1 and session_id=any($2::uuid[])",
          [fixture[0], [logical, second]],
        );
        await c.query("delete from turns where id=$1", [opened.id]);
        console.log(
          "v43 control-Turn upgrade preserved a paused input, opened the eligible input exactly once and removed claim-only fields.",
        );
      } else if (before === 42 && process.argv.includes("--mailbox-upgrade")) {
        await c.query("insert into flows(tenant_id,flow_id) values($1,$2)", [
          identity.tenantId,
          logical,
        ]);
        await c.query(
          "insert into sessions(tenant_id,id,flow_id,family_id,agent_name) values($1,$2,$2,$2,'root')",
          [identity.tenantId, logical],
        );
        await c.query(
          `insert into user_or_agent_messages(tenant_id,session_id,id,sender_id,source,mode,request_key,body,fingerprint,state)
          values($1,$2,$3,$2,'agent','follow_up','upgrade','unread report','v42','held')`,
          [identity.tenantId, logical, input],
        );
        await c.query(
          "update public.supervisor_connections set state='expired',close_reason='heartbeat_timeout',closed_at=clock_timestamp() where worker_id=$1 and state='active'",
          [owner],
        );
        const read = async () =>
          (
            await c.query(
              "select id,position,body,request_key,state from user_or_agent_messages where id=$1",
              [input],
            )
          ).rows[0];
        const original = await read();
        assert.notEqual(
          docker(["wait", role("missing-agent-pause", "migrate", {}, [])]).trim(),
          "0",
        );
        assert.equal((await c.query("select version from installation")).rows[0].version, 42);
        assert.deepEqual(await read(), original);
        await c.query("update sessions set agent_mail_paused=true where id=$1", [logical]);
        assert.equal(docker(["wait", role("resume-mail-upgrade", "migrate", {}, [])]).trim(), "0");
        assert.deepEqual(await read(), { ...original, state: "pending" });
        assert.equal(
          (await c.query("select from deliverable_session_mail where id=$1", [input])).rowCount,
          0,
        );
        await assert.rejects(
          c.query("update user_or_agent_messages set state='held' where id=$1", [input]),
          { code: "23514" },
        );
        console.log("Upgraded v42 paused mail in place after transactional rollback.");
      } else if (before === 35 && process.argv.includes("--retired-fence-upgrade")) {
        // An upgraded Session can have a live window with no surviving old seal.
        await c.query("insert into flows(tenant_id,flow_id) values($1,$2)", [
          identity.tenantId,
          second,
        ]);
        await c.query(
          "insert into sessions(tenant_id,id,flow_id,family_id,agent_name) values($1,$2,$3,$2,'root')",
          [identity.tenantId, logical, second],
        );
        await c.query("insert into public.pi_sessions(tenant_id,id,lease_epoch) values($1,$2,9)", [
          identity.tenantId,
          logical,
        ]);
        await c.query(
          `insert into session_history_edits(tenant_id,requested_session_id,operation_key,session_id,old_flow_id,kind,
          new_flow_id,anchor_flow_id,anchor_turn_id,anchor_lane,anchor_entry_id,through_seq)
          values($1,$2,'prune:upgrade',$2,$2,'prune',$3,$2,$4,1,5,7)`,
          [identity.tenantId, logical, second, first],
        );
        await c.query(
          "update public.supervisor_connections set expires_at=clock_timestamp()+interval '2 minutes' where worker_id=$1 and state='active'",
          [owner],
        );
        assert.notEqual(
          docker(["wait", role("prune-active-guard", "migrate", {}, [])]).trim(),
          "0",
        );
        assert.equal((await c.query("select version from installation")).rows[0].version, before);
        await c.query(
          "update public.supervisor_connections set state='expired',close_reason='heartbeat_timeout',closed_at=clock_timestamp() where worker_id=$1 and state='active'",
          [owner],
        );
        assert.equal(docker(["wait", role("prune-fence-upgrade", "migrate", {}, [])]).trim(), "0");
        assert.equal(
          (
            await c.query(
              "select flow_prune_floor(tenant_id,id,flow_id) as floor from sessions where id=$1",
              [logical],
            )
          ).rows[0].floor,
          "9",
        );
        console.log(
          JSON.stringify({
            event: "prune.fence_upgrade",
            from: before,
            to: installationVersion,
            retired: 9,
          }),
        );
      } else if (before === 34 && process.argv.includes("--attachment-read-upgrade")) {
        // This multi-version upgrade now also includes the drained v36 fence backfill.
        await c.query(
          "update public.supervisor_connections set state='expired',close_reason='heartbeat_timeout',closed_at=clock_timestamp() where worker_id=$1 and state='active'",
          [owner],
        );
        assert.equal(
          docker(["wait", role("attachment-read-upgrade", "migrate", {}, [])]).trim(),
          "0",
        );
        const result = (await c.query("select version,topic from installation")).rows[0];
        assert.equal(result.version, installationVersion);
        assert.equal(result.topic, topic);
        console.log(
          JSON.stringify({
            event: "session.attachment_read_upgrade",
            from: before,
            to: result.version,
            sameTopic: true,
          }),
        );
      } else if (before === 33 && process.argv.includes("--receipt-upgrade")) {
        const { checkReadReceiptUpgrade } =
          await import("./experiments/minimal-session-storage/check-control-seal-observation.mjs");
        await checkReadReceiptUpgrade({
          c,
          tenant: identity.tenantId,
          actor: identity.ownerUserId,
          topic,
          logical,
          turn: first,
          migrate: async () => {
            await c.query(
              "update public.supervisor_connections set state='expired',close_reason='heartbeat_timeout',closed_at=clock_timestamp() where worker_id=$1 and state='active'",
              [owner],
            );
            assert.equal(docker(["wait", role("receipt-upgrade", "migrate", {}, [])]).trim(), "0");
          },
        });
      } else if (
        [27, 28, 29, 30, 31].includes(before) &&
        process.argv.includes("--binding-upgrade")
      ) {
        // Keep a v28 allocation which never produced an entry. Verify only
        // the known allocation floor crosses the upgrade on this old Flow.
        await c.query("insert into flows(tenant_id,flow_id) values($1,$2)", [
          identity.tenantId,
          logical,
        ]);
        await c.query(
          "insert into sessions(tenant_id,id,flow_id,family_id,agent_name,desired_model) values($1,$2,$2,$2,'root','{}')",
          [identity.tenantId, logical],
        );
        if (before < 29)
          await c.query(
            "insert into turns(tenant_id,session_id,id,mailbox_position,idempotency_key,initial_input,state,history_head) values($1,$2,$3,1,$3,'legacy','completed',$4)",
            [identity.tenantId, logical, first, { version: first, seq: 6, nextId: 91 }],
          );
        await c.query(
          "update public.supervisor_connections set expires_at=clock_timestamp()+interval '2 minutes' where worker_id=$1 and state='active'",
          [owner],
        );
        assert.notEqual(
          docker(["wait", role("active-binding-guard", "migrate", {}, [])]).trim(),
          "0",
        );
        assert.equal((await c.query("select version from installation")).rows[0].version, before);
        await c.query(
          "update public.supervisor_connections set state='expired',close_reason='heartbeat_timeout',closed_at=clock_timestamp() where worker_id=$1 and state='active'",
          [owner],
        );
        assert.equal(docker(["wait", role("binding-upgrade", "migrate", {}, [])]).trim(), "0");
        assert.deepEqual(
          (
            await c.query(
              "select version,topic,to_regprocedure('pma_segments.segment_display_native_seq(uuid,uuid,jsonb,jsonb)') as old_display from installation",
            )
          ).rows,
          [{ version: installationVersion, topic, old_display: null }],
        );
        assert.deepEqual(
          (
            await c.query(
              `select segment_next_native_id($1,$2,6)::int as floor,
          to_regclass('pma_segments.runs') is null as retired,
          exists(select from pg_attribute where attrelid='turns'::regclass and attname='history_head' and not attisdropped) as header,
          exists(select from messages where pi_session_id=$2 and role='pi.native') as invented`,
              [identity.tenantId, logical],
            )
          ).rows,
          [{ floor: before < 29 ? 91 : 2, retired: true, header: false, invented: false }],
        );
        console.log(
          JSON.stringify({
            event: "drained-turn-binding-upgrade",
            from: before,
            to: installationVersion,
            sameTopic: true,
          }),
        );
      } else if (before === 18 && process.argv.includes("--mailbox-upgrade")) {
        await c.query("insert into flows(tenant_id,flow_id) values($1,$2)", [
          identity.tenantId,
          logical,
        ]);
        await c.query(
          "insert into sessions(tenant_id,id,flow_id,family_id,agent_name,desired_model) values($1,$2,$2,$2,'root','{}')",
          [identity.tenantId, logical],
        );
        await c.query(
          "insert into user_or_agent_messages(tenant_id,session_id,id,sender_id,source,mode,body,fingerprint,request_key) values($1,$2,$3,$4,'user','input','keep this test input','fixture','fixture')",
          [identity.tenantId, logical, first, identity.ownerUserId],
        );
        await c.query(
          "update public.supervisor_connections set expires_at=clock_timestamp()+interval '2 minutes' where worker_id=$1 and state='active'",
          [owner],
        );
        assert.notEqual(docker(["wait", role("active-mail-guard", "migrate", {}, [])]).trim(), "0");
        await c.query(
          "update public.supervisor_connections set state='expired',close_reason='heartbeat_timeout',closed_at=clock_timestamp() where worker_id=$1",
          [owner],
        );
        assert.equal(docker(["wait", role("mail-upgrade", "migrate", {}, [])]).trim(), "0");
        assert.deepEqual((await c.query("select version,topic from installation")).rows, [
          { version: installationVersion, topic },
        ]);
        const [mail] = (
          await c.query(
            "select body,turn_id,state,starts_turn from user_or_agent_messages where id=$1",
            [first],
          )
        ).rows;
        assert(mail.turn_id && mail.starts_turn);
        assert.equal(mail.state, "pending");
        assert.equal(mail.body, "keep this test input");
        await c.query("delete from turns where id=$1", [mail.turn_id]);
        await c.query("delete from sessions where tenant_id=$1 and id=$2", [
          identity.tenantId,
          logical,
        ]);
        console.log(
          JSON.stringify({
            event: "session.compact_mail_upgrade",
            from: before,
            to: installationVersion,
            sameTopic: true,
            retainedPendingMail: 1,
          }),
        );
      } else if ([15, 16, 17].includes(before)) {
        const { verifyFirstOutputUpgrade } =
          await import("./experiments/minimal-session-storage/first-output-upgrade.mjs");
        await verifyFirstOutputUpgrade({
          c,
          role,
          docker,
          owner,
          logical,
          first,
          tenant: identity.tenantId,
          oldTopic: topic + "-prior",
          hadStartRows: before < 17,
        });
      } else {
        assert([1, 2].includes(before));
        await c.query("insert into flows(tenant_id,flow_id) values($1,$2)", [
          identity.tenantId,
          logical,
        ]);
        await c.query(
          "insert into sessions(tenant_id,id,flow_id,family_id,agent_name,desired_model) values($1,$2,$2,$2,'root','{}')",
          [identity.tenantId, logical],
        );
        for (const [i, id] of [first, second].entries())
          await c.query(
            "insert into turns(id,tenant_id,session_id,mailbox_position,idempotency_key,initial_input,state) values($1,$2,$3,$4,$1,'upgrade','queued')",
            [id, identity.tenantId, logical, i + 1],
          );
        for (const [turn, mail] of [
          [first, input],
          [second, randomUUID()],
        ]) {
          await c.query(
            "insert into user_or_agent_messages(tenant_id,session_id,id,sender_id,source,mode,body,fingerprint,turn_id,request_key) values($1,$2,$3,$4,'user','input','upgrade','fixture',$5,($3::uuid)::text)",
            [identity.tenantId, logical, mail, owner, turn],
          );
          if (before === 2)
            await c.query("update user_or_agent_messages set starts_turn=true where id=$1", [mail]);
        }
        const denied = role("old-boot-guard", "migrate", {}, []);
        assert.notEqual(docker(["wait", denied]).trim(), "0");
        assert.equal((await c.query("select version from installation")).rows[0].version, before);
        await c.query(
          "update public.supervisor_connections set state='expired',close_reason='heartbeat_timeout',closed_at=clock_timestamp() where worker_id=$1",
          [owner],
        );
        const undrained = role("multiple-unfinished-upgrade", "migrate", {}, []);
        assert.notEqual(docker(["wait", undrained]).trim(), "0");
        assert.equal((await c.query("select version from installation")).rows[0].version, 43);
        assert.equal(
          (await c.query("select from turns where flow_id=$1 and state='queued'", [logical]))
            .rowCount,
          2,
        );
        // Resolve one unclaimed old work item before retrying the matched cut.
        await c.query("update user_or_agent_messages set state='withdrawn' where turn_id=$1", [
          second,
        ]);
        await c.query("update turns set state='cancelled',settled_at=now() where id=$1", [second]);
        const upgrade = role("queue-upgrade", "migrate", {}, []);
        assert.equal(docker(["wait", upgrade]).trim(), "0");
        assert.equal(
          (
            await c.query(
              "select version,to_regclass('pma_segments.ready_agent_sessions') as retired from installation",
            )
          ).rows[0].retired,
          null,
        );
        assert.equal(
          (await c.query("select version from installation")).rows[0].version,
          installationVersion,
        );
        assert.equal(
          (await c.query("select to_regclass('public.run_skill_catalogs') is null as retired"))
            .rows[0].retired,
          true,
        );
        const { rows } = await c.query(
          "select id,state from turns where flow_id=$1 order by mailbox_position",
          [logical],
        );
        assert.deepEqual(rows, [
          { id: first, state: "queued" },
          { id: second, state: "cancelled" },
        ]);
        assert(
          (await c.query("select starts_turn from user_or_agent_messages where id=$1", [input]))
            .rows[0].starts_turn,
        );
        await c.query("delete from turns where flow_id=$1", [logical]);
        console.log(
          "Matched upgrade rejected an active boot and overlapping Turns; after draining it preserved the remaining eligible opener.",
        );
      }
    } finally {
      await c.query("reset search_path");
      c.release();
    }
  }
  const installedVersion = (await pool.query("select version from pma_segments.installation"))
    .rows[0].version;
  if (installedVersion >= 57) {
    const columns = await pool.query(`select attrelid::regclass from pg_attribute
      where attrelid in ('public.sessions'::regclass,'pma_session_reads.sessions'::regclass)
        and not attisdropped and attname='pi_conversation_id'`);
    assert.deepEqual(columns.rows, []);
  }
  if (installedVersion >= 56) {
    const columns = await pool.query(`select attrelid::regclass from pg_attribute
      where attrelid in ('public.sessions'::regclass,'pma_session_reads.sessions'::regclass)
        and not attisdropped and attname='agent_revision_id'`);
    assert.deepEqual(columns.rows, []);
  }
  if (installedVersion >= 53) {
    const columns = await pool.query(`select attname from pg_attribute
      where attrelid in ('public.sessions'::regclass,'pma_session_reads.sessions'::regclass)
        and not attisdropped and attname in ('next_event_seq','next_mailbox_position')`);
    assert.deepEqual(columns.rows, []);
  }
  if (installedVersion >= 37) {
    const obsolete = await pool.query(`select table_name,column_name from information_schema.columns
      where table_schema='pma_segments' and (table_name,column_name) in (('turns','projection_tools'),('messages','run_id'))`);
    assert.deepEqual(obsolete.rows, [], "Session history still depends on retired columns");
    await pool.query("select last_event_seq from public.active_execution_scopes limit 1");
  }
  if (installedVersion >= 48) {
    assert.equal(
      (
        await pool.query(
          "select to_regclass('public.subagent_supervisor_requests') is null as retired",
        )
      ).rows[0].retired,
      true,
    );
    assert.deepEqual(
      (
        await pool.query(
          "select column_name from information_schema.columns where table_schema='public' and table_name='active_execution_scopes' and column_name in ('run_id','turn_id')",
        )
      ).rows,
      [{ column_name: "turn_id" }],
    );
  }
  if (process.argv.includes("--audit-handoff")) {
    assert.equal(
      (
        await pool.query(
          "select from pg_attribute where attrelid='pma_segments.turns'::regclass and attname='native_work_handoff' and not attisdropped",
        )
      ).rowCount,
      0,
    );
  }
  if (process.argv.includes("--audit-turns")) {
    const { rows } =
      await pool.query(`select p.proname from pg_proc p join pg_namespace n on n.oid=p.pronamespace
      where n.nspname='pma_segments' and p.prosrc ~* '(^|[^a-z_])(from|join|into|update)[[:space:]]+runs([^a-z_]|$)'`);
    assert.deepEqual(rows, [], "A serving SQL function still names the retired relation");
    assert.equal(
      (await pool.query("select to_regclass('pma_segments.runs') as relation")).rows[0].relation,
      null,
    );
    assert.deepEqual(
      (
        await pool.query(
          "select table_schema,table_name,column_name from information_schema.columns where table_schema in ('public','pma_segments','pma_session_reads') and column_name='execution_target_snapshot'",
        )
      ).rows,
      [],
    );
    const retired = [
      "public.execution_targets",
      "public.execution_target_bindings",
      "public.runs",
      "public.run_transitions",
      "public.subagent_conversations",
      "public.turn_control_requests",
      "public.session_terminal_events",
    ];
    assert.deepEqual(
      (
        await pool.query(
          "select name from unnest($1::text[]) name where to_regclass(name) is not null",
          [retired],
        )
      ).rows,
      [],
    );
    assert.equal(
      (
        await pool.query(
          "select to_regprocedure('pma_segments.prefix_finish(uuid,uuid,uuid,uuid,text)') as retired",
        )
      ).rows[0].retired,
      null,
    );
  }
  const admin = new kafkaNative.KafkaJS.Kafka({
    kafkaJS: { brokers: kafka.brokers, logLevel: kafkaNative.KafkaJS.logLevel.NOTHING },
  }).admin();
  await admin.connect();
  clean.push(() => admin.disconnect());
  await admin.createTopics({
    topics: [
      {
        topic,
        numPartitions: partitions,
        replicationFactor: 3,
        configEntries: [
          { name: "min.insync.replicas", value: "2" },
          { name: "max.message.bytes", value: String(SESSION_LOG_KAFKA_BATCH_BYTES) },
          { name: "retention.ms", value: "604800000" },
          { name: "message.timestamp.type", value: "LogAppendTime" },
          { name: "retention.bytes", value: "-1" },
        ],
      },
    ],
  });
  const [projectorPort, apiPort, wakePort, managementA, managementB, modelA, modelB] =
    await Promise.all(Array.from({ length: 7 }, () => port()));
  const url = (p) => "http://127.0.0.1:" + p;
  const runtimeUrl = url(projectorPort),
    apiUrl = url(apiPort),
    hostPorts = [managementA, managementB];
  const health = (p) =>
    fetch(url(p) + "/health/ready", { signal: AbortSignal.timeout(1000) }).then(
      (r) => r.ok,
      () => false,
    );
  const started = Date.now();
  const toolPort = await port(),
    toolKey = randomBytes(32).toString("base64url"),
    vaultFile = await file("mcp-key", toolKey),
    dispatchFile = await file("resource-dispatch-token", randomBytes(32).toString("base64url")),
    resourceFile = await file("resource-token", randomBytes(32).toString("base64url"));
  let workspacePeer;
  const directoryRecovery = process.argv.includes("--directory-recovery");
  let fixtureDirectoryMissing = false;
  const directoryHandoff =
    directoryRecovery && process.argv.includes("--directory-recovery-handoff");
  const recoveryHandoff = directoryHandoff || machineFaultHandoff;
  const workspacePickerFixture = directoryRecovery || machineFaultRecovery;
  const realCube = process.argv.includes("--owned-cube-files");
  if (realCube) {
    const { startOwnedCubeFiles } =
      await import("./experiments/minimal-session-storage/check-serving-cube-files.mjs");
    workspacePeer = await startOwnedCubeFiles({
      tmp,
      db,
      brokers: kafka.brokers,
      token: (await readFile(resourceFile, "utf8")).trim(),
      dispatchToken: (await readFile(dispatchFile, "utf8")).trim(),
      address: process.env.PI_CLOUD_CHECK_COMPLETION_ADDRESS,
      ...(process.argv.includes("--workspace-tool-preview") && {
        observation: { url: runtimeUrl, token: (await readFile(management, "utf8")).trim() },
      }),
    });
    clean.push(() => workspacePeer.close());
  } else if (
    pictureCheck ||
    workspacePickerFixture ||
    process.argv.includes("--workspace-tool-preview") ||
    process.argv.includes("--workspace-first-binding") ||
    process.argv.includes("--workspace-files-handoff") ||
    process.argv.includes("--workspace-ownership")
  ) {
    const { heldWorkspaceExecution } =
      await import("./experiments/minimal-session-storage/check-serving-workspace-grant.mjs");
    workspacePeer = await heldWorkspaceExecution(
      (await readFile(dispatchFile, "utf8")).trim(),
      kafka.brokers,
      {
        loseFirstAcknowledgement: process.argv.includes("--workspace-ack-loss"),
        ...(workspacePickerFixture
          ? {
              serviceToken: (await readFile(management, "utf8")).trim(),
              listWorkspaceDirectory: async ({
                tenantId,
                workspaceId,
                sessionId,
                requestId,
                rootPath,
                path,
              }) => {
                assert.equal(tenantId, identity.tenantId);
                assert.equal(sessionId, undefined);
                assert.equal(rootPath, "");
                return {
                  type: "workspace.directory_listed",
                  toolBrokerProtocolVersion: 1,
                  requestId,
                  tenantId,
                  workspaceId,
                  path,
                  entries: path
                    ? []
                    : (fixtureDirectoryMissing ? ["recovered"] : ["src", "recovered"]).map(
                        (name) => ({ kind: "directory", name, path: name }),
                      ),
                  truncated: false,
                };
              },
            }
          : {}),
      },
    );
    clean.push(() => workspacePeer.close());
  }
  const executorPort = await port();
  const launchTools = (name) =>
    role(
      name,
      "tool-host",
      {
        ...mgEnv,
        ...(workspacePeer ? { PI_CLOUD_SESSION_EXECUTION_BASE_URL: workspacePeer.url } : {}),
        PI_CLOUD_RESOURCE_DISPATCH_TOKEN_FILE: "/run/pma/dispatch",
        PI_CLOUD_TOOL_HOST_PORT: toolPort,
        PI_CLOUD_IMAGE_REVISION: tag,
        PI_CLOUD_TOOL_RELEASE_ID: tag,
        PI_CLOUD_TOOL_HOST_VERSION_URL: url(toolPort),
        ...((unified || process.argv.includes("--verify-observer-cutover")) && {
          PI_CLOUD_SESSION_COMMAND_PORT: executorPort,
          PI_CLOUD_COMMAND_RELEASE_ID: tag,
        }),
        PI_CLOUD_MCP_CREDENTIAL_MASTER_KEY_FILE: "/run/pma/vault",
        PI_CLOUD_SANDBOX_CONTROL_TOKEN_FILE: "/run/pma/resources",
        NO_PROXY: "localhost,127.0.0.1",
      },
      [
        ...mount(management, "management"),
        ...mount(vaultFile, "vault"),
        ...mount(resourceFile, "resources"),
        ...mount(dispatchFile, "dispatch"),
      ],
    );
  const toolRole = launchTools("tool-host");
  await until("Tool host ready", () => health(toolPort), 45000);
  let external;
  if (load) {
    const remote = await httpMcpFixture(
      process.argv.includes("--schedule-steer") ||
        process.argv.includes("--unified-mcp-order") ||
        process.argv.includes("--mcp-inflight-handoff")
        ? { holdCallNumber: 1 }
        : {},
    );
    clean.push(() => remote.close());
    const connections = new McpConnectionService(db, new McpCredentialVault(toolKey));
    const actor = { tenantId: identity.tenantId, userId: identity.ownerUserId, role: "owner" },
      id = randomUUID();
    await connections.save(actor, id, {
      expectedRevision: null,
      name: "serving-check",
      endpoint: remote.url,
      visibility: "personal",
      enabled: true,
      allowedTools: null,
      credential: { kind: "bearer", token: "fixture-token" },
    });
    const name = await until(
      "published MCP echo",
      async () =>
        (await connections.read(actor, id)).tools.find((t) => t.name === "echo")?.platformName,
    );
    external = { name, remote, connections, actor, id };
  }
  const commandRole = unified
    ? toolRole
    : role(
        "subagents",
        "subagents",
        { ...mgEnv, PORT: executorPort, PI_CLOUD_COMMAND_RELEASE_ID: tag },
        mount(management, "management"),
      );
  await until("Subagent executor ready", () => health(executorPort), 45000);
  const headers = {
    authorization: "Bearer " + (await readFile(management, "utf8")).trim(),
    "content-type": "application/json",
  };
  async function selectCommands(p) {
    const manifest = await (await fetch(url(p) + "/internal/v1/subagents/manifest")).json();
    const host = await (
      await fetch(url(toolPort) + "/internal/v1/tools/manifest", { headers })
    ).json();
    const response = await fetch(url(toolPort) + "/internal/v1/tools/activate", {
      method: "POST",
      headers,
      body: JSON.stringify({
        expectedGeneration: host.selected.generation,
        revision: host.catalog.revision,
        releaseId: host.releaseId,
        sessionCommands: { endpoint: url(p), releaseId: manifest.releaseId },
      }),
    });
    const selected = await response.json();
    assert.equal(response.status, 200, JSON.stringify(selected));
  }
  await selectCommands(executorPort);
  const readerProbe =
    "scripts/experiments/minimal-session-storage/" +
    (profileMessages
      ? "message-queue-probe.mjs"
      : profileQueue
        ? "terminal-queue-probe.mjs"
        : "projector-window-probe.mjs");
  const launchProjector = (name, httpPort, schedulerPort) =>
    role(
      name,
      "projector",
      {
        ...mgEnv,
        PI_CLOUD_RESOURCE_DISPATCH_TOKEN_FILE: "/run/pma/dispatch",
        ...enEnv,
        ...(process.argv.includes("--native-partition-queues")
          ? { PI_CLOUD_NATIVE_PARTITION_QUEUES: "1" }
          : process.argv.includes("--shared-projector-queue")
            ? { PI_CLOUD_NATIVE_PARTITION_QUEUES: "0" }
            : {}),

        ...(profileMessages ? { PMA_FIXTURE_QUEUE_RECORDS: queueRecords } : {}),
        PORT: httpPort,
        ...(unified
          ? {}
          : {
              PI_CLOUD_SUBAGENT_EXECUTOR_URL: url(executorPort),
              PI_CLOUD_TOOL_HOST_URL: url(toolPort),
            }),
        PI_CLOUD_SEGMENT_WAKE_PORT: schedulerPort,
        PI_CLOUD_SUPERVISOR_ID_PREFIX: "pma-segment-",
        PI_CLOUD_SUPERVISOR_MANAGEMENT_URL_TEMPLATES: hostPorts
          .map((p) => "http://{supervisorId}:" + p)
          .join(","),
        PI_CLOUD_SEGMENT_CAPACITY: capacity,
      },
      [
        ...mount(management, "management"),
        ...mount(dispatchFile, "dispatch"),
        ...mount(enroll, "enroll"),
        ...(profileSql || profileQueue || profileMessages
          ? [
              "--mount",
              "type=bind,src=" +
                fileURLToPath(new URL("../" + readerProbe, import.meta.url)) +
                ",dst=/app/" +
                readerProbe +
                ",readonly",
            ]
          : []),
      ],
      profileSql || profileQueue || profileMessages ? ["/app/" + readerProbe] : [],
    );
  const projectorRole = launchProjector("projector", projectorPort, wakePort);
  await until("Projector ready", () => health(projectorPort), 45000);
  const previewPort = await port();
  const launchApi = (name) =>
    role(
      name,
      "api",
      {
        ...mgEnv,
        PORT: apiPort,
        PI_CLOUD_PLATFORM_MODEL_SOURCE_TENANT_ID: identity.tenantId,
        PI_CLOUD_PLATFORM_OPERATOR_TENANT_ID: operator.tenantId,
        PI_CLOUD_CUBE_EGRESS_CONFIG_TOKEN_FILE: "/run/pma/management",
        PI_CLOUD_WORKSPACE_SERVICE_TOKEN_FILE: "/run/pma/management",
        PI_CLOUD_WORKSPACE_TERMINAL_TOKEN_FILE: "/run/pma/management",
        PI_CLOUD_ALLOW_INSECURE_INTERNAL_HTTP: "true",
        PI_CLOUD_IMAGE_REVISION: tag,
        PI_CLOUD_SUBAGENT_EXECUTOR_URL: url(executorPort),
        PI_CLOUD_PREVIEW_ORIGIN_BASE_URL: url(apiPort),
        PI_CLOUD_PREVIEW_PORT: previewPort,
        PI_CLOUD_SANDBOX_CONTROL_URLS: runtimeUrl,
        PI_CLOUD_SESSION_RUNTIME_URL: runtimeUrl,
        ...(workspacePickerFixture ? { PI_CLOUD_SESSION_EXECUTION_URL: workspacePeer.url } : {}),
        PI_CLOUD_MCP_CREDENTIAL_MASTER_KEY_FILE: "/run/pma/vault",
      },
      [...mount(management, "management"), ...mount(vaultFile, "vault")],
    );
  const apiRole = launchApi("api");
  await until("API ready", () => health(apiPort), 45000);
  async function startWeb() {
    const [webPort, adminPort, unusedProviderPort] = await Promise.all([port(), port(), port()]);
    const web = url(webPort),
      webName = "pma-web-" + suffix;
    // Bind the staging ingress to loopback, and supply only web-facing settings.
    docker([
      "run",
      "-d",
      "--network",
      "host",
      "--name",
      webName,
      "-e",
      "PI_CLOUD_WEB_LISTEN=http://127.0.0.1:" + webPort,
      "-e",
      "PI_CLOUD_ADMIN_LISTEN=http://127.0.0.1:" + adminPort,
      "-e",
      "PI_CLOUD_PROVIDER_LISTEN=http://127.0.0.1:" + unusedProviderPort,
      "-e",
      "PI_CLOUD_CONTROL_PLANE_UPSTREAM=127.0.0.1:" + apiPort,
      "-e",
      "PI_CLOUD_ADMIN_ORIGIN_BASE_URL=" + web,
      "-e",
      "PI_CLOUD_PUBLIC_ORIGIN_BASE_URL=" + web,
      process.env.PI_CLOUD_CHECK_WEB_IMAGE ?? "pi-managed-agents/segment-web:" + tag,
    ]);
    names.push(webName);
    clean.push(() => docker(["rm", "-f", webName]));
    await until("web ingress", () =>
      fetch(web + "/healthz").then(
        (r) => r.ok,
        () => false,
      ),
    );
    return web;
  }
  const api = new PiCloudApi((p, o) => fetch(new URL(p, apiUrl), o), identity.credential.token);
  const project = await api.createProject("Serving check");
  let session, title;
  for (let i = 0; i < 16; i++) {
    title = "Serving " + i;
    session = (await api.createSession(project.projectId, project.workspaceId, title, "elastic"))
      .sessionId;
    if (kafkaProducerLane(session, partitions) !== 0) break;
  }
  assert.notEqual(kafkaProducerLane(session, partitions), 0);
  assert.equal(await api.getCompaction(session), null, "Fresh Session has no compact command");
  assert.equal(await api.getCompaction(session, randomUUID()), null);
  for (const [method, route] of [
    ["GET", "/v1/execution-targets"],
    ["GET", "/v1/device-links/" + randomUUID()],
    ["GET", "/v1/conversations/" + session + "/execution-target"],
    ["PUT", "/v1/conversations/" + session + "/execution-target"],
    ["GET", "/v1/execution-targets/" + randomUUID() + "/screen"],
    ["POST", "/v1/resource-backends/devices"],
    ["POST", "/v1/source-control/gitlab/projects"],
    ["POST", "/v1/source-control/gitlab/webhook"],
    ["POST", "/v1/conversations/" + session + "/ssh-tickets"],
    ["GET", "/v1/conversations/" + session + "/terminal"],
    ["GET", "/v1/development-environments/" + randomUUID() + "/terminal"],
  ]) {
    const retired = await fetch(new URL(route, apiUrl), {
      method,
      headers: { authorization: "Bearer " + identity.credential.token },
    });
    await retired.arrayBuffer();
    assert.equal(retired.status, 404, method + " " + route);
  }
  const denied = await fetch(apiUrl + "/v1/sessions/" + session + "/queued-inputs");
  assert.equal(denied.status, 401, "Queue reads require authentication");
  assert.equal(
    (
      await fetch(apiUrl + "/v1/conversations/" + session + "/usage", {
        headers: { authorization: "Bearer " + identity.credential.token },
      })
    ).status,
    404,
  );
  const verifyUpgrade = process.argv.includes("--verify-claim-upgrade");
  if (verifyUpgrade) {
    assert(claimIndexInstalled, "Fresh migration missed the Turn claim index");
    // Re-create an existing pre-index installation in the disposable database.
    await pool.query("drop index pma_segments.turns_unsettled_by_session");
    const blocker = await pool.connect();
    try {
      await blocker.query("begin");
      await blocker.query("lock table pma_segments.turns in row exclusive mode");
      const {
        rows: [{ pid: blockerPid }],
      } = await blocker.query("select pg_backend_pid() as pid");
      const attempt = role("interrupted-migration", "migrate", {}, []);
      const pid = await until(
        "online Turn index build",
        async () => {
          const {
            rows: [r],
          } = await pool.query(
            `select pid from pg_stat_progress_create_index
          where relid='pma_segments.turns'::regclass and current_locker_pid=$1`,
            [blockerPid],
          );
          return r?.pid;
        },
        30000,
      );
      const writer = await pool.connect();
      try {
        await writer.query("begin");
        await writer.query("set local search_path=pma_segments,public");
        await writer.query("set local lock_timeout='1s'");
        const inserted = await writer.query(
          `insert into pma_segments.turns
          (id,tenant_id,flow_id,mailbox_position,state)
          select gen_random_uuid(),tenant_id,flow_id,1,'queued'
          from pma_segments.sessions where id=$1`,
          [session],
        );
        assert.equal(inserted.rowCount, 1);
      } finally {
        await writer.query("rollback");
        writer.release();
      }
      await pool.query("select pg_cancel_backend($1)", [pid]);
      assert.notEqual(docker(["wait", attempt]).trim(), "0");
      const {
        rows: [index],
      } = await pool.query(
        "select indisvalid from pg_index where indexrelid=to_regclass('pma_segments.turns_unsettled_by_session')",
      );
      assert.equal(index?.indisvalid, false, "Expected a recoverable incomplete index");
    } finally {
      await blocker.query("rollback");
      blocker.release();
    }
  }
  const repeat = role("migration-check", "migrate", {}, []);
  assert.equal(docker(["wait", repeat]).trim(), "0", "Migration retry with an existing Session");
  if (verifyUpgrade) {
    const validIndex = async () =>
      (
        await pool.query(
          "select indexrelid::oid as oid from pg_index where indexrelid=to_regclass('pma_segments.turns_unsettled_by_session') and indisvalid",
        )
      ).rows[0]?.oid;
    const repaired = await validIndex();
    assert.ok(repaired);
    const again = role("migration-noop", "migrate", {}, []);
    assert.equal(docker(["wait", again]).trim(), "0");
    assert.equal(await validIndex(), repaired, "Healthy index rebuilt on migration retry");
    console.log(
      "Existing installation accepted a concurrent Turn insert, recovered the interrupted index build and retained the valid index on retry.",
    );
  }
  let mixedFile, mixedSessionsFile, tapeHash, measuredFrames;
  const mixedEntry = "scripts/experiments/minimal-session-storage/claim-mixed-probe.mjs";
  if (mixed) {
    assert(!profileClaims);
    const { nativeBashTrace } =
      await import("./experiments/minimal-session-storage/native-bash-trace.mjs");
    const requestId = "11111111-1111-4111-8111-111111111111";
    const tape = process.env.PI_CLOUD_CHECK_MIXED_TAPE
      ? await readFile(process.env.PI_CLOUD_CHECK_MIXED_TAPE)
      : Buffer.from(
          JSON.stringify({
            requestId,
            frames: await nativeBashTrace({ runId: requestId }, undefined, {
              callsPerRun: 20,
              callIdAt: (i) => "call-" + i,
            }),
          }),
        );
    if (profileMessages) measuredFrames = JSON.parse(tape).frames;
    tapeHash = createHash("sha256").update(tape).digest("hex");
    mixedFile = await file("mixed-trace", tape);
  }
  const immutableOpener = load && process.argv.includes("--immutable-opener");
  const finishTakeover = load && process.argv.includes("--finish-takeover");
  const followupCut = ["before-answer", "after-answer", "after-placement"].find((at) =>
    process.argv.includes("--followup-" + at),
  );
  const startWorker = async (i) => {
    const wedge = i === 0 && process.argv.includes("--wedged-worker");
    const finishProbe =
      "scripts/experiments/minimal-session-storage/" +
      (wedge ? "wedged-worker-fixture.mjs" : "hold-finished-worker.mjs");
    const holdFinish =
      (wedge ||
        recoveryHandoff ||
        immutableOpener ||
        finishTakeover ||
        followupCut ||
        process.argv.includes("--compact-mail-handoff") ||
        process.argv.includes("--branch-proposal-handoff") ||
        skillHandoff ||
        process.argv.includes("--stop-before-adoption") ||
        process.argv.includes("--stop-at-placement")) &&
      i === 0;
    const observeWait = process.argv.includes("--mcp-inflight-handoff") && i === 1;
    const label = role(
      "worker-" + i,
      "worker",
      {
        ...mgEnv,
        ...enEnv,
        ...(process.argv.includes("--wedged-worker")
          ? {
              PI_CLOUD_SEGMENT_LEASE_MS: "3000",
              PI_CLOUD_WORKER_ABORT_GRACE_MS: "300",
              PI_CLOUD_WORKER_DRAIN_MS: process.argv.includes("--hard-drain") ? "1600" : "25000",
            }
          : {}),
        ...(followupCut && i === 0 ? { PMA_FIXTURE_FOLLOWUP_CUT: followupCut } : {}),
        ...(observeWait ? { PMA_FIXTURE_OBSERVE_WAITER: "1" } : {}),
        HOST: "127.0.0.1",
        PI_CLOUD_SUPERVISOR_ID: "pma-segment-" + suffix + "-" + i,
        PI_CLOUD_SEGMENT_MANAGEMENT_URL:
          "http://pma-segment-" + suffix + "-" + i + ":" + hostPorts[i],
        PI_CLOUD_SESSION_RUNTIME_URL: runtimeUrl,
        PI_CLOUD_SEGMENT_WAKE_URL: "ws://127.0.0.1:" + wakePort + "/internal/segment-work",
        PI_CLOUD_SEGMENT_BOOT_DIR: "/tmp/segment-boot",
        ...(process.argv.includes("--terminal-order") || recoveryHandoff
          ? { PI_CLOUD_SEGMENT_LEASE_MS: "9000" }
          : {}),
        PI_CLOUD_MODEL_GATEWAY_PORT: [modelA, modelB][i],
        PI_CLOUD_SEGMENT_CAPACITY: capacity,
        ...(process.argv.includes("--branch-proposal-handoff") || skillHandoff
          ? { PMA_FIXTURE_HOLD_PROPOSAL: skillHandoff ? "skill" : "subagent" }
          : {}),
        ...(process.argv.includes("--stop-at-placement")
          ? { PMA_FIXTURE_STOP_AT_PLACEMENT: "1" }
          : {}),
        ...(immutableOpener || process.argv.includes("--stop-before-adoption")
          ? { PMA_FIXTURE_STOP_BEFORE_INPUT: "1" }
          : {}),
        ...(process.argv.includes("--after-empty-compact")
          ? { PMA_FIXTURE_HOLD_CHAT_FINISH: "1" }
          : {}),
        ...(profileMessages ? { PMA_FIXTURE_MESSAGE_TIMING: "1" } : {}),
        ...(profileQueue ? { PMA_FIXTURE_TERMINAL_TIMING: "1" } : {}),
        ...(mixed ? { PMA_FIXTURE_TERMINALS: process.env.PI_CLOUD_CHECK_TURNS ?? "192" } : {}),
        ...(profileClaims && process.argv.includes("--selector-cpu")
          ? { PI_CLOUD_TEST_SELECTOR_CPU: "1" }
          : {}),
        ...(profileClaims && process.argv.includes("--prepare-selector")
          ? { PI_CLOUD_TEST_PREPARE_SELECTOR: "1" }
          : {}),
        ...(process.env.PI_CLOUD_SEGMENT_CLAIM_BATCH
          ? { PI_CLOUD_SEGMENT_CLAIM_BATCH: process.env.PI_CLOUD_SEGMENT_CLAIM_BATCH }
          : {}),
        PI_CLOUD_PROVIDER_GATEWAY_URL: provider,
        PI_CLOUD_PROVIDER_GATEWAY_API_KEY_FILE: "/run/pma/provider",
      },
      [
        ...mount(management, "management"),
        ...mount(enroll, "enroll"),
        ...mount(keyFile, "provider"),
        ...(holdFinish || observeWait
          ? [
              "--mount",
              "type=bind,src=" +
                fileURLToPath(new URL("../" + finishProbe, import.meta.url)) +
                ",dst=/app/" +
                finishProbe +
                ",readonly",
            ]
          : []),
        ...(mixed
          ? [
              ...mount(mixedFile, "mixed-trace"),
              ...mount(mixedSessionsFile, "mixed-sessions"),
              "--mount",
              "type=bind,src=" +
                fileURLToPath(new URL("../" + mixedEntry, import.meta.url)) +
                ",dst=/app/" +
                mixedEntry +
                ",readonly",
            ]
          : []),
        ...(profileClaims
          ? [
              "--mount",
              "type=bind,src=" +
                fileURLToPath(new URL("../" + probe, import.meta.url)) +
                ",dst=/app/" +
                probe +
                ",readonly",
            ]
          : []),
      ],
      holdFinish || observeWait
        ? ["/app/" + finishProbe]
        : mixed
          ? ["/app/" + mixedEntry]
          : profileClaims
            ? ["/app/" + probe]
            : [],
    );
    await until("Worker ready", () => health(hostPorts[i]), 45000);
    return label;
  };
  async function claimedInput(win, prompt, key) {
    const receipt = await api.acceptTurn(win, prompt, key);
    assert.equal(receipt.kind, "input");
    const turnId = await until(
      "input assigned to a Turn",
      async () =>
        (
          await pool.query(
            "select turn_id from pma_segments.user_or_agent_messages where tenant_id=$1 and session_id=$2 and id=$3",
            [identity.tenantId, win, receipt.inputId],
          )
        ).rows[0]?.turn_id,
      30000,
    );
    return { ...receipt, turnId };
  }
  const restartCollector = async () => {
    docker(["restart", "-t", "3", commandRole]);
    await until("command executor restarted", () => health(executorPort), 30000);
  };
  const heldRecovery = recoveryHandoff
    ? {
        kill: (name) => docker(["kill", name]),
        held: (name) =>
          docker(["exec", name, "cat", "/tmp/held-terminal.json"], {
            stdio: ["ignore", "pipe", "ignore"],
          }),
      }
    : undefined;
  if (load && machineFaultRecovery) {
    const { checkMachineFaultRecovery } =
      await import("./experiments/minimal-session-storage/check-machine-fault-recovery.mjs");
    const { directoryRecoveryBrowser } =
      await import("./experiments/minimal-session-storage/check-directory-recovery.mjs");
    fixtureDirectoryMissing = true;
    await checkMachineFaultRecovery({
      api,
      identity,
      project,
      db,
      pool,
      peer: workspacePeer,
      fake,
      startWorker,
      until,
      claimedInput,
      browser: process.argv.includes("--machine-fault-browser")
        ? directoryRecoveryBrowser(apiUrl, identity.credential.token)
        : undefined,
      handoff: heldRecovery,
    });
  } else if (load && directoryRecovery) {
    const { checkDirectoryRecovery, directoryRecoveryBrowser } =
      await import("./experiments/minimal-session-storage/check-directory-recovery.mjs");
    await checkDirectoryRecovery({
      api,
      identity,
      project,
      pool,
      peer: workspacePeer,
      fake,
      startWorker,
      until,
      claimedInput,
      removeDirectory: () => {
        fixtureDirectoryMissing = true;
      },
      browser: process.argv.includes("--directory-recovery-browser")
        ? directoryRecoveryBrowser(apiUrl, identity.credential.token)
        : undefined,
      handoff: heldRecovery,
    });
  } else if (
    load &&
    (process.argv.includes("--flow-history") || process.argv.includes("--cursor-gc"))
  ) {
    const { checkVisiblePositions } =
      await import("./experiments/minimal-session-storage/check-visible-positions.mjs");
    await checkVisiblePositions({
      killWorker: process.argv.includes("--prune-worker-loss")
        ? (name) => docker(["kill", name])
        : undefined,
      project,
      partitions,
      brokers: kafka.brokers,
      topic,
      admin,
      restartCollector,
      restartProjector: async () => {
        docker(["restart", "-t", "3", projectorRole]);
        await until(
          "cold Projector owns the Session partition",
          () => health(projectorPort),
          45000,
        );
      },
      api,
      pool,
      identity,
      session,
      startWorker,
      claimedInput,
      fake,
      until,
      browser: process.argv.includes("--browser-positions")
        ? async (id) => {
            const { verifyPositionBrowser } =
              await import("./experiments/minimal-session-storage/delegation-navigation-browser.mjs");
            await verifyPositionBrowser(apiUrl, identity.credential.token, id);
          }
        : undefined,
    });
  } else if (load && process.argv.includes("--sidebar-activity")) {
    const { checkSidebarActivity } =
      await import("./experiments/minimal-session-storage/check-sidebar-activity.mjs");
    await checkSidebarActivity({
      api,
      pool,
      session,
      identity,
      project,
      claimedInput,
      startWorker,
      fake,
      until,
    });
  } else if (load && process.argv.includes("--workspace-ownership")) {
    const { checkServingWorkspaceOwnership } =
      await import("./experiments/minimal-session-storage/check-serving-workspace-ownership.mjs");
    await checkServingWorkspaceOwnership({
      api,
      db,
      peer: workspacePeer,
      pool,
      identity,
      session,
      project,
      fake,
      startWorker,
      claimedInput,
      until,
    });
  } else if (receiptGateway) {
    const { checkServingGatewayReceipts } =
      await import("./experiments/minimal-session-storage/check-serving-gateway-receipts.mjs");
    await checkServingGatewayReceipts({
      startWorker,
      claimedInput,
      session,
      identity,
      until,
      fake,
      pool,
    });
  } else if (load && skillCheck) {
    const { checkPlainSkill } =
      await import("./experiments/minimal-session-storage/check-scoped-directories.mjs");
    await checkPlainSkill({
      api,
      session,
      pool,
      identity,
      fake,
      startWorker,
      claimedInput,
      until,
      replaceWorker: skillHandoff ? (worker) => docker(["kill", worker]) : undefined,
    });
  } else if (load && realCube) {
    const { checkOwnedCubeFiles, checkOwnedCubePreview } =
      await import("./experiments/minimal-session-storage/check-serving-cube-files.mjs");
    const check = process.argv.includes("--workspace-tool-preview")
      ? checkOwnedCubePreview
      : checkOwnedCubeFiles;
    await check({
      unified,
      peer: workspacePeer,
      api,
      session,
      fake,
      pool,
      startWorker,
      claimedInput,
      until,
    });
  } else if (load && pictureCheck) {
    const { checkWorkspaceImageReply } =
      await import("./experiments/minimal-session-storage/check-serving-workspace-grant.mjs");
    const { PostgresAttachmentStore } = await import("@pi-cloud/session-attachments");
    await checkWorkspaceImageReply({
      peer: workspacePeer,
      store: new PostgresAttachmentStore(db, imageFixture.blobs, db, "pma_segments"),
      pool,
      session,
      identity,
      fake,
      startWorker,
      claimedInput,
      until,
      api,
      killWorker: (name) => docker(["kill", name]),
      picture,
      sightings,
      restartCollector,
      readImage: (sessionId, imageId) =>
        fetch(new URL("/v1/sessions/" + sessionId + "/images/" + imageId, apiUrl), {
          headers: { authorization: "Bearer " + identity.credential.token },
        }),
      brokers: kafka.brokers,
      topic,
      partitions,
      admin,
    });
  } else if (load && process.argv.includes("--workspace-files-handoff")) {
    const { checkFileToolHandoff } =
      await import("./experiments/minimal-session-storage/check-serving-workspace-grant.mjs");
    await checkFileToolHandoff({
      peer: workspacePeer,
      session,
      pool,
      startWorker,
      claimedInput,
      fake,
      until,
      killWorker: (name) => docker(["kill", name]),
    });
  } else if (load && process.argv.includes("--workspace-tool-preview")) {
    const { checkWorkspaceToolPreview } =
      await import("./experiments/minimal-session-storage/check-serving-workspace-grant.mjs");
    await checkWorkspaceToolPreview({
      peer: workspacePeer,
      api,
      session,
      fake,
      until,
      startWorker,
      claimedInput,
      projector: runtimeUrl,
      token: (await readFile(management, "utf8")).trim(),
    });
  } else if (load && workspacePeer) {
    const { checkServingWorkspaceGrant } =
      await import("./experiments/minimal-session-storage/check-serving-workspace-grant.mjs");
    await checkServingWorkspaceGrant({
      observedRequests: offeredDirectories,
      killWorker: (name) => docker(["kill", name]),
      peer: workspacePeer,
      api,
      project,
      session,
      topic,
      partitions,
      pool,
      fake,
      startWorker,
      until,
      claimedInput,
    });
  } else if (load && process.argv.includes("--input-read-before-seal")) {
    const { checkLiveReadReceipt } =
      await import("./experiments/minimal-session-storage/check-control-seal-observation.mjs");
    await checkLiveReadReceipt({ pool, api, session, startWorker, claimedInput, fake, until });
  } else if (load && process.argv.includes("--control-seal-observation")) {
    const { checkControlSealObservation } =
      await import("./experiments/minimal-session-storage/check-control-seal-observation.mjs");
    await checkControlSealObservation({
      pool,
      startWorker,
      claimedInput,
      session,
      api,
      fake,
      until,
      pgFix,
      partition: kafkaProducerLane(session, partitions),
      readBounds: async () => {
        const res = await fetch(runtimeUrl + "/internal/session/seal-bounds", { headers });
        assert(res.ok);
        return res.json();
      },
    });
  } else if (load && process.argv.includes("--compact-mail")) {
    const { checkCompactMail } =
      await import("./experiments/minimal-session-storage/check-compact-mail.mjs");
    await checkCompactMail({ api, pool, session, fake, startWorker, until, docker });
  } else if (load && process.argv.includes("--settled-allocations")) {
    const { checkSettledAllocations } =
      await import("./experiments/minimal-session-storage/check-settled-allocations.mjs");
    await checkSettledAllocations({
      api,
      pool,
      session,
      fake,
      until,
      startWorker,
      topic,
      brokers: kafka.brokers,
      docker,
    });
  } else if (followupCut) {
    const { checkFollowupCut } =
      await import("./experiments/minimal-session-storage/check-finished-takeover.mjs");
    await checkFollowupCut({
      api,
      pool,
      fake,
      session,
      startWorker,
      claimedInput,
      until,
      docker,
      cut: followupCut,
    });
  } else if (finishTakeover) {
    const { checkFinishedTakeover } =
      await import("./experiments/minimal-session-storage/check-finished-takeover.mjs");
    await checkFinishedTakeover({
      api,
      pool,
      fake,
      session,
      startWorker,
      claimedInput,
      until,
      docker,
      afterFailure: process.argv.includes("--after-failed-turn"),
      afterEmptyCompact: process.argv.includes("--after-empty-compact"),
      action: process.argv.includes("--stop-after-loss")
        ? "stop"
        : process.argv.includes("--follow-up-after-loss")
          ? "follow-up"
          : "none",
    });
  } else if (load && process.argv.includes("--scoped-directories")) {
    const { checkScopedDirectories } =
      await import("./experiments/minimal-session-storage/check-scoped-directories.mjs");
    let observation;
    if (process.argv.includes("--observed-tool-delivery")) {
      const db = createDatabase({ connectionString: paths(pgFix.url).write });
      clean.push(() => db.destroy());
      observation = { db, topic };
    }
    await checkScopedDirectories({
      pool,
      api,
      session,
      project,
      identity,
      external,
      fake,
      startWorker,
      until,
      offeredDirectories,
      observation,
    });
  } else if (load && process.argv.includes("--verify-observer-cutover")) {
    assert(!unified);
    const worker = await startWorker(0);
    const previous = await claimedInput(
      session,
      fake.prompt("drained_observer", {
        kind: "mcp",
        rounds: 1,
        toolName: external.name,
      }),
      "turn:" + randomUUID(),
    );
    await until("legacy path settled the original tool and Turn", async () => {
      const {
        rows: [row],
      } = await pool.query(
        `select t.state,
        (select count(*)::int from pma_segments.messages m where m.tenant_id=t.tenant_id and m.flow_id=t.flow_id
          and m.role='toolResult' and m.content::jsonb#>>'{model,0,toolName}'=$2) as results
        from pma_segments.turns t where t.id=$1`,
        [previous.turnId, external.name],
      );
      return row?.state === "completed" && row.results === 1;
    });
    const migrateObserver = (name) => {
      const container = role(name, "migrate", {}, [], [], tag);
      return { container, exit: docker(["wait", container]).trim() };
    };
    assert.notEqual(migrateObserver("observer-before-drain").exit, "0");
    assert.equal(
      (await pool.query("select observer_cutover from pma_segments.installation")).rows[0]
        .observer_cutover,
      null,
    );
    docker(["stop", "-t", "10", worker]);
    await until(
      "old Worker connection and leases drained",
      async () => {
        const {
          rows: [drain],
        } = await pool.query(`select
        not exists(select from public.supervisor_connections where state='active' and expires_at>clock_timestamp())
        and not exists(select from public.session_leases where released_at is null) as ready`);
        return drain.ready;
      },
      45000,
    );
    const ends = await until("legacy Projector committed through the source end", async () => {
      const latest = await admin.fetchTopicOffsets(topic);
      const [saved] = await admin.fetchOffsets({ groupId: topic + "-projector", topics: [topic] });
      const offsets = new Map(
        (saved?.partitions ?? []).map((entry) => [entry.partition, entry.offset]),
      );
      return (
        latest.every(
          (p) => p.high === p.low || BigInt(offsets.get(p.partition) ?? "-1") >= BigInt(p.high),
        ) && latest
      );
    });
    docker(["stop", "-t", "10", apiRole, projectorRole, commandRole, toolRole]);
    const migrated = migrateObserver("observer-after-drain");
    if (migrated.exit !== "0") console.error(docker(["logs", migrated.container]));
    assert.equal(migrated.exit, "0");
    const {
      rows: [recorded],
    } = await pool.query("select observer_cutover from pma_segments.installation");
    assert.deepEqual(
      recorded.observer_cutover.offsets,
      Object.fromEntries(ends.map((p) => [p.partition, p.high])),
    );
    assert.deepEqual(
      (
        await pool.query(`select to_regclass('pma_segments.control_seal_positions') as cursor,
      to_regprocedure('pma_segments.settle_session_seals(text,integer,bigint,bigint,text,integer)') as settle`)
      ).rows[0],
      { cursor: null, settle: null },
    );
    assert.equal(external.remote.state.calls.length, 1);
    servingTag = tag;
    unified = true;
    launchTools("unified-tools");
    await until(
      "unified command and tool ports ready",
      async () => (await health(toolPort)) && (await health(executorPort)),
      45000,
    );
    launchProjector("unified-projector", projectorPort, wakePort);
    launchApi("unified-api");
    await until(
      "restored Projector and Session API ready",
      async () => (await health(projectorPort)) && (await health(apiPort)),
      45000,
    );
    await startWorker(1);
    const next = await claimedInput(
      session,
      fake.prompt("after_observer_cutover", {
        kind: "mcp",
        rounds: 1,
        toolName: external.name,
      }),
      "turn:" + randomUUID(),
    );
    await until(
      "unified observer settled the next Turn",
      async () =>
        (
          await pool.query("select from pma_segments.turns where id=$1 and state='completed'", [
            next.turnId,
          ])
        ).rowCount,
    );
    assert.equal(external.remote.state.calls.length, 2);
    console.log(
      JSON.stringify({
        event: "session.observer_drained_cutover",
        recorded: true,
        rejectedLiveWriter: true,
        remoteCallsAcrossCutover: external.remote.state.calls.length,
      }),
    );
  } else if (load && process.argv.includes("--unified-mcp-order")) {
    assert(unified);
    await startWorker(0);
    const { turnId } = await claimedInput(
      session,
      fake.prompt("mcp_order", {
        kind: "mcp",
        rounds: 2,
        mcpBatch: 2,
        toolName: external.name,
      }),
      "turn:" + randomUUID(),
    );
    await until(
      "second MCP reached its server before the first reply",
      () => external.remote.state.calls.length === 2,
    );
    const partition = kafkaProducerLane(session, partitions);
    const {
      rows: [paused],
    } = await pool.query(
      `select t.state, p.source_offset::text as observed,
      (select count(*)::int from pma_segments.native_tool_intents m where m.tenant_id=t.tenant_id and m.flow_id=t.flow_id
        and m.content::jsonb->>'toolName'=$3 and m.source_offset<=p.source_offset) as calls
      from pma_segments.turns t join pma_segments.session_observation_positions p on p.tenant_id=t.tenant_id
        and p.session_id=$2 and p.partition=$4 where t.id=$1`,
      [turnId, session, external.name, partition],
    );
    assert.equal(paused.state, "running");
    assert.equal(paused.calls, 2);
    external.remote.release("MCP_FIRST_AFTER_SECOND_SUBMISSION");
    await until(
      "both original MCP replies became canonical and the observer settled the turn",
      async () => {
        const {
          rows: [row],
        } = await pool.query(
          `select t.state,
        (select count(*)::int from pma_segments.messages m where m.tenant_id=t.tenant_id and m.flow_id=t.flow_id
          and m.role='toolResult' and m.content::jsonb#>>'{model,0,toolName}'=$2) as results
        from pma_segments.turns t where t.id=$1`,
          [turnId, external.name],
        );
        return row?.state === "completed" && row.results === 2;
      },
    );
    assert.equal(external.remote.state.calls.length, 2);
    const scheduled = await claimedInput(
      session,
      fake.prompt("observer_schedule", { kind: "schedule", rounds: 1 }),
      "turn:" + randomUUID(),
    );
    await until(
      "observer registered a plan and completed its originating Turn",
      async () =>
        (
          await pool.query(
            `select from public.session_schedules p join pma_segments.turns t on t.tenant_id=p.tenant_id
        where p.session_id=$1 and p.name='observer_schedule' and t.id=$2 and t.state='completed'`,
            [session, scheduled.turnId],
          )
        ).rowCount,
    );
    const holdObserver = await pool.connect();
    let refused;
    try {
      await holdObserver.query("begin");
      const held = await holdObserver.query(
        `select partition from pma_segments.session_observer_partitions
        where partition=$1 for update`,
        [partition],
      );
      assert.equal(held.rowCount, 1);
      refused = await claimedInput(
        session,
        fake.prompt("refused_mail", {
          kind: "mail",
          rounds: 1,
          refuseMail: true,
        }),
        "turn:" + randomUUID(),
      );
      await until(
        "mail intent precedes a reserved fault seal",
        async () =>
          (
            await pool.query(
              `select from pma_segments.native_tool_intents where tenant_id=$1 and flow_id=$2
          and content::jsonb->>'toolName'='send_message'`,
              [identity.tenantId, session],
            )
          ).rowCount,
      );
      await pool.query("update pma_segments.turns set output_seal_id=$2 where id=$1", [
        refused.turnId,
        randomUUID(),
      ]);
    } finally {
      await holdObserver.query("rollback");
      holdObserver.release();
    }
    await until(
      "observer records the refusal while only the fault seal ID is reserved",
      async () =>
        (
          await pool.query(
            `select from pma_segments.subagent_deliveries d join pma_segments.turns t on t.id=d.root_id
        where d.root_id=$1 and d.tool='send_message' and d.value->>'isError'='true'
          and t.output_seal_id is not null and t.output_sealed_at is null`,
            [refused.turnId],
          )
        ).rowCount,
    );
    await pool.query(
      "update pma_segments.turns set output_seal_id=null where id=$1 and output_sealed_at is null",
      [refused.turnId],
    );
    await until(
      "definite mail refusal returned and its Turn settled",
      async () =>
        (
          await pool.query(
            `select from pma_segments.turns t join pma_segments.messages m on m.tenant_id=t.tenant_id
        and m.flow_id=t.flow_id where t.id=$1 and t.state='completed' and m.role='toolResult'
        and m.content::jsonb#>>'{model,0,toolName}'='send_message'
        and m.content::jsonb#>>'{model,0,isError}'='true'`,
            [refused.turnId],
          )
        ).rowCount,
    );
    console.log(
      JSON.stringify({
        event: "session.observer_mcp_order",
        remoteCalls: 2,
        startedWhileFirstReplyHeld: true,
        scheduleSettled: true,
        refusedMailSettled: true,
      }),
    );
  } else if (load && process.argv.includes("--mcp-inflight-handoff")) {
    const first = await startWorker(0);
    const { turnId } = await claimedInput(
      session,
      fake.prompt("mcp_loss", { kind: "mcp", rounds: 1, toolName: external.name }),
      "turn:" + randomUUID(),
    );
    const op = await until("admitted MCP and remote call", async () => {
      const {
        rows: [intent],
      } = await pool.query(
        `select t.lease_id as writer,m.content::jsonb as intent,m.source_partition,m.source_offset
        from pma_segments.turns t join pma_segments.native_tool_intents m on m.tenant_id=t.tenant_id and m.flow_id=t.flow_id
        where t.id=$1 and m.content::jsonb->>'toolName'=$2`,
        [turnId, external.name],
      );
      return external.remote.state.calls.length === 1 && intent;
    });
    docker(["kill", first]);
    await pool.query(
      "update public.session_leases set valid_until=clock_timestamp() where lease_id=$1",
      [op.writer],
    );
    await until(
      "ordered fault before replacement",
      async () =>
        (
          await pool.query(
            "select from pma_segments.messages m join public.session_leases l on l.tenant_id=m.tenant_id and l.pi_session_id=m.content::jsonb->>'sessionId' and l.fencing_token=m.source_generation where m.role='pma.writer-seal' and l.lease_id=$1",
            [op.writer],
          )
        ).rowCount,
    );
    const early = process.argv.includes("--early-reply");
    if (early) {
      const { readRetained } =
        await import("./experiments/minimal-session-storage/check-derived-projection-position.mjs");
      const at = Number(op.source_offset);
      const [wire] = await readRetained(kafka.brokers, topic, op.source_partition, at, at + 1);
      const { decodeWorkspaceFact } =
        await import("./experiments/minimal-session-storage/workspace-operations.mjs");
      const reply = decodeWorkspaceFact(wire.value).fact.tools.find(
        (t) => t.operationId === op.intent.operationId,
      ).replyRecovery;
      external.remote.release("RECOVER_ORIGINAL_MCP");
      await until(
        "late reply reached A's mailbox before B started",
        async () =>
          BigInt((await admin.fetchTopicOffsets(reply.topic))[0].high) > BigInt(reply.offset),
      );
    }
    const second = await startWorker(1);
    await until(
      "B reported unknown without waiting for the physical reply",
      async () =>
        offeredDirectories.some((o) => o.sawUnknownMcp) &&
        (
          await pool.query("select from pma_segments.turns where id=$1 and state='completed'", [
            turnId,
          ])
        ).rowCount,
      60000,
    );
    if (!early) external.remote.release("RECOVER_ORIGINAL_MCP");
    assert(
      !docker([
        "exec",
        second,
        "sh",
        "-c",
        "test ! -e /tmp/original-wait.json || echo unexpected-wait",
      ]).trim(),
    );
    const { rows: results } = await pool.query(
      "select content from pma_segments.messages where role='toolResult' and content::jsonb#>>'{model,0,toolCallId}'=$1",
      [op.intent.nativeCallId],
    );
    assert.equal(results.length, 1);
    assert(results[0].content.includes("tool_operation_outcome_unknown"));
    assert(!offeredDirectories.some((o) => o.sawOriginalMcp));
    assert.deepEqual(external.remote.state.calls, ["echo"]);
    console.log(
      JSON.stringify({
        event: "mcp.inflight_takeover",
        early,
        physicalCalls: 1,
        toolResults: 1,
        originalWait: false,
        outcome: "unknown",
      }),
    );
  } else if (load && process.argv.includes("--mcp-selection")) {
    const first = await startWorker(0);
    const to = await httpMcpFixture();
    clean.push(() => to.close());
    const submitted = await claimedInput(
      session,
      fake.prompt("mcp_selection", {
        kind: "mcp",
        rounds: 1,
        toolName: external.name,
        firstByteMs: 4000,
      }),
      "turn:" + randomUUID(),
    );
    await until("sampling with the original MCP connection", () => fake.metrics().inflight > 0);
    docker(["kill", first]);
    const { connection: previous } = await external.connections.read(external.actor, external.id);
    await external.connections.save(external.actor, external.id, {
      expectedRevision: previous.revision,
      name: previous.name,
      endpoint: to.url,
      visibility: "personal",
      enabled: true,
      allowedTools: null,
      credential: { kind: "bearer", token: "fixture-token" },
    });
    await until("revised MCP endpoint published", async () => {
      const {
        rows: [r],
      } = await pool.query(
        `select p.generation from tool_catalog_publication p join mcp_connections c on p.scope='mcp:'||c.id::text
        where c.id=$1 and c.checked_revision=c.revision and c.status='ready' and p.mcp->>'revision'=c.revision::text and p.published_generation=p.generation and (p.mcp->>'enabled')::boolean`,
        [external.id],
      );
      return r;
    });
    const oldRequests = offeredDirectories.length;
    assert(oldRequests > 0 && offeredDirectories.every((r) => !r.changedMcp.length));
    await startWorker(1);
    await until(
      "replacement settled interrupted tool request",
      async () =>
        (
          await pool.query(
            `select id from pma_segments.turns where id=$1 and state in ('completed','failed','cancelled')`,
            [submitted.turnId],
          )
        ).rowCount,
      65000,
    );
    console.log(
      JSON.stringify({
        event: "session.mcp.selection",
        oldCalls: external.remote.state.calls,
        newCalls: to.state.calls,
      }),
    );
    // A had no tool intent. B issues a fresh model request with the updated catalog.
    assert.deepEqual(external.remote.state.calls, []);
    assert(
      offeredDirectories[oldRequests]?.changedMcp.includes(external.name),
      "The replacement model must see the changed MCP destination",
    );
    assert.deepEqual(to.state.calls, ["echo"]);
    assert.equal(
      (
        await pool.query(
          `select from pma_segments.messages m join pma_segments.turns t on t.tenant_id=m.tenant_id and t.flow_id=m.flow_id
          where t.id=$1 and m.role='toolResult' and m.source_offset<=t.output_seal_offset
          and m.source_offset>coalesce((select max(p.output_seal_offset) from pma_segments.turns p where p.tenant_id=t.tenant_id and p.flow_id=t.flow_id and p.mailbox_position<t.mailbox_position),-1)`,
          [submitted.turnId],
        )
      ).rowCount,
      1,
    );
  } else if (load && process.argv.includes("--session-defaults")) {
    await checkServingSessionDefaults({ api, apiUrl, identity, project, pool, fake });
  } else if (load && retryText) {
    const { checkModelStreamRetry } =
      await import("./experiments/minimal-session-storage/check-model-stream-retry.mjs");
    await checkModelStreamRetry({
      api,
      session,
      pool,
      db,
      fake,
      until,
      startWorker,
      retryText,
      retryInputs,
    });
  } else if (load && process.argv.includes("--wedged-worker")) {
    const { checkWedgedWorker } =
      await import("./experiments/minimal-session-storage/check-wedged-worker.mjs");
    await checkWedgedWorker({
      api,
      pool,
      project,
      session,
      fake,
      startWorker,
      docker,
      until,
      health,
      hostPort: hostPorts[0],
      deadline: process.argv.includes("--hard-drain"),
    });
  } else if (load && process.argv.includes("--session-management")) {
    const { checkSessionManagement } =
      await import("./experiments/minimal-session-storage/check-session-management.mjs");
    await checkSessionManagement({
      api,
      apiUrl,
      pgUrl: pgFix.url,
      pool,
      project,
      identity,
      session,
      until,
      fake,
      startWorker,
      outsiderToken: operator.credential.token,
      pausePublisher: () => docker(["pause", commandRole]),
      resumePublisher: () => docker(["unpause", commandRole]),
      restartApi: async () => {
        docker(["restart", "-t", "3", apiRole]);
        await until("restarted Session API", () => health(apiPort), 45000);
      },
    });
  } else if (load && process.argv.includes("--browser-stop")) {
    const web = await startWeb();
    await startWorker(0);
    await withChromePage({ profilePrefix: "session-position-stop-" }, async (page) => {
      await page.navigate(web);
      const logged = await page.evaluate(
        `fetch('/v1/auth/login',{method:'POST',headers:{'content-type':'application/json'},body:JSON.stringify(${JSON.stringify({ username, password: pass })})}).then(r=>r.status)`,
      );
      assert(logged < 300);
      await page.navigate(web + "/?session=" + session);
      await page.waitFor(
        "document.querySelector('.product-conversation-heading strong')?.textContent===" +
          JSON.stringify(title),
        20000,
      );
      let posted, status;
      const path = "/v1/sessions/" + session + "/stop";
      page.onNetworkEvent((method, m) => {
        if (method === "Network.requestWillBeSent" && new URL(m.request.url).pathname === path) {
          assert(
            !Object.keys(m.request.headers).some((k) => k.toLowerCase() === "idempotency-key"),
          );
          posted = JSON.parse(m.request.postData);
        }
        if (method === "Network.responseReceived" && new URL(m.response.url).pathname === path)
          status = m.response.status;
      });
      await api.acceptTurn(
        session,
        fake.prompt("browser_stop", { firstByteMs: 20000 }),
        randomUUID(),
      );
      await page.waitFor("document.querySelector('.product-stop-button:not(:disabled)')", 15000);
      await page.evaluate("document.querySelector('.product-stop-button').click()");
      await until("Chrome Stop acknowledged", () => status, 15000);
      assert.equal(status, 202);
      assert.deepEqual(Object.keys(posted), ["position"]);
      assert.deepEqual(Object.keys(posted.position).sort(), ["historyFlow", "offset"]);
      await until(
        "control settled Chrome Stop",
        async () => (await api.getSessionWorkStatus(session)).phase === "closed",
      );
      await page.waitFor(
        "document.querySelector('.product-send-button') && !document.querySelector('.product-stop-button')",
      );
      console.log("chrome_position_stop_passed one_public_position_no_click_key");
    });
  } else if (immutableOpener) {
    const { checkImmutableOpener } =
      await import("./experiments/minimal-session-storage/check-immutable-opener.mjs");
    await checkImmutableOpener({ api, session, identity, pool, fake, startWorker, until, docker });
  } else if (load && process.argv.includes("--terminal-order")) {
    assert(!mixed && !profileClaims);
    await checkTerminalOrder({
      admin,
      api,
      pool,
      session,
      partitions,
      topic,
      brokers: kafka.brokers,
      fake,
      startWorker,
      until,
      stop: process.argv.includes("--with-stop"),
    });
  } else if (load && process.argv.includes("--large-answer")) {
    await startWorker(0);
    const sizes = [1024 * 1024, 4 * 1024 * 1024 - 16 * 1024];
    for (const size of sizes) {
      const prompt = fake.prompt("large_" + size, {
        outputBytes: size,
        chunkBytes: 32768,
        chunkMs: 2,
      });
      await api.acceptTurn(session, prompt, "turn:" + randomUUID());
      const saved = await until(
        "complete large assistant response and writer seal",
        async () =>
          (
            await pool.query(
              `select m.source_offset as answer, endrow.source_offset as seal,
          octet_length(m.content::json#>>'{model,0,content,0,text}')::int as bytes,md5(m.content::json#>>'{model,0,content,0,text}') as body_hash from pma_segments.messages m
          join pma_segments.turns t on t.tenant_id=m.tenant_id and t.flow_id=m.flow_id and t.state='completed'
          join pma_segments.messages endrow on endrow.tenant_id=t.tenant_id and endrow.flow_id=t.flow_id
            and endrow.role='pma.writer-seal' and endrow.source_generation=t.fencing_token and endrow.source_offset=t.output_seal_offset
          join pma_segments.sessions s on s.tenant_id=t.tenant_id and s.flow_id=t.flow_id
          where s.id=$1 and m.source_offset<endrow.source_offset
            and m.role='assistant' and octet_length(m.content)>=$2
          and octet_length(m.content::json#>>'{model,0,content,0,text}')=$2`,
              [session, size],
            )
          ).rows[0],
        90000,
      );
      const prefix = "PMA_DONE large_" + size + "\n";
      assert.equal(
        saved.body_hash,
        createHash("md5")
          .update(prefix + "x".repeat(size - prefix.length))
          .digest("hex"),
      );
      assert(BigInt(saved.answer) < BigInt(saved.seal));
      console.log(JSON.stringify({ event: "session.large_answer", ...saved }));
    }
  } else if (load && process.argv.includes("--stream-owners")) {
    await startWorker(0);
    const windows = new Map();
    windows.set(kafkaProducerLane(session, partitions), session);
    for (let i = 0; windows.size < partitions && i < 100; i++) {
      const { sessionId: id } = await api.createSession(
        project.projectId,
        project.workspaceId,
        "Assignment check",
        "elastic",
      );
      windows.set(kafkaProducerLane(id, partitions), id);
    }
    assert.equal(windows.size, partitions);
    for (const [p, id] of windows)
      await api.acceptTurn(id, fake.prompt("owner_" + p), "turn:" + randomUUID());
    await until(
      "sealed history on each source partition",
      async () =>
        (
          await pool.query(
            "select count(distinct source_partition)::int as n from pma_segments.messages where role='pma.writer-seal'",
          )
        ).rows[0].n === partitions,
    );
    const http = await port();
    launchProjector("projector-peer", http, await port());
    await until("new Projector caught up its assigned partitions", () => health(http), 45000);
    const proofPath = "/internal/session/seal-bounds";
    assert.equal((await fetch(runtimeUrl + proofPath)).status, 401);
    const certified = await until(
      "four seals from two ready owners",
      async () => {
        const views = await Promise.all(
          [runtimeUrl, url(http)].map(async (base) => {
            const response = await fetch(base + proofPath, { headers });
            assert(response.ok);
            assert.equal(response.headers.get("cache-control"), "no-store");
            return response.json();
          }),
        );
        const parts = views.flatMap((v) => v.partitions);
        if (
          views.some((v) => !v.partitions.length) ||
          parts.length !== partitions ||
          new Set(parts.map((p) => p.partition)).size !== partitions ||
          parts.some((p) => p.throughSealOffset === null)
        )
          return false;
        assert.equal(views[0].databaseStart, views[1].databaseStart);
        return parts;
      },
      30000,
    );
    const { rows: sealed } = await pool.query(
      "select source_partition,source_offset from pma_segments.messages where role='pma.writer-seal'",
    );
    assert.deepEqual(
      certified.map((p) => [p.partition, p.throughSealOffset]).sort(),
      sealed.map((r) => [r.source_partition, String(r.source_offset)]).sort(),
    );
    let redirected = 0;
    for (const [p, id] of windows) {
      const fetchOwner = (origin) =>
        new Promise((resolve, reject) => {
          const ws = new WebSocket(origin.replace(/^http/, "ws") + "/internal/v1/session-link", {
            headers,
          });
          const timer = setTimeout(() => {
            ws.terminate();
            reject(Error("Owner watch timed out"));
          }, 10000);
          ws.on("error", reject);
          ws.on("open", () =>
            ws.send(
              JSON.stringify({ op: "watch", id: "owner", tenant: identity.tenantId, session: id }),
            ),
          );
          ws.on("message", (raw) => {
            const m = JSON.parse(raw);
            clearTimeout(timer);
            ws.close();
            resolve(m);
          });
        });
      const [a, b] = await until(
        "cooperative stream assignment for partition " + p,
        async () => {
          const both = await Promise.all([fetchOwner(runtimeUrl), fetchOwner(url(http))]);
          return both.some((m) => m.op === "reset") ? false : both;
        },
        25000,
      );
      assert.deepEqual([a.op, b.op].sort(), ["attached", "move"]);
      const moved = a.op === "move" ? a : b;
      assert.equal(
        new URL(moved.owner).port,
        new URL(a.op === "move" ? url(http) : runtimeUrl).port,
      );
      if (a.op === "move") redirected++;
      const stop = AbortSignal.timeout(10000),
        done = new AbortController();
      await api.streamSession({
        sessionId: id,
        signal: AbortSignal.any([stop, done.signal]),
        onStatus() {},
        onEvent() {},
        onSnapshot(snapshot) {
          assert(JSON.stringify(snapshot).includes("PMA_DONE owner_" + p));
          done.abort();
        },
      });
      assert(done.signal.aborted);
    }
    assert(redirected > 0 && redirected < partitions);
    // Count established sockets belonging to the API container; test roles share the host network.
    const socketCount = () =>
      Number(
        docker([
          "exec",
          apiRole,
          "node",
          "-e",
          String.raw`
      const fs=require('node:fs'), ports=new Set([${projectorPort},${http}]), owned=new Set();
      for(const pid of fs.readdirSync('/proc').filter(s=>/^[0-9]+$/.test(s))){
        try {for(const fd of fs.readdirSync('/proc/'+pid+'/fd')){
          try {owned.add(fs.readlinkSync('/proc/'+pid+'/fd/'+fd));}catch{}
        }}catch{}
      }
      let n=0;for(const file of ['tcp','tcp6']) for(const s of fs.readFileSync('/proc/net/'+file,'utf8').trim().split('\n').slice(1)){
        const row=s.trim().split(/\s+/);if(row[3]==='01'&&ports.has(parseInt(row[2].split(':')[1],16))&&owned.has('socket:['+row[9]+']'))n++;
      }console.log(n);`,
        ]).trim(),
      );
    const active = [],
      end = new AbortController();
    const watch = async (id) => {
      const ready = Promise.withResolvers();
      const stream = api.streamSession({
        sessionId: id,
        signal: end.signal,
        onStatus() {},
        onEvent() {},
        onSnapshot() {
          ready.resolve();
        },
      });
      active.push(stream);
      await Promise.race([
        ready.promise,
        stream.then(() => {
          throw Error("Viewer ended before snapshot");
        }),
        delay(10000, undefined, { ref: false }).then(() => {
          throw Error("Viewer missed snapshot");
        }),
      ]);
    };
    try {
      for (const id of windows.values()) await watch(id);
      const withFour = socketCount();
      for (const id of windows.values()) await watch(id);
      const withEight = socketCount();
      assert(
        withFour >= 2 && withEight === withFour,
        "New viewers must share the existing owner links",
      );
      console.log(
        JSON.stringify({
          event: "session.stream.owners",
          partitions,
          redirected,
          viewers: 8,
          withFour,
          withEight,
        }),
      );
    } finally {
      end.abort();
      await Promise.allSettled(active);
    }
  } else if (load && process.argv.includes("--stream-replay")) {
    assert(!mixed && !profileClaims);
    await checkStreamReplay({
      api,
      pool,
      session,
      project,
      partitions,
      partitionFor: kafkaProducerLane,
      fake,
      until,
      startWorker,
      pause: (name) => docker(["pause", name]),
      resume: (name) => docker(["unpause", name]),
      restartProjector: async (partition) => {
        const proof = async () => {
          const reply = await fetch(runtimeUrl + "/internal/session/seal-bounds", { headers });
          if (!reply.ok) return;
          return (await reply.json()).partitions.find((p) => p.partition === partition);
        };
        const previous = await until(
          "interrupted draft in broker checkpoint",
          async () => {
            const b = await proof();
            return b?.durableDraftChunks > 0 && b;
          },
          15000,
        );
        docker(["kill", projectorRole]);
        launchProjector("projector-replacement", projectorPort, wakePort);
        await until("fresh Projector container ready", () => health(projectorPort), 45000);
        const next = await until(
          "fresh container adopted shared draft",
          async () => {
            const b = await proof();
            return b?.restoredDraftThrough != null && b.adoptedDraftBlocks > 0 && b;
          },
          15000,
        );
        assert.notEqual(next.assignment, previous.assignment);
        assert(BigInt(next.restoredDraftThrough) >= BigInt(previous.draftThrough));
        console.log(
          JSON.stringify({
            event: "draft.broker_restore",
            partition,
            sourceReplay: next.replayFrom,
            sharedThrough: next.restoredDraftThrough,
            adoptedBlocks: next.adoptedDraftBlocks,
          }),
        );
      },
    });
  } else if (load && process.argv.includes("--schedule-steer")) {
    await startWorker(0);
    await checkScheduledSteer({
      api,
      project,
      pool,
      db,
      fake,
      until,
      identity,
      tool: external.name,
      verifyStopScope: true,
      heldMcp: external.remote,
      pauseApi: () => docker(["pause", apiRole]),
      resumeApi: () => docker(["unpause", apiRole]),
    });
  } else if (load && process.argv.includes("--stream-handoff")) {
    assert(!mixed && !profileClaims, "Use the real serving Worker for a stream handoff");
    await checkStreamHandoff({
      api,
      pool,
      session,
      stopAfterLoss: process.argv.includes("--stop-after-loss"),
      holdControl: process.argv.includes("--stop-before-control"),
      forkAtStop: process.argv.includes("--fork-at-stop"),
      stopDuringStream: process.argv.includes("--stop-during-stream"),
      observedRequests: offeredDirectories,
      fake,
      until,
      startWorker,
      kill: async (name) => {
        if (process.argv.includes("--restart-projector-first")) {
          // Kill both before either can finish the response or write a handoff.
          // Unpausing a Worker with a buffered final response races SIGKILL.
          docker(["kill", projectorRole]);
          docker(["kill", name]);
          docker(["start", projectorRole]);
          await until(
            "replacement Projector after both failures",
            () => health(projectorPort),
            30000,
          );
        } else {
          docker(["kill", name]);
        }
      },
      prune: process.argv.includes("--prune-first"),
    });
  } else if (load) {
    const rate = Number(process.env.PI_CLOUD_CHECK_ARRIVALS_PER_SECOND ?? 0);
    const count = Number(process.env.PI_CLOUD_CHECK_TURNS ?? 192),
      parallel = 64;
    assert(Number.isSafeInteger(count) && count >= 1 && count <= 4096);
    assert(Number.isSafeInteger(rate) && rate >= 0 && rate <= 1000);
    const sessions = [];
    for (let at = 0; at < count; at += 16)
      sessions.push(
        ...(await Promise.all(
          Array.from({ length: Math.min(16, count - at) }, (_, i) =>
            api.createSession(
              project.projectId,
              project.workspaceId,
              "Load " + (at + i),
              "elastic",
            ),
          ),
        )),
      );
    if (mixed)
      mixedSessionsFile = await file(
        "mixed-sessions",
        JSON.stringify(sessions.map(({ sessionId }) => sessionId)),
      );
    const workerName = await startWorker(0);
    async function pgCpu() {
      const {
        rows: [r],
      } = await pool.query(`select
        pg_current_wal_insert_lsn() as lsn, substring(body from 'usage_usec ([0-9]+)')::float8/1000 cpu_ms,
        substring(body from 'nr_throttled ([0-9]+)')::int periods,
        n_tup_upd::float8 as turn_updates,n_tup_hot_upd::float8 as turn_hot_updates
        from pg_read_file('/sys/fs/cgroup/cpu.stat') body,pg_stat_user_tables
        where schemaname='pma_segments' and relname='turns'`);
      return r;
    }
    let sqlProfile;
    if (profileSql) {
      const { projectionWindowProfile } =
        await import("./experiments/minimal-session-storage/projection-window-profile.mjs");
      sqlProfile = await projectionWindowProfile(pool);
      clean.push(() => sqlProfile.close());
    }
    const initialCpu = await pgCpu();
    let cursor = 0;
    const begin = performance.now(),
      windows = [];
    let ids = [];
    const retainedSourceSamples = [],
      launchDelays = [],
      admissionAckSamples = [];
    let sampling = false,
      peakRetainedSourceDistance = 0,
      sampleError;
    const retainedDistancesNow = async () => {
      const offsets = await admin.fetchTopicOffsets(topic),
        positions = await pool.query(
          "select p as partition,pma_segments.retained_projection_next($1,p) as next_offset from pma_segments.installation i cross join lateral generate_series(0,i.partitions-1) p",
          [topic],
        );
      return offsets.map((o) =>
        Math.max(
          0,
          Number(
            BigInt(o.high) -
              BigInt(positions.rows.find((p) => p.partition === o.partition)?.next_offset ?? 0),
          ),
        ),
      );
    };
    const checkSealBounds = mixed && process.argv.includes("--pull-seal-bounds");
    const pullTimes = [],
      lastSeal = new Map();
    let nextPull = begin;
    const timer = setInterval(async () => {
      if (sampling) return;
      sampling = true;
      try {
        if (checkSealBounds && performance.now() >= nextPull) {
          const at = performance.now();
          nextPull = at + 1500;
          const response = await fetch(runtimeUrl + "/internal/session/seal-bounds", {
            headers,
            signal: AbortSignal.timeout(10000),
          });
          assert(response.ok);
          const view = await response.json();
          assert.equal(view.partitions.length, partitions);
          for (const { assignment, throughSealOffset } of view.partitions) {
            const high = throughSealOffset === null ? -1n : BigInt(throughSealOffset);
            assert(high >= (lastSeal.get(assignment) ?? -1n));
            lastSeal.set(assignment, high);
          }
          pullTimes.push(performance.now() - at);
        }
        const partitionLag = await retainedDistancesNow();
        const lag = partitionLag.reduce((sum, n) => sum + n, 0);
        await sqlProfile?.sample(lag, partitionLag);
        peakRetainedSourceDistance = Math.max(peakRetainedSourceDistance, lag);
        if (rate)
          retainedSourceSamples.push({
            ms: Math.round(performance.now() - begin),
            admitted: windows.length,
            retainedSourceDistance: lag,
          });
      } catch (e) {
        sampleError = e;
      } finally {
        sampling = false;
      }
    }, 250);
    timer.unref();
    clean.push(() => clearInterval(timer));
    await Promise.all(
      Array.from({ length: parallel }, async () => {
        for (;;) {
          const i = cursor++;
          if (i >= count) return;
          if (rate) {
            const due = begin + (i * 1000) / rate,
              remaining = due - performance.now();
            if (remaining > 0) await delay(remaining);
            launchDelays.push(Math.max(0, performance.now() - due));
          }
          const prompt = mixed ? "Run the fixed test tool." : fake.prompt("turn_" + i);
          const key = "turn:" + randomUUID();
          const sentAt = performance.now();
          const a = await api.acceptTurn(sessions[i].sessionId, prompt, key);
          admissionAckSamples.push(performance.now() - sentAt);
          assert.equal(a.kind, "input");
          assert(a.inputId);
          windows.push(sessions[i].sessionId);
        }
      }),
    );
    const admittedMs = performance.now() - begin;
    const admissionAckMs = distribution(admissionAckSamples);
    assert.equal(admissionAckMs.count, count);
    try {
      await until(
        "all load Turns sealed",
        async () =>
          (
            await pool.query(
              `select count(*)::int n from pma_segments.sessions s join pma_segments.turns t
              on t.tenant_id=s.tenant_id and t.flow_id=s.flow_id
              where s.tenant_id=$2 and s.id=any($1::uuid[]) and t.output_sealed_at is not null`,
              [windows, identity.tenantId],
            )
          ).rows[0].n === count,
        300000,
      );
    } catch (error) {
      clearInterval(timer);
      const states = await pool.query(
        `select t.state,(pma_segments.segment_fault_cutoff(t.tenant_id,t.id)>0) as recovering,count(*)::int as turns
        from pma_segments.sessions s join pma_segments.turns t on t.tenant_id=s.tenant_id and t.flow_id=s.flow_id
        where s.tenant_id=$2 and s.id=any($1::uuid[]) group by 1,2 order by 1,2`,
        [windows, identity.tenantId],
      );
      console.error(
        JSON.stringify({
          event: "session.settlement.timeout",
          turns: states.rows,
          lastSample: retainedSourceSamples.at(-1),
          peakRetainedSourceDistance,
        }),
      );
      throw error;
    }
    const allSealedObservationMs = Date.now(),
      elapsedMs = performance.now() - begin;
    clearInterval(timer);
    ids = (
      await pool.query(
        `select t.id from pma_segments.sessions s join pma_segments.turns t
        on t.tenant_id=s.tenant_id and t.flow_id=s.flow_id
        where s.tenant_id=$1 and s.id=any($2::uuid[])`,
        [identity.tenantId, windows],
      )
    ).rows.map((r) => r.id);
    assert.equal(ids.length, count, "Every measured Session opens exactly one Turn");
    const finalCpu = await pgCpu();
    await sqlProfile?.report();
    const {
      rows: [wal],
    } = await pool.query("select pg_wal_lsn_diff($1::pg_lsn,$2::pg_lsn)::float8 bytes", [
      finalCpu.lsn,
      initialCpu.lsn,
    ]);
    if (sampleError) throw sampleError;
    if (checkSealBounds) assert(pullTimes.length > 0 && lastSeal.size >= partitions);
    const {
      rows: [timing],
    } = await pool.query(
      `select count(*) filter(where t.state='completed')::int completed,
     percentile_cont(0.95) within group(order by extract(epoch from t.started_at-coalesce(opener.accepted_at,t.created_at))*1000) queue_to_grant_p95_ms,
     percentile_cont(0.95) within group(order by extract(epoch from (b.content::jsonb->>'occurredAt')::timestamptz-t.started_at)*1000) grant_to_terminal_p95_ms,
     percentile_cont(0.99) within group(order by extract(epoch from b.created_at-(b.content::jsonb->>'occurredAt')::timestamptz)*1000) terminal_history_insert_p99_ms,
     percentile_cont(0.95) within group(order by extract(epoch from t.settled_at-b.created_at)*1000) observer_settlement_p95_ms,
     percentile_cont(0.99) within group(order by extract(epoch from t.settled_at-b.created_at)*1000) observer_settlement_p99_ms,
     percentile_cont(0.99) within group(order by extract(epoch from t.settled_at-(b.content::jsonb->>'occurredAt')::timestamptz)*1000) terminal_settlement_p99_ms
     from pma_segments.turns t left join pma_segments.user_or_agent_messages opener on opener.turn_id=t.id and opener.starts_turn join pma_segments.messages b on b.tenant_id=t.tenant_id and b.flow_id=t.flow_id and b.role='pma.writer-seal' and b.source_generation=t.fencing_token and b.source_offset=t.output_seal_offset where t.id=any($1::uuid[])`,
      [ids],
    );
    // Reconstruct the stages from recorded clocks after the load. No extra
    // polling of the Turn tables competes with the timed workload.
    const stageSamples = rate
      ? (
          await pool.query(
            `with times as materialized (
      select coalesce(opener.accepted_at,t.created_at) as created_at,t.started_at,(b.content::jsonb->>'occurredAt')::timestamptz as occurred_at,t.settled_at from pma_segments.turns t left join pma_segments.user_or_agent_messages opener on opener.turn_id=t.id and opener.starts_turn
      join pma_segments.messages b on b.tenant_id=t.tenant_id and b.flow_id=t.flow_id and b.role='pma.writer-seal' and b.source_generation=t.fencing_token and b.source_offset=t.output_seal_offset where t.id=any($1::uuid[])
    ), boundaries as (select q,(select min(created_at) from times)+q*($2::float8/$3)*interval '1 second' as at
      from unnest(array[0.25,0.50,0.75,1.0]::float8[]) q)
    select q,count(*) filter(where created_at<=at and started_at>at)::int waiting_claim,
      count(*) filter(where started_at<=at and occurred_at>at)::int running,
      count(*) filter(where occurred_at<=at and settled_at>at)::int terminal_in_flight,
      count(*) filter(where settled_at<=at)::int settled
      from times cross join boundaries group by q order by q`,
            [ids, count, rate],
          )
        ).rows
      : undefined;
    // Each Session in this fixture starts exactly one Turn. Its persisted
    // physical epoch therefore still carries the granting transaction's xmin.
    const {
      rows: [claims],
    } = await pool.query(
      `
      select count(*)::int claim_transactions,max(n)::int largest_claim,
        max(spread_ms) grant_spread_max_ms
      from (select p.xmin::text,count(*) n,
        extract(epoch from max(t.started_at)-min(t.started_at))*1000 as spread_ms
        from pma_segments.turns t join pma_segments.sessions s on s.tenant_id=t.tenant_id and s.flow_id=t.flow_id
        join public.pi_sessions p on p.tenant_id=s.tenant_id and p.id=s.id::text
        where t.id=any($1::uuid[]) group by p.xmin::text) b`,
      [ids],
    );
    if (timing.completed !== count) {
      const { rows } = await pool.query(
        "select content::jsonb #>> '{model,0,errorMessage}' as model_error, count(*) from pma_segments.messages where role='assistant' group by 1 limit 3",
      );
      const { completed, rejected, errors, diagnostics } = fake.metrics();
      console.error("Synthetic load diagnostic", {
        completed,
        rejected,
        errors,
        diagnostics,
        rows,
      });
    }
    assert.equal(timing.completed, count);
    let visible, nativeRows;
    if (mixed) {
      const { rows } = await pool.query(
        `with outputs as (
        select t.id as turn_id,m.commit_seq,m.role,m.content::jsonb#>'{model,0}' as msg
        from pma_segments.turns t join pma_segments.messages m on m.tenant_id=t.tenant_id and m.flow_id=t.flow_id
        where t.id=any($1::uuid[]) and m.role in ('assistant','toolResult'))
        select turn_id,count(distinct commit_seq)::int n,
          array_agg(msg#>>'{content,0,id}' order by commit_seq) filter(where msg#>>'{content,0,type}'='toolCall') calls,
          array_agg(msg->>'toolCallId' order by commit_seq) filter(where role='toolResult') results,
          count(*) filter(where msg#>>'{content,0,text}'='ok')::int finals
        from outputs group by turn_id`,
        [ids],
      );
      assert.equal(rows.length, count);
      const expected = Array.from({ length: 20 }, (_, i) => "call-" + i);
      for (const r of rows) {
        assert.deepEqual(r.calls, expected);
        assert.deepEqual(r.results, expected);
        assert.equal(r.finals, 1);
      }
      visible = { n: rows.reduce((n, r) => n + r.n, 0) };
      [nativeRows] = (
        await pool.query(
          `select count(*)::int as batches,
        coalesce(sum(octet_length(m.content)),0)::bigint::text as content_bytes
        from pma_segments.turns t join pma_segments.messages m on m.tenant_id=t.tenant_id and m.flow_id=t.flow_id
        where t.id=any($1::uuid[]) and m.role='pi.native'`,
          [ids],
        )
      ).rows;
    } else {
      const {
        rows: [answer],
      } = await pool.query(
        `select count(*)::int n from pma_segments.turns t
        join pma_segments.messages m on m.tenant_id=t.tenant_id and m.flow_id=t.flow_id
        where t.id=any($1::uuid[]) and m.role='assistant' and pma_segments.native_metadata_json(m.content)#>>'{model,0,stopReason}'
          not in ('toolUse','error','aborted','pending','deferred')`,
        [ids],
      );
      assert.equal(answer.n, count);
      visible = answer;
    }
    // Every measured Turn is sealed. Check the retained history against a
    // fixed broker end and inspect any trailing records that lack an anchor.
    const drainCheckStarted = performance.now();
    const offsets = await admin.fetchTopicOffsets(topic);
    assert.equal(offsets.length, partitions);
    const positions = (
      await pool.query(
        "select p as partition,pma_segments.retained_projection_next($1,p) as next_offset from pma_segments.installation i cross join lateral generate_series(0,i.partitions-1) p",
        [topic],
      )
    ).rows;
    const retainedDistances = offsets.map((o) => ({
      partition: o.partition,
      high: o.high,
      retained: positions.find((p) => p.partition === o.partition).next_offset,
    }));
    const retainedTail = retainedDistances.reduce(
      (sum, o) => sum + Number(BigInt(o.high) - BigInt(o.retained)),
      0,
    );
    if (retainedTail !== 0)
      console.log(
        JSON.stringify({ event: "window.retained_suffix", partitions: retainedDistances }),
      );
    if (retainedTail) {
      const { verifyRetainedSuffix } =
        await import("./experiments/minimal-session-storage/verify-retained-suffix.mjs");
      const duplicates = await verifyRetainedSuffix(kafka.brokers, topic, retainedDistances, pool);
      console.log(
        JSON.stringify({
          event: "window.verified_retained_suffix",
          distance: retainedTail,
          duplicates,
        }),
      );
    }
    const drainVerificationMs = performance.now() - drainCheckStarted;
    let kafkaAckToSealedObservationMs;
    if (mixed) {
      const ack = await until(
        "terminal Kafka acknowledgements",
        () =>
          docker(["logs", workerName], {
            maxBuffer: 8 * 1024 * 1024,
            stdio: ["ignore", "pipe", "pipe"],
          })
            .split("\n")
            .filter((line) => line.includes('"event":"fixture.terminal-acks"'))
            .map((line) => JSON.parse(line))
            .findLast((v) => v.terminalAcks === count),
        5000,
      );
      kafkaAckToSealedObservationMs = allSealedObservationMs - ack.lastTerminalAckMs;
    }
    if (mixed) {
      const {
        rows: [evidence],
      } = await pool.query(
        `select count(*)::int stamps,count(distinct t.id)::int turns from pma_segments.turns t
        join pma_segments.messages m on m.tenant_id=t.tenant_id and m.flow_id=t.flow_id
        where t.id=any($1::uuid[]) and m.source_session_id is not null`,
        [ids],
      );
      assert.deepEqual(evidence, { stamps: count, turns: count });
    }
    if (profileQueue || profileMessages) {
      const timingLogs = (name) =>
        docker(["logs", name], {
          maxBuffer: 16 * 1024 * 1024,
          stdio: ["ignore", "pipe", "pipe"],
        });
      if (profileMessages) {
        const { reportMessageQueue } =
          await import("./experiments/minimal-session-storage/message-queue-report.mjs");
        reportMessageQueue(
          ids,
          measuredFrames,
          timingLogs(projectorRole),
          timingLogs(workerName),
          queueRecords,
        );
      } else {
        const { reportTerminalQueue } =
          await import("./experiments/minimal-session-storage/terminal-queue-report.mjs");
        await reportTerminalQueue(pool, ids, timingLogs(projectorRole), timingLogs(workerName));
      }
    }
    if (profileSql) {
      for (const line of docker(["logs", projectorRole], {
        maxBuffer: 16 * 1024 * 1024,
        stdio: ["ignore", "pipe", "pipe"],
      }).split("\n")) {
        if (line.startsWith('{"event":"window.reader_sample"')) console.log(line);
      }
    }
    console.log(
      JSON.stringify({
        mode: mixed ? "mixed-claim-replay" : "text-load",
        ...(checkSealBounds
          ? { sealPulls: pullTimes.length, sealPullMs: distribution(pullTimes) }
          : {}),
        ...(mixed
          ? {
              tapeHash,
              nativeRows,
              completeCalls: count * 20,
              completeResults: count * 20,
              completeAnswers: count,
              kafkaAckToSealedObservationMs,
            }
          : {}),
        claimBatchLimit: Number(
          process.env.PI_CLOUD_SEGMENT_CLAIM_BATCH ?? defaultSessionClaimBatch,
        ),
        count,
        ...(rate
          ? {
              targetPerSecond: rate,
              launchDelayP95Ms: launchDelays.sort((a, b) => a - b)[Math.ceil(count * 0.95) - 1],
              retainedSourceSamples,
              stageSamples,
              drainMs: elapsedMs - admittedMs,
            }
          : {}),
        claimIndexInstalled,
        indexStudy,
        ...(profileClaims
          ? {
              preparedSelector: process.argv.includes("--prepare-selector"),
              selectorCpu: process.argv.includes("--selector-cpu"),
            }
          : {}),
        parallel,
        partitions,
        admittedMs,
        admissionAckMs,
        elapsedMs,
        visible: visible.n,
        visiblePerSecond: (visible.n * 1000) / elapsedMs,
        retainedSourceDistanceAtEnd: retainedTail,
        drainVerificationMs,
        peakRetainedSourceDistance,
        ...timing,
        ...claims,
        workerSlots: capacity,
        pgCpuLimit: Number(process.env.PI_CLOUD_CHECK_PG_CPUS ?? 2),
        pgWalBytesPerTurn: wal.bytes / count,
        pgCpuMs: finalCpu.cpu_ms - initialCpu.cpu_ms,
        turnUpdates: finalCpu.turn_updates - initialCpu.turn_updates,
        turnHotUpdates: finalCpu.turn_hot_updates - initialCpu.turn_hot_updates,
        pgThrottledPeriods: finalCpu.periods - initialCpu.periods,
        peakModelRequests: fake.metrics().maximumInflight,
        upstreamRequests: fake.metrics().completed,
      }),
    );
    if (profileClaims) {
      const timeline = await pgFix.durationTimeline();
      const samples = docker(["logs", workerName], { maxBuffer: 8 * 1024 * 1024 })
        .split("\n")
        .filter((l) => l.startsWith('{"measurement":"sessionClaimTiming"'))
        .map((l) => JSON.parse(l));
      assert.equal(
        samples.reduce((n, r) => n + r.size, 0),
        count,
      );
      for (const sample of samples) {
        assert.ok(sample.stages.commit.notices, "PG duration messages missing");
        for (const [label, pid, lo, hi, start, end] of sample.queries) {
          const phases = timeline.get(pid)?.slice(lo, hi);
          assert.equal(phases?.length, hi - lo, "Missing server timing for Worker query");
          assert.ok(phases.length);
          const part = sample.stages[label],
            first = phases[0],
            last = phases.at(-1);
          // Extended query phases are Parse, Bind and Execute. A named statement
          // already parsed on this connection sends only Bind and Execute.
          if (label === "selectCandidates") {
            assert.ok(phases.length === 3 || phases.length === 2);
            if (phases.length === 3) part.parses = (part.parses ?? 0) + 1;
            part.parseMs = (part.parseMs ?? 0) + (phases.length === 3 ? phases[0].duration : 0);
            part.bindMs = (part.bindMs ?? 0) + phases.at(-2).duration;
            part.executeMs = (part.executeMs ?? 0) + phases.at(-1).duration;
          }
          part.toPgMs = (part.toPgMs ?? 0) + first.end - first.duration - start;
          part.fromPgMs = (part.fromPgMs ?? 0) + end - last.end;
          part.pgSpanMs = (part.pgSpanMs ?? 0) + last.end - first.end + first.duration;
          part.loggedMs = (part.loggedMs ?? 0) + phases.reduce((n, i) => n + i.duration, 0);
        }
        if (process.argv.includes("--selector-cpu")) {
          const part = sample.stages.selectCandidates;
          assert.equal(part.cpu?.PARSE?.count ?? 0, part.parses ?? 0);
          assert.equal(part.cpu?.BIND?.count, part.calls);
          assert.equal(part.cpu?.EXECUTE?.count, part.calls);
        }
        for (const part of Object.values(sample.stages))
          assert.ok(Math.abs(part.loggedMs - part.serverMs) < 0.01, "PG log/notice mismatch");
        delete sample.queries;
        console.log(JSON.stringify(sample));
      }
    }
    await checkServingTurnReferences({ api, apiUrl, identity, project, pool, db, fake, until });
    const call = await claimedInput(
      session,
      fake.prompt("remote_echo", { kind: "mcp", rounds: 1, toolName: external.name }),
      "turn:" + randomUUID(),
    );
    await until(
      "MCP Tool result through serving roles",
      async () =>
        (
          await pool.query(
            `
      select from pma_segments.turns t join pma_segments.messages m on m.flow_id=t.flow_id and m.tenant_id=t.tenant_id
      where t.id=$1 and t.state='completed' and m.role='toolResult' and (m.content::jsonb#>>'{model,0,isError}')::boolean=false
      and m.content like '%PMA_TOOL remote_echo%'`,
            [call.turnId],
          )
        ).rowCount,
      45000,
    );
    assert.deepEqual(external.remote.state.calls, ["echo"]);
    console.log("One scoped MCP echo was executed and its canonical reply was projected.");
    await checkScheduledSteer({
      api,
      project,
      pool,
      db,
      fake,
      until,
      identity,
      tool: external.name,
    });
    if (capacity >= 2) {
      const delegated = await claimedInput(
        session,
        fake.prompt("delegation", { kind: "children", children: 1 }),
        "turn:" + randomUUID(),
      );
      await until(
        "independent parent and child sealed",
        async () => {
          const {
            rows: [r],
          } = await pool.query(
            `select t.state as parent,
          (select ct.state from pma_segments.sessions c join pma_segments.turns ct on ct.flow_id=c.flow_id and ct.tenant_id=c.tenant_id
           where c.tenant_id=t.tenant_id and c.parent_session_id=$2 and c.agent_name='child-0') as child
          from pma_segments.turns t where t.id=$1`,
            [delegated.turnId, session],
          );
          return r?.parent === "completed" && r.child === "completed";
        },
        45000,
      );
      const child = await pool.query(
        "select id from pma_segments.sessions where tenant_id=$1 and parent_session_id=$2 and agent_name='child-0'",
        [identity.tenantId, session],
      );
      assert.equal(child.rowCount, 1);
      const status = await api.getConversationStatus(child.rows[0].id);
      assert(
        status.context.estimatedTokens > 0 && status.context.window > 0,
        "Status must read the child's own history",
      );
      const view = await api.getConversation(session);
      const anchor = view.turns
        .flatMap((turn) => turn.transcript.items)
        .findLast((item) => item.kind === "text" && item.historyCursor);
      assert(anchor, "The completed parent has a visible position");
      const forked = await api.forkAtPosition(
        session,
        anchor.historyCursor,
        undefined,
        "fork:" + randomUUID(),
      );
      const sourceStatus = await api.getConversationStatus(session),
        forkStatus = await api.getConversationStatus(forked.session.sessionId);
      assert.equal(forkStatus.context.estimatedTokens, sourceStatus.context.estimatedTokens);
      assert(forkStatus.context.estimatedTokens > 0);
      console.log(
        "Named child registered, independently claimed and completed through the serving roles.",
      );
    }
    if (capacity >= 2) {
      const fresh = (
        await api.createSession(project.projectId, project.workspaceId, "Stop a child", "elastic")
      ).sessionId;
      const parent = await claimedInput(
        fresh,
        fake.prompt("child_stop", { kind: "children", children: 1, firstByteMs: 1500 }),
        "turn:" + randomUUID(),
      );
      const target = await until(
        "running child",
        async () =>
          (
            await pool.query(
              `select c.id as session,t.id as turn from pma_segments.sessions c
        join pma_segments.turns t on t.flow_id=c.flow_id and t.tenant_id=c.tenant_id where c.parent_session_id=$1 and t.state='running'`,
              [fresh],
            )
          ).rows[0],
        30000,
      );
      await api.stopSession(target.session, await browserPosition(api, target.session));
      await until(
        "targeted child Stop leaves parent able to complete",
        async () =>
          (
            await pool.query(
              `select from pma_segments.turns p,pma_segments.turns c
        where p.id=$1 and p.state='completed' and c.id=$2 and c.state='cancelled' and c.output_sealed_at is not null`,
              [parent.turnId, target.turn],
            )
          ).rowCount,
        30000,
      );
    }
    const held = await claimedInput(
      session,
      fake.prompt("stop_test", { firstByteMs: 30000 }),
      "turn:" + randomUUID(),
    );
    await until("model in flight", () => fake.metrics().inflight > 0);
    await api.stopSession(session, await browserPosition(api, session));
    await until(
      "cancelled and sealed",
      async () =>
        (
          await pool.query(
            "select 1 from pma_segments.turns where id=$1 and state='cancelled' and output_sealed_at is not null",
            [held.turnId],
          )
        ).rowCount,
    );
    console.log("Active text Stop sealed the original Turn.");
    if (mixed) {
      docker(["stop", "-t", "15", projectorRole]);
      const summary = docker(["logs", "--tail", "128", projectorRole], {
        stdio: ["ignore", "pipe", "pipe"],
      })
        .split("\n")
        .filter((line) => line.includes('"event":"session.projection.summary"'))
        .map((line) => JSON.parse(line))
        .at(-1);
      assert(summary?.commits > 0, "Missing Projector transaction measurements");
      if (count >= 32)
        assert(summary.maxRecords >= 2, "Serving consumer wrote only single-record transactions");
      console.log(JSON.stringify(summary));
    }
  } else {
    const token = "PMA-" + randomBytes(5).toString("hex");
    const web = await startWeb();
    let first;
    async function terminal(number) {
      const row = await until(
        "committed Turn " + number,
        async () =>
          (
            await pool.query(
              "select m.id,t.state,t.output_seal_id from pma_segments.turns t join pma_segments.user_or_agent_messages m on m.turn_id=t.id and m.tenant_id=t.tenant_id and m.starts_turn where m.session_id=$1 and t.mailbox_position=$2 and t.output_seal_id is not null",
              [session, number],
            )
          ).rows[0],
        180000,
      );
      assert.equal(row.state, "completed", "Model Turn failed");
      return row.id;
    }
    let t1, t2;
    const placements = new Set();
    const seenTerminals = new Set(),
      seenDeltas = new Set();
    const observe = new AbortController(),
      snapshot = Promise.withResolvers();
    const observing = api.streamSession({
      sessionId: session,
      signal: observe.signal,
      onStatus() {},
      onSnapshot: () => snapshot.resolve(),
      onObservedInput: (p) => placements.add(p.openingInputId),
      onOutput: (e) => {
        if (e.type === "turn.completed") seenTerminals.add(e.openingInputId);
        if (e.type === "assistant.text.delta") seenDeltas.add(e.openingInputId);
      },
    });
    observing.catch((e) => snapshot.reject(e));
    try {
      await until(
        "initial live snapshot",
        () => Promise.race([snapshot.promise.then(() => true), delay(200, false)]),
        15000,
      );
      await withChromePage({ profilePrefix: "pma-serving-" }, async (page) => {
        await page.navigate(web);
        const logged = await page.evaluate(
          `fetch('/v1/auth/login',{method:'POST',headers:{'content-type':'application/json'},body:JSON.stringify(${JSON.stringify({ username, password: pass })})}).then(r=>r.status)`,
        );
        assert(logged < 300, "Browser login failed");
        const bootstrapRequests = [];
        page.onNetworkEvent((method, m) => {
          if (method === "Network.responseReceived") {
            const path = new URL(m.response.url).pathname;
            if (path.startsWith("/v1/"))
              bootstrapRequests.push([
                path.replace(/[0-9a-f]{8}-[0-9a-f-]{27}/gi, ":id"),
                m.response.status,
              ]);
          }
        });
        const link = web + "/?session=" + session;
        await page.navigate(link);
        const heading =
          "document.querySelector('.product-conversation-heading strong')?.textContent===" +
          JSON.stringify(title);
        try {
          await page.waitFor(heading, 15000);
        } catch {
          await page.evaluate(
            "[...document.querySelectorAll('.product-conversation-row button')].find(b=>b.querySelector('strong')?.textContent===" +
              JSON.stringify(title) +
              ")?.click()",
          );
          try {
            await page.waitFor(heading, 15000);
          } catch (error) {
            console.error(
              JSON.stringify({
                event: "browser.session_open_failed",
                bootstrapRequests,
                screen: await page.evaluate(
                  "({path:location.pathname,headings:[...document.querySelectorAll('h1,h2')].map(e=>e.textContent?.slice(0,70)),alerts:[...document.querySelectorAll('[role=alert]')].map(e=>e.textContent?.slice(0,100))})",
                ),
              }),
            );
            throw error;
          }
        }
        const posts = [];
        page.onNetworkEvent((method, m) => {
          if (
            method === "Network.responseReceived" &&
            new URL(m.response.url).pathname.endsWith("/turns")
          )
            posts.push({ path: new URL(m.response.url).pathname, status: m.response.status });
        });
        const hasCount = (num) =>
          `[...document.querySelectorAll('.product-assistant-content')].filter(e=>e.textContent.includes(${JSON.stringify(token)})).length>=${num}`;
        async function send(prompt) {
          const selector = "document.querySelector('.product-composer textarea')";
          await page.waitFor(selector + " && !" + selector + ".disabled");
          await page.evaluate(
            `{const a=${selector};Object.getOwnPropertyDescriptor(HTMLTextAreaElement.prototype,'value').set.call(a,${JSON.stringify(prompt)});a.dispatchEvent(new Event('input',{bubbles:true}));}`,
          );
          await page.waitFor(
            "document.querySelector('.product-send-button') && !document.querySelector('.product-send-button').disabled",
          );
          const at = posts.length;
          await page.evaluate("document.querySelector('.product-send-button').click()");
          const ack = await until("browser input acknowledgement", () => posts[at], 12000);
          assert.equal(ack.path, "/v1/sessions/" + session + "/turns");
          assert(ack.status < 300, "Browser admission status " + ack.status);
        }
        await send(
          browserFixture
            ? fake.prompt(token, { chunkMs: 20 })
            : "Reply with exactly this code: " + token,
        );
        await page.waitFor(
          "document.querySelector('[data-receipt=delivered]') && !document.querySelector('[data-receipt=read]')",
          12000,
        );
        first = await startWorker(0);
        await page.waitFor("document.querySelector('[data-receipt=read]')", 45000);
        t1 = await terminal(1);
        await page.waitFor(hasCount(1));
        await page.navigate(link);
        await page.waitFor(hasCount(1));
        docker(["stop", "-t", "10", first]);
        await startWorker(1);
        // The fixture's second request can only find its benchmark plan if B
        // loaded the earlier user input. The follow-up has no embedded answer.
        await send("Repeat just the code from my previous message.");
        t2 = await terminal(2);
        await page.waitFor(hasCount(2));
        await page.navigate(link);
        await page.waitFor(hasCount(2));
        await page.waitFor(
          "document.querySelectorAll('[data-receipt=read]').length===1 && document.querySelector('[data-receipt=read]').closest('[data-opening-input-id]').dataset.openingInputId===" +
            JSON.stringify(t2),
        );
        if (browserFixture && process.argv.includes("--sidebar-management")) {
          const menu =
            "document.querySelector('.product-conversation-row.active .session-management-actions')";
          await page.waitFor(menu);
          await send(fake.prompt("sidebar_command", { firstByteMs: 30000 }));
          await page.waitFor("document.querySelector('.product-stop-button')");
          await page.evaluate(menu + ".open=true");
          await page.evaluate(menu + ".querySelectorAll('div > button')[1].click()");
          await page.waitFor(menu + ".querySelector('[role=status]')?.textContent.includes('1')");
          await until(
            "sidebar subtree Stop committed",
            async () => (await api.getSessionWorkStatus(session)).phase === "closed",
          );
          await page.evaluate(menu + ".querySelectorAll('div > button')[0].click()");
          await until(
            "sidebar explicit resume",
            async () =>
              (
                await pool.query(
                  "select not agent_mail_paused ok from pma_segments.sessions where id=$1",
                  [session],
                )
              ).rows[0]?.ok,
          );
          console.log("chrome_sidebar_stop_resume_passed");
        }
      });
      await until(
        "two live terminal events",
        () => seenTerminals.has(t1) && seenTerminals.has(t2),
        10000,
      );
      assert(
        placements.has(t1) && placements.has(t2),
        "Both Turns should publish canonical input placement",
      );
      assert(
        seenDeltas.has(t1) && seenDeltas.has(t2),
        "Expected streamed assistant text on both Turns",
      );
    } finally {
      observe.abort();
      await observing.catch((e) => {
        if (!observe.signal.aborted) throw e;
      });
    }
    for (const turnId of [t1, t2]) {
      const latest = await api.getConversation(session);
      const position = latest.timeline.records.find(
        (r) => r.section === turnId && r.item.kind === "text" && r.item.text.includes(token),
      )?.item.historyCursor;
      assert(position);
      const detail = await api.getConversation(session, { at: position });
      assert(
        JSON.stringify(
          detail.turns.flatMap((t) => t.transcript?.items.filter((i) => i.kind === "text") ?? []),
        ).includes(token),
        "Missing saved reply",
      );
    }
    const {
      rows: [n],
    } = await pool.query(
      "select count(distinct worker_id)::int n from public.session_leases where pi_session_id=$1 and released_at is not null",
      [session],
    );
    assert.equal(n.n, 2);
    console.log(
      JSON.stringify({
        result: "passed",
        turns: [t1, t2].length,
        workers: n.n,
        browserRefreshes: 2,
        sseTurnCompletions: seenTerminals.size,
        streamedTurns: seenDeltas.size,
        partition: kafkaProducerLane(session, partitions),
        elapsedMs: Date.now() - started,
      }),
    );
  }
  assert.equal(
    await pgFix.missingRelationErrors([
      "subagent_supervisor_requests",
      "public.subagent_supervisor_requests",
    ]),
    0,
  );
  if (process.argv.includes("--audit-turns")) {
    const missing = await pgFix.missingRelationErrors([
      "runs",
      "pma_segments.runs",
      "public.runs",
      "run_transitions",
      "subagent_conversations",
      "turn_control_requests",
      "session_terminal_events",
      "subagent_executions",
      "conversation_turns",
    ]);
    assert.equal(
      missing,
      0,
      "A foreground or background role still queried a retired Run relation",
    );
  }
} catch (error) {
  for (const name of names) {
    try {
      const log = spawnSync("docker", ["logs", "--tail", "65", name], { encoding: "utf8" });
      const lines = log.stdout + "\n" + log.stderr;
      console.error(
        name,
        lines
          .split("\n")
          .filter((l) => !l.startsWith("{"))
          .slice(-30)
          .join("\n")
          .slice(0, 2800),
      );
    } catch {}
  }
  throw error;
} finally {
  for (const close of clean.reverse()) await close();
}
