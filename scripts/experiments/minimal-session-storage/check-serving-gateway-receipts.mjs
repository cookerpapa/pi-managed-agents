// Real provider-gateway image, isolated #52 PG and local Responses upstream.
import assert from "node:assert/strict";
import { randomBytes, randomUUID } from "node:crypto";
import { readFile, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { provisionReceiptWriter } from "../../../packages/control-plane/src/model-receipt-writer.ts";

export async function startReceiptGateway({
  image,
  tmp,
  docker,
  clean,
  db,
  pgUrl,
  upstream,
  upstreamKeyFile,
  port,
  until,
  modelId,
}) {
  assert(image, "Set PI_CLOUD_CHECK_PROVIDER_IMAGE to the candidate CLIProxyAPI image");
  const key = randomBytes(32).toString("hex"),
    password = randomBytes(48).toString("base64url");
  await provisionReceiptWriter(db, password);
  const writer = new URL(pgUrl);
  writer.username = "pma_model_receipts";
  writer.password = password;
  const upstreamKey = (await readFile(upstreamKeyFile, "utf8")).trim();
  const config = {
    "config-version": 8,
    server: { host: "127.0.0.1", port },
    management: { "disable-control-panel": true },
    access: { "api-keys": [key] },
    oauth: { "auth-dir": "/tmp/pma-auth" },
    "api-keys": {
      codex: [
        {
          name: "fixture",
          "base-url": upstream + "/v1",
          keys: [{ "api-key": upstreamKey, "proxy-url": "direct", websockets: true }],
          models: [{ name: "pma-benchmark-serving-text", alias: modelId }],
        },
      ],
    },
  };
  const files = {
    "receipt-url": writer.href,
    "provider-config": JSON.stringify(config),
    "gateway-client-key": key,
    "receipt-observer-key": randomBytes(40).toString("hex"),
  };
  const mounts = [];
  for (const [name, value] of Object.entries(files)) {
    const path = join(tmp, name);
    await writeFile(path, value, { mode: 0o400, flag: "wx" });
    if (name !== "gateway-client-key")
      mounts.push("--mount", `type=bind,src=${path},dst=/run/pma/${name},readonly`);
  }
  const name = "pma-receipt-gateway-" + randomUUID().slice(0, 8);
  docker([
    "run",
    "-d",
    "--network",
    "host",
    "--name",
    name,
    "--user",
    process.getuid() + ":" + process.getgid(),
    "--entrypoint",
    "/CLIProxyAPI/CLIProxyAPI",
    "-e",
    "HOME=/tmp",
    "-e",
    "PI_CLOUD_MODEL_RECEIPT_DATABASE_URL_FILE=/run/pma/receipt-url",
    "-e",
    "PI_CLOUD_METERING_PATH=/tmp/source.bolt",
    "-e",
    "PI_CLOUD_METERING_KEY_FILE=/run/pma/receipt-observer-key",
    ...mounts,
    image,
    "--local-model",
    "-config",
    "/run/pma/provider-config",
  ]);
  clean.push(() => docker(["rm", "-f", name]));
  const url = "http://127.0.0.1:" + port;
  await until(
    "CLIProxyAPI ready",
    async () => {
      try {
        return (await fetch(url + "/healthz", { signal: AbortSignal.timeout(1000) })).ok;
      } catch {
        return false;
      }
    },
    30000,
  );
  return { url, keyFile: join(tmp, "gateway-client-key") };
}

export async function checkServingGatewayReceipts({
  startWorker,
  claimedInput,
  session,
  identity,
  until,
  fake,
  pool,
}) {
  await startWorker(0);
  const { turnId } = await claimedInput(
    session,
    fake.prompt("gateway_source"),
    "turn:" + randomUUID(),
  );
  const result = await until(
    "accepted answer and complete source receipts",
    async () => {
      const { rows } = await pool.query(
        `select t.state,i.id,i.context,
      array_agg(e.kind order by e.kind) as kinds,
      max((e.payload#>>'{usage,tokens,total}')::bigint) as tokens,
      bool_and(e.valuation is null) as unvalued,
      b.sealed_writer_id as writer,b.content::jsonb->>'fencingToken' as generation
      from pma_segments.turns t join model_invocations i on i.tenant_id=t.tenant_id and i.work_id=t.id
      join model_metering_events e on e.invocation_id=i.id
      join pma_segments.messages b on b.tenant_id=t.tenant_id and b.pi_session_id=t.session_id and b.source_offset=t.output_seal_offset and b.role='pma.writer-seal' and b.content::jsonb->>'outcome'='completed'
      where t.tenant_id=$1 and i.session_id=$2 and t.id=$3 group by t.id,i.id,b.sealed_writer_id,(b.content::jsonb->>'fencingToken')`,
        [identity.tenantId, session, turnId],
      );
      return (
        rows.length === 1 &&
        rows[0].state === "completed" &&
        rows[0].kinds.includes("finished") &&
        rows[0].kinds.includes("usage") &&
        rows[0]
      );
    },
    30000,
  );
  assert.deepEqual(result.kinds, ["attempt", "finished", "started", "usage"]);
  assert(Number(result.tokens) > 0 && result.unvalued);
  assert.equal(result.context.version, 2);
  assert.equal(result.context.turnId, turnId);
  assert(!Object.hasOwn(result.context, "runId"));
  assert.equal(result.context.execution.writerId, result.writer);
  assert.equal(result.context.execution.fencingToken, Number(result.generation));
  assert.equal(fake.metrics().completed, 1);
  console.log(
    JSON.stringify({
      event: "session.gateway.receipts",
      turn: "completed",
      upstreamRequests: 1,
      sourceReceipts: result.kinds.length,
      tokens: Number(result.tokens),
      meteringRunning: false,
    }),
  );
}
