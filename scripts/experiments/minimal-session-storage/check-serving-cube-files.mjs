// Operator acceptance: the production provider creates one disposable VM.
// Its only completion endpoint uses fixture TLS and the isolated Kafka cluster.
import assert from "node:assert/strict";
import { randomBytes, randomUUID } from "node:crypto";
import { execFileSync } from "node:child_process";
import { readFile } from "node:fs/promises";
import { join } from "node:path";
import { isIPv4 } from "node:net";
import { KafkaToolReplyPublisher } from "@pi-cloud/event-log";
import { ToolCompletionCapabilities } from "@pi-cloud/protocol/completion-capability";
import { CubeCompletionAdapter } from "../../../packages/cube-completion/src/adapter.ts";
import { completionServer } from "../../../packages/cube-completion/src/http-server.ts";
import { GrantedWorkspaceExecution } from "../../../packages/sandbox-control/src/granted-workspace-execution.ts";
import { grantedWorkspaceEnvironment } from "../../../packages/sandbox-control/src/granted-workspace-environment.ts";
import { SandboxControlServer } from "../../../packages/sandbox-control/src/sandbox-control-server.ts";
import { studyCubeConfig } from "./study-cube-config.mjs";
import { withMountedFileGuest } from "./fork-cube-workspace.mjs";

export async function startOwnedCubeFiles({ tmp, token, brokers, db, address }) {
  assert(isIPv4(address), "Specify the host IP reachable by the test VM");
  const key = join(tmp, "guest-check.key"),
    cert = join(tmp, "guest-check.crt");
  execFileSync(
    "openssl",
    [
      "req",
      "-x509",
      "-newkey",
      "rsa:2048",
      "-noenc",
      "-days",
      "1",
      "-subj",
      "/CN=pma-check.invalid",
      "-addext",
      "subjectAltName=DNS:pma-check.invalid",
      "-keyout",
      key,
      "-out",
      cert,
    ],
    { stdio: "ignore" },
  );
  const secret = randomBytes(48).toString("base64url"),
    ca = await readFile(cert, "utf8");
  const replies = new KafkaToolReplyPublisher(brokers, "owned-cube-" + randomUUID());
  const completed = [];
  const adapter = new CubeCompletionAdapter({
    publish: async (topic, reply) => {
      await replies.publish(topic, reply);
      if (reply.kind === "tool_result") completed.push(reply);
    },
    progress: { update() {}, forget() {} },
  });
  const server = completionServer({
    key: await readFile(key, "utf8"),
    cert: ca,
    adapter,
    authority: new ToolCompletionCapabilities(secret),
    ready: async () => {},
  });
  const ready = Promise.withResolvers(),
    done = Promise.withResolvers();
  let vm;
  try {
    await replies.start();
    await server.listen({ host: address, port: 0 });
    const issuer = {
      address,
      url: "https://pma-check.invalid:" + server.server.address().port + "/v1/completions",
      ca,
      secret,
    };
    const config = await studyCubeConfig(issuer);
    vm = withMountedFileGuest(config, async (guest) => {
      assert.equal(
        await guest.command("findmnt -n -o TARGET --mountpoint /workspace"),
        "/workspace",
      );
      const bindings = new Map(),
        failures = [];
      const work = new GrantedWorkspaceExecution({
        original: async (_scope, id) => bindings.get(id),
        environment: (op, id) => grantedWorkspaceEnvironment(db, op, id),
        ensure: async (_scope, env) => {
          assert.equal(env.toolRoot, "/workspace");
          const binding = {
            bindingId: env.requestId,
            descriptor: {
              target: guest.target,
              attachment: { activationId: env.requestId, toolRoot: env.toolRoot },
            },
            snapshot: {
              assignment: env.assignment,
              physicalActivationId: guest.allocationId,
              allowedTools: env.allowedTools,
            },
          };
          bindings.set(env.requestId, binding);
          return binding;
        },
        executor: guest.executor,
        failed: async (op, e) => {
          failures.push({ tool: op.reply.toolName, reason: e.message });
        },
      });
      const admission = new SandboxControlServer({
        host: "127.0.0.1",
        port: 0,
        serviceToken: token,
        broker: { checkHealth: async () => {}, close: async () => {} },
        workspaceGrant: (g, n) => work.offer(g, n),
      });
      try {
        ready.resolve({
          url: await admission.listen(),
          completed,
          failures,
          readFile: () => guest.command("cat /workspace/pma-check.txt"),
        });
        await done.promise;
      } finally {
        await admission.close();
        await work.close();
      }
    });
    vm.catch((e) => ready.reject(e));
    const peer = await ready.promise;
    return {
      ...peer,
      async close() {
        done.resolve();
        try {
          await vm;
        } finally {
          await server.close();
          await replies.close();
        }
      },
    };
  } catch (e) {
    done.resolve();
    try {
      await vm;
    } finally {
      await server.close();
      await replies.close();
    }
    throw e;
  }
}
export async function checkOwnedCubeFiles({
  peer,
  api,
  session,
  fake,
  pool,
  startWorker,
  claimedInput,
  until,
}) {
  await startWorker(0);
  const { turnId } = await claimedInput(
    session,
    fake.prompt("cube_files", { kind: "guest", toolName: "workspace_files", rounds: 4 }),
    randomUUID(),
  );
  await until(
    "four real Guest completions and Turn seal",
    async () => {
      if (peer.failures.length)
        throw Error("Guest operation failed: " + JSON.stringify(peer.failures));
      return (
        await pool.query("select from pma_segments.turns where id=$1 and state='completed'", [
          turnId,
        ])
      ).rowCount;
    },
    90000,
  );
  const { rows } = await pool.query(
    "select content::jsonb#>'{model,0}' as message from pma_segments.messages where run_id=$1 and role='toolResult' order by commit_seq,ordinal",
    [turnId],
  );
  assert.deepEqual(
    rows.map((r) => r.message.toolName),
    ["write", "edit", "read", "bash"],
  );
  assert(
    rows.every((r) => !r.message.isError),
    JSON.stringify(
      rows
        .filter((r) => r.message.isError)
        .map((r) => [
          r.message.toolName,
          r.message.content.filter((p) => p.type === "text").map((p) => p.text.slice(0, 260)),
        ]),
    ),
  );
  assert.equal(peer.completed.length, 4);
  assert(
    peer.completed.every(
      (reply) => reply.result?.execution === undefined && reply.execution === undefined,
    ),
  );
  assert.equal(new Set(peer.completed.map((r) => r.operationId)).size, 4);
  assert.equal(await peer.readFile(), "edited-line");
  for (const r of rows.slice(2))
    assert(r.message.content.some((block) => block.text?.includes("edited-line")));
  assert(JSON.stringify(await api.getConversation(session)).includes("edited-line"));
  console.log(
    JSON.stringify({
      event: "workspace.cube_file_tools",
      tools: rows.map((r) => r.message.toolName),
      httpsResults: peer.completed.length,
      file: "edited-line",
    }),
  );
}
