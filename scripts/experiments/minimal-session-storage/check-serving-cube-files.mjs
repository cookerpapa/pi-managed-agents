import { sql } from "kysely";
import { browserPosition } from "./check-stop-position.mjs";
// Operator acceptance: the production provider creates one disposable VM.
// Its only completion endpoint uses fixture TLS and the isolated Kafka cluster.
import assert from "node:assert/strict";
import { randomBytes, randomUUID } from "node:crypto";
import { execFileSync } from "node:child_process";
import { readFile } from "node:fs/promises";
import { join } from "node:path";
import { isIPv4 } from "node:net";
import { KafkaToolReplyPublisher, ToolProgressPublisher } from "@pi-cloud/event-log";
import { ToolPreviewBuffer } from "@pi-cloud/protocol";
import { ToolCompletionCapabilities } from "@pi-cloud/protocol/completion-capability";
import { CubeCompletionAdapter } from "../../../packages/cube-completion/src/adapter.ts";
import { completionServer } from "../../../packages/cube-completion/src/http-server.ts";
import { GrantedWorkspaceExecution } from "../../../packages/sandbox-control/src/granted-workspace-execution.ts";
import { grantedWorkspaceEnvironment } from "../../../packages/sandbox-control/src/granted-workspace-environment.ts";
import { workspaceHandoffStore } from "../../../packages/sandbox-control/src/workspace-handoff-store.ts";
import { SandboxControlServer } from "../../../packages/sandbox-control/src/sandbox-control-server.ts";
import { studyCubeConfig } from "./study-cube-config.mjs";
import { withMountedFileGuest } from "./fork-cube-workspace.mjs";

export async function startOwnedCubeFiles({
  tmp,
  token,
  dispatchToken,
  brokers,
  db,
  address,
  observation,
}) {
  await sql`select pma_segments.publish_managed_environment(id,'owned-cube-fixture') from public.sandbox_domains`.execute(
    db,
  );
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
  const progress = observation && new ToolProgressPublisher(observation.url, observation.token);
  const adapter = new CubeCompletionAdapter({
    publish: async (topic, reply) => {
      await replies.publish(topic, reply);
      if (reply.kind === "tool_result") completed.push(reply);
    },
    progress: progress ?? { update() {}, forget() {} },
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
        failures = [],
        submissions = [],
        cancellations = [];
      let bindingReads = 0;
      const work = new GrantedWorkspaceExecution({
        original: async (_scope, id) => {
          bindingReads++;
          return bindings.get(id);
        },
        handoffs: workspaceHandoffStore(db),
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
        executor: {
          async submit(binding, command, position, current, previous, beforeSubmit) {
            await guest.executor.submit(
              binding,
              command,
              position,
              current,
              previous,
              beforeSubmit,
            );
            submissions.push({
              turn: command.scope.turnId,
              operation: command.request.operationId,
              boot: binding.descriptor.target.bootId,
              observation: position.observation,
            });
          },
          async cancel(target, request) {
            await guest.executor.cancel(target, request);
            cancellations.push({ operation: request.operationId, boot: target.bootId });
          },
        },
        failed: async (op, e) => {
          failures.push({ tool: op.reply.toolName, reason: e.message });
        },
      });
      const admission = new SandboxControlServer({
        host: "127.0.0.1",
        port: 0,
        serviceToken: token,
        dispatchToken,
        broker: { checkHealth: async () => {}, close: async () => {} },
        workspaceGrant: (g, n) => work.offer(g, n),
        workspaceHandoff: (g, n) => work.handoff(g, n),
      });
      try {
        ready.resolve({
          url: await admission.listen(),
          completed,
          failures,
          submissions,
          cancellations,
          bindingReads: () => bindingReads,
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
          await progress?.close();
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
      await progress?.close();
      await replies.close();
    }
    throw e;
  }
}

export async function checkOwnedCubePreview({
  api,
  session,
  fake,
  startWorker,
  claimedInput,
  until,
}) {
  await startWorker(0);
  const abort = new AbortController(),
    preview = new ToolPreviewBuffer(),
    updates = [];
  let connected = false,
    result;
  const stream = api.streamSession({
    sessionId: session,
    signal: abort.signal,
    onStatus() {},
    onSnapshot() {
      connected = true;
    },
    onToolProgress(progress) {
      if (preview.accept(progress.update))
        updates.push({ ...progress, text: preview.current.text });
    },
    onOutput(event) {
      if (event.type === "tool.completed") result = event;
    },
  });
  try {
    await until("browser subscribed before Bash", () => connected);
    const input = await claimedInput(
      session,
      fake.prompt("cube_tool_preview", { kind: "guest", toolName: "workspace_preview", rounds: 1 }),
      randomUUID(),
    );
    const first = await until(
      "Guest emitted the first progress line",
      () => updates.find(({ text }) => text.includes("25%")),
      30000,
    );
    const change = await until(
      "Guest replaced the progress line",
      () => updates.find(({ text }) => text.includes("75%")),
      15000,
    );
    assert(!change.text.includes("25%"));
    assert.equal(first.turnId, input.inputId);
    assert.equal(change.operationId, first.operationId);
    assert.equal(change.toolCallId, first.toolCallId);
    assert.equal(result, undefined);
    await until("Guest's formal result arrived", () => result, 30000);
    assert.equal(result.payload.outcome, "completed");
    assert.equal(result.payload.toolCallId, first.toolCallId);
    assert(JSON.stringify(result.payload.output).includes("PMA_PREVIEW_DONE"));
    console.log(
      JSON.stringify({
        event: "workspace.cube_tool_preview",
        sameTool: true,
        replacedLine: true,
        completed: true,
      }),
    );
  } finally {
    abort.abort();
    await stream;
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
  unified = false,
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
    "select content::jsonb#>'{model,0}' as message from pma_segments.messages m join pma_segments.turns t on t.id=$1 and t.flow_id=m.flow_id and t.tenant_id=m.tenant_id where m.source_offset<=t.output_seal_offset and m.source_offset>coalesce((select max(p.output_seal_offset) from pma_segments.turns p where p.tenant_id=t.tenant_id and p.flow_id=t.flow_id and p.mailbox_position<t.mailbox_position),-1) and m.role='toolResult' order by commit_seq,ordinal",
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
  const next = await claimedInput(
    session,
    fake.prompt("cube_stop", { kind: "guest", rounds: 1, toolDelayMs: 10000 }),
    randomUUID(),
  );
  const running = await until("Guest accepted the long Bash", () =>
    peer.submissions.find((op) => op.turn === next.turnId),
  );
  const reads = peer.bindingReads();
  await api.stopSession(session, await browserPosition(api, session));
  await until(
    "Worker settled user Stop",
    async () =>
      (
        await pool.query("select from pma_segments.turns where id=$1 and state='cancelled'", [
          next.turnId,
        ])
      ).rowCount,
  );
  const late = await until("the admitted Bash completed after chat Stop", () =>
    peer.completed.find((r) => r.operationId === running.operation),
  );
  assert.equal(late.result.isError, false);
  assert.equal(
    peer.cancellations.some((c) => c.operation === running.operation),
    false,
  );
  assert.equal(peer.bindingReads(), reads);
  if (unified)
    assert(peer.submissions.every((submitted) => submitted.observation?.sessionId === session));
  console.log(
    JSON.stringify({
      event: "workspace.cube_file_tools",
      guestCompletedAcrossStop: true,
      cancelBindingReads: peer.bindingReads() - reads,
      tools: rows.map((r) => r.message.toolName),
      httpsResults: peer.completed.length,
      file: "edited-line",
    }),
  );
}
