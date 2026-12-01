import { afterEach, expect, it, vi } from "vitest";
import { once } from "node:events";
import { createServer, request as httpRequest, get as httpGet } from "node:http";
import type { AddressInfo, Socket } from "node:net";
import { PassThrough } from "node:stream";
import { PREVIEW_SCOPE_HEADER, SANDBOX_CONTROL_SANDBOX_PREVIEW_PATH } from "@pi-cloud/protocol";
import { previewConnectionAgent } from "../src/preview-connect.ts";
import {
  SandboxControlServer,
  type SandboxControlBackend,
} from "../../sandbox-control/src/sandbox-control-server.ts";

// Owned connection-lifetime regressions. All endpoints and streams
// belong to this process. The DB port supplies explicit test authority only;
// no production database, VM, credentials or external network is used.
const token = "terminal-review-" + "a".repeat(48);
const ids = {
  tenant: "10000000-0000-4000-8000-000000000001",
  user: "10000000-0000-4000-8000-000000000002",
  workspace: "10000000-0000-4000-8000-000000000003",
  environment: "10000000-0000-4000-8000-000000000004",
};
const scope = {
  tenantId: ids.tenant,
  userId: ids.user,
  workspaceId: ids.workspace,
  target: { kind: "development_environment" as const, environmentId: ids.environment },
  port: 4173,
  expiresAt: Date.now() + 600_000,
};
const cleanups: Array<() => void | Promise<void>> = [];
afterEach(async () => {
  for (const cleanup of cleanups.splice(0).reverse()) await cleanup();
});
const address = (server: { address(): AddressInfo | string | null }) =>
  `http://127.0.0.1:${(server.address() as AddressInfo).port}`;
async function httpOwner() {
  const server = createServer();
  const sockets = new Set<Socket>();
  server.on("connection", (socket) => {
    sockets.add(socket);
    socket.once("close", () => sockets.delete(socket));
  });
  server.listen(0, "127.0.0.1");
  await once(server, "listening");
  cleanups.push(async () => {
    for (const socket of sockets) socket.destroy();
    await new Promise<void>((resolve) => server.close(() => resolve()));
  });
  return server;
}
it("cancels an owned pending CONNECT when the outer request and agent are destroyed", async () => {
  const owner = await httpOwner();
  const entered = Promise.withResolvers<Socket>();
  owner.on("connect", (_request, socket) => {
    socket.on("error", () => {});
    socket.once("end", () => socket.end());
    socket.resume();
    entered.resolve(socket as Socket);
  });
  const agent = previewConnectionAgent(address(owner), token, scope, true);
  cleanups.push(() => agent.destroy());
  const request = httpGet("http://localhost:4173/", { agent });
  request.on("error", () => {});
  const socket = await entered.promise;
  request.destroy();
  agent.destroy(); // Same teardown used by SandboxPreviewGateway.
  await vi.waitFor(() => expect(socket.destroyed).toBe(true));
});

it("joins pending preview opens and disposes late streams during server shutdown", async () => {
  const entered = Promise.withResolvers<void>();
  const complete = Promise.withResolvers<PassThrough>();
  const stream = new PassThrough();
  let openSignal: AbortSignal | undefined;
  const backend = {
    checkHealth: async () => {},
    close: async () => {},
    openPreviewConnection: async (_scope: unknown, signal: AbortSignal) => {
      openSignal = signal;
      entered.resolve();
      return complete.promise;
    },
    providerId: "owned-review",
    activeCount: 0,
    admittedCount: 0,
    admissionWaitingCount: 0,
    maximumActiveSandboxes: 10,
    cleanPrewarmCount: 0,
  } as unknown as SandboxControlBackend;
  const server = new SandboxControlServer({
    host: "127.0.0.1",
    port: 0,
    serviceToken: token,
    terminalToken: token,
    broker: backend,
  });
  const base = await server.listen();
  cleanups.push(() => server.close());
  const request = httpRequest(new URL(SANDBOX_CONTROL_SANDBOX_PREVIEW_PATH, base), {
    method: "CONNECT",
    headers: {
      authorization: `Bearer ${token}`,
      [PREVIEW_SCOPE_HEADER]: Buffer.from(JSON.stringify(scope)).toString("base64url"),
    },
  });
  const accepted = Promise.withResolvers<{ status: number; socket: Socket }>();
  request.on("error", accepted.reject);
  void accepted.promise.catch(() => {});
  request.once("connect", (response, socket) =>
    accepted.resolve({ status: response.statusCode!, socket }),
  );
  request.end();
  cleanups.push(() => {
    request.destroy();
    stream.destroy();
  });
  await entered.promise;
  let closed = false;
  const closing = server.close().then(() => {
    closed = true;
  });
  let late: { status: number; socket: Socket } | undefined;
  try {
    await vi.waitFor(() => expect(openSignal?.aborted).toBe(true));
    expect(closed).toBe(false); // joining the controlled late open
    complete.resolve(stream);
    late = await accepted.promise.catch(() => undefined);
    await closing;
    expect(late?.status).not.toBe(200);
    expect(stream.destroyed).toBe(true);
    expect(closed).toBe(true);
  } finally {
    complete.resolve(stream);
    late?.socket.destroy();
    request.destroy();
    stream.destroy();
    await closing;
  }
});
