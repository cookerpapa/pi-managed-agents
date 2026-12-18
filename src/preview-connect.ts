import { request as http, type Server } from "node:http";
import { request as https } from "node:https";
import { timingSafeEqual } from "node:crypto";
import type { Duplex } from "node:stream";
import type { Socket } from "node:net";
import type { FileService } from "./file-transfer.ts";
import type { ManagerOptions } from "./resource-manager.ts";
import { applicationPort } from "./app-preview.ts";
import { ControlError, uuid } from "./tenant-control.ts";
import { sandboxClient } from "./sandbox-protocol.ts";
import type { SessionLease } from "./session-leases.ts";
import { workspaceAccess } from "./workspace-access.ts";

export type PreviewAccess = {
    tenantId: string; userId: string; loginId: string; sessionId: string;
    allocation: string; port: number; position: number;
};
type Options = ManagerOptions & { secret: string; fileSecret?: string; peers?: Record<string, string> };
type Route = { backend: string; instance: string; allocation: string };

const ready = "a.phase='ready' AND a.recheck_id IS NULL AND a.instance_id IS NOT NULL AND EXISTS (" +
    "SELECT FROM pma_platform.sandbox_turn_uses u WHERE u.allocation_id=a.allocation_id " +
    "AND (u.release_at IS NULL OR u.release_at>clock_timestamp()))";

async function viewerRoute(options: Options, access: PreviewAccess) {
    const view = await options.pool.query<Route>(
        `SELECT a.backend_id AS backend,a.instance_id AS instance,a.allocation_id AS allocation
        FROM pma_platform.sessions s
        JOIN pma_platform.tenant_members m ON (m.tenant_id,m.user_id)=(s.tenant_id,s.assigned_user_id)
        JOIN pma_auth.session l ON l."userId"=m.user_id AND l.id=$3 AND l."expiresAt">clock_timestamp()
        JOIN pma_platform.session_fencing f USING(session_id)
        JOIN pma_platform.history_links h ON h.session_id=s.session_id AND $6::bigint <@ h.spans
        JOIN pma_platform.workspaces w ON (w.workspace_id,w.tenant_id,w.assigned_user_id)=
            (s.workspace_id,s.tenant_id,s.assigned_user_id)
        JOIN pma_platform.workspace_allocations a ON a.workspace_id=w.workspace_id
        WHERE m.tenant_id=$1 AND m.user_id=$2 AND m.disabled_at IS NULL AND s.session_id=$4
          AND w.deleted_at IS NULL AND f.retired_at IS NULL AND a.allocation_id=$5 AND ${ready}`,
        [access.tenantId, access.userId, access.loginId, access.sessionId, access.allocation, access.position],
    );
    return view.rows[0];
}

function peer(options: Options, backend: string, forwarded: boolean) {
    if (!forwarded && options.peers && Object.hasOwn(options.peers, backend)) return options.peers[backend];
    throw new ControlError(503);
}

export async function probeApplication(options: Options, lease: SessionLease, port: number, forwarded: boolean) {
    if (!applicationPort(port) || !options.fileSecret) throw new ControlError(400);
    const owner = await workspaceAccess(options.pool, { lease });
    const { rows: [route] } = await options.pool.query<Route>(
        "SELECT a.backend_id AS backend,a.instance_id AS instance,a.allocation_id AS allocation " +
        "FROM pma_platform.workspace_allocations a WHERE a.workspace_id=$1 AND " + ready, [owner.workspaceId],
    );
    if (!route) throw new ControlError(410);
    if (route.backend !== options.backend)
        return sandboxClient(peer(options, route.backend, forwarded), options.secret, true).probe(lease, port);
    if (!options.provider.application || owner.pool !== options.storage.poolId) throw new ControlError(503);
    const stream = await options.provider.application(route, port, AbortSignal.timeout(6500));
    // A successful probe immediately aborts the duplex without writing an HTTP request.
    stream.on("error", () => {});
    stream.destroy();
    return route.allocation;
}

// The destination is selected by the service. Never interpret the CONNECT authority as a network address.
export function previewConnection(
    endpoint: FileService, access: PreviewAccess, signal: AbortSignal, forwarded = false,
): Promise<Socket> {
    const url = new URL(endpoint.url);
    if (url.origin !== endpoint.url || (url.protocol !== "https:" &&
        !(url.protocol === "http:" && ["127.0.0.1", "localhost", "[::1]"].includes(url.hostname))))
        throw Error("Invalid execution endpoint");
    return new Promise((resolve, reject) => {
        const req = (url.protocol === "https:" ? https : http)(url, {
            method: "CONNECT", path: "pma-preview:1", agent: false, signal,
            headers: {
                authorization: "Bearer " + endpoint.secret,
                "pma-viewer": Buffer.from(JSON.stringify(access)).toString("base64url"),
                ...(forwarded && { "pma-forwarded": "1" }),
            },
        });
        const timer = setTimeout(() => req.destroy(Error("Preview timeout")), 10000).unref();
        req.once("error", error => { clearTimeout(timer); reject(error); });
        req.once("connect", (res, socket, head) => {
            clearTimeout(timer);
            if (res.statusCode !== 200 || signal.aborted) {
                socket.destroy();
                reject(new ControlError(res.statusCode === 410 ? 410 : 502));
            } else {
                if (head.length) socket.unshift(head);
                resolve(socket);
            }
        });
        req.end();
    });
}

export function installPreviewConnections(server: Server, options: Options, key: Buffer) {
    const sockets = new Set<Duplex>();
    server.on("connect", async (req, socket, head) => {
        const auth = Buffer.from(req.headers.authorization ?? "");
        if (req.url !== "pma-preview:1" || auth.length !== key.length || !timingSafeEqual(auth, key) || head.length) {
            socket.destroy();
            return;
        }
        const controller = new AbortController();
        sockets.add(socket);
        let stream: Duplex | undefined;
        let checking: NodeJS.Timeout | undefined;
        socket.on("error", () => socket.destroy());
        socket.once("close", () => {
            sockets.delete(socket);
            clearTimeout(checking);
            controller.abort();
            stream?.destroy();
        });
        try {
            const data = JSON.parse(Buffer.from(String(req.headers["pma-viewer"]), "base64url").toString());
            const { position, port } = data;
            if (!applicationPort(port) || !Number.isSafeInteger(position) || position < 1) throw new ControlError(400);
            const access = {
                tenantId: uuid(data.tenantId), userId: uuid(data.userId), loginId: uuid(data.loginId),
                sessionId: uuid(data.sessionId), allocation: uuid(data.allocation), port, position,
            };
            const route = await viewerRoute(options, access);
            if (!route) throw new ControlError(410);
            const { signal } = controller;
            if (route.backend === options.backend) {
                if (!options.provider.application) throw new ControlError(503);
                const timeout = setTimeout(() => controller.abort(), 8000);
                try {
                    stream = await options.provider.application(route, port, signal);
                } finally {
                    clearTimeout(timeout);
                }
                const check = async () => {
                    const current = await viewerRoute(options, access).catch(() => undefined);
                    if (signal.aborted) return;
                    if (current?.instance !== route.instance || current.backend !== route.backend) socket.destroy();
                    else checking = setTimeout(check, 15000).unref();
                };
                if (!signal.aborted) checking = setTimeout(check, 15000).unref();
            } else {
                const url = peer(options, route.backend, req.headers["pma-forwarded"] !== undefined);
                stream = await previewConnection({ url, secret: options.fileSecret! }, access, signal, true);
            }
            stream.on("error", () => socket.destroy());
            if (signal.aborted || socket.destroyed) return void stream.destroy();
            stream.once("close", () => socket.end());
            socket.write("HTTP/1.1 200 Connection Established\r\n\r\n");
            socket.pipe(stream).pipe(socket);
        } catch (e) {
            const code = e instanceof ControlError ? e.status : 502;
            socket.end("HTTP/1.1 " + code + " Failed\r\nConnection: close\r\n\r\n");
        }
    });
    return () => { for (const socket of sockets) socket.destroy(); };
}
