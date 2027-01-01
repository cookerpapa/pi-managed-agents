import { randomUUID, timingSafeEqual } from "node:crypto";
import { once } from "node:events";
import { createServer, type IncomingMessage } from "node:http";
import type { Duplex } from "node:stream";
import { Client, type Pool } from "pg";
import { WebSocket, WebSocketServer } from "ws";
import { commandHash, type Admission } from "./tool-executor.ts";
import { ToolReplies } from "./tool-replies.ts";
import { deviceCommand, keyHash, validKey, validRequest, type DeviceRequest } from "./device-protocol.ts";

type Reply = { text: string; isError: boolean };
const lost = { text: "Device result unknown. Inspect before repeating the operation.", isError: true };
const offline = { text: "Device unavailable. No request sent.", isError: true };

function peer(socket: WebSocket, connectionId: string) {
    const pending = new Map<string, (value: Reply) => void>();
    socket.on("error", () => socket.terminate());
    socket.on("close", () => {
        for (const finish of pending.values()) finish(lost);
    });
    socket.on("message", (frame, binary) => {
        try {
            const { id, text, isError } = JSON.parse(frame.toString());
            if (
                !binary &&
                typeof text === "string" &&
                !text.includes("\0") &&
                Buffer.byteLength(text) <= 32768 &&
                typeof isError === "boolean" &&
                typeof id === "string"
            ) {
                pending.get(id)?.({ text, isError });
                return;
            }
        } catch {
            /* never interpret protocol errors as a completed command */
        }
        socket.terminate();
    });
    return {
        socket,
        send(id: string, action: string, args: Record<string, unknown>, deadline: number): Promise<Reply> {
            if (socket.readyState !== WebSocket.OPEN || deadline <= Date.now() || pending.size >= 8 || pending.has(id))
                return Promise.resolve(offline);
            return new Promise((resolve) => {
                const timer = setTimeout(() => finish(lost), deadline - Date.now());
                function finish(result: Reply) {
                    clearTimeout(timer);
                    pending.delete(id);
                    resolve(result);
                }
                pending.set(id, finish);
                socket.send(JSON.stringify({ type: "run", id, action, args, deadline, connectionId }), (error) => {
                    if (error) socket.terminate();
                });
            });
        },
    };
}

type Options = {
    pool: Pool;
    gateway: string;
    secret: string;
    host?: string;
    port?: number;
    onError?: (error: unknown) => void;
};
export async function startDeviceGateway({ pool, gateway, secret, host = "127.0.0.1", port = 0, onError }: Options) {
    if (secret.length < 32 || !/^[a-z0-9_-]{1,64}$/.test(gateway)) throw Error("Invalid gateway settings");
    const auth = Buffer.from("Bearer " + secret);
    const peers = new Map<string, ReturnType<typeof peer>>();
    const replies = new ToolReplies(pool);
    const jobs = new Set<Promise<void>>();
    function track(job: Promise<unknown>) {
        const task = job.then(
            () => {},
            (err) => onError?.(err),
        );
        jobs.add(task);
        void task.finally(() => jobs.delete(task));
    }

    async function submit(request: DeviceRequest): Promise<Admission> {
        const { command, epoch, leaseId, address } = request;
        const { name, input, guard } = command.arguments;
        const { sessionId, taskId, id, deadline } = address;
        const tool = deviceCommand(name, input);
        if (
            !tool ||
            tool.deviceId !== guard.deviceId ||
            tool.hash !== guard.hash ||
            gateway !== guard.gateway ||
            !deadline ||
            deadline > Date.now() + 60000 ||
            commandHash(command) !== address.commandHash
        )
            return "conflict";
        const {
            rows: [{ decision }],
        } = await pool.query<{ decision: Admission }>(
            "SELECT pma_platform.admit_device($1,$2,$3,$4,$5,$6,$7,$8,$9,$10) AS decision",
            [
                sessionId,
                taskId,
                id,
                address.epoch,
                new Date(deadline),
                Buffer.from(address.commandHash, "hex"),
                epoch,
                leaseId,
                guard,
                tool.action,
            ],
        );
        if (decision === "accepted") {
            const result =
                peers.get(guard.connectionId)?.send(id, tool.action, tool.args, deadline) ?? Promise.resolve(offline);
            track(result.then((reply) => replies.accept(address, reply)));
        }
        return decision;
    }

    // Only /v1/device-link/{uuid} may be proxied externally. Worker and account RPCs stay private.
    const server = createServer(async (req, res) => {
        const token = Buffer.from(req.headers.authorization ?? "");
        if (req.method !== "POST" || token.length !== auth.length || !timingSafeEqual(token, auth)) {
            res.writeHead(403).end();
            return;
        }
        try {
            const chunks: Buffer[] = [];
            let size = 0;
            for await (const chunk of req) {
                size += chunk.length;
                if (size > 48000) {
                    res.writeHead(413).end();
                    return;
                }
                chunks.push(chunk);
            }
            const body = JSON.parse(Buffer.concat(chunks).toString());
            let value: unknown;
            if (req.url === "/private/online" && Array.isArray(body)) {
                value = body.filter((id) => peers.get(id)?.socket.readyState === WebSocket.OPEN);
            } else if (req.url === "/private/submit" && validRequest(body)) {
                value = await submit(body);
            } else {
                res.writeHead(400).end();
                return;
            }
            res.writeHead(200, { "content-type": "application/json" }).end(JSON.stringify(value));
        } catch {
            res.writeHead(503).end();
        }
    });
    const sockets = new WebSocketServer({ noServer: true, perMessageDeflate: false, maxPayload: 256 * 1024 });
    let closing = false;
    // Mass disconnects must not enqueue one PG checkout per socket. Conditional
    // updates leave a newer connection alone, even if it is on this same node.
    const drops = new Set<string>();
    let draining = false;
    function clear(connection: string) {
        drops.add(connection);
        if (draining) return;
        draining = true;
        track(
            (async () => {
                await new Promise((resolve) => setImmediate(resolve));
                try {
                    while (drops.size) {
                        const batch: string[] = [];
                        for (const key of drops) {
                            drops.delete(key);
                            batch.push(key);
                            if (batch.length >= 256) break;
                        }
                        await pool.query(
                            `UPDATE pma_platform.devices SET connection_id=NULL,gateway_id=NULL
                        WHERE connection_id=ANY($1::uuid[]) AND gateway_id=$2`,
                            [batch, gateway],
                        );
                    }
                } finally {
                    draining = false;
                }
            })(),
        );
    }
    async function upgrade(req: IncomingMessage, stream: Duplex, head: Buffer) {
        const reject = () => stream.end("HTTP/1.1 401 Unauthorized\r\nConnection: close\r\n\r\n");
        const match = /^\/v1\/device-link\/([a-f0-9]{8}(?:-[a-f0-9]{4}){3}-[a-f0-9]{12})$/.exec(req.url ?? "");
        const key = req.headers.authorization?.match(/^Bearer ([a-zA-Z0-9_-]{43})$/)?.[1];
        const ticket = req.headers["x-pma-pairing"],
            write = req.headers["x-pma-writable"];
        if (
            req.method !== "GET" ||
            req.headers.upgrade?.toLowerCase() !== "websocket" ||
            req.headers["sec-websocket-version"] !== "13" ||
            !/^[+/0-9A-Za-z]{22}==$/.test(String(req.headers["sec-websocket-key"])) ||
            !match ||
            !key ||
            req.headers.origin ||
            !["true", "false"].includes(String(write)) ||
            (ticket !== undefined && (typeof ticket !== "string" || !validKey.test(ticket)))
        ) {
            reject();
            return;
        }
        const connectionId = randomUUID();
        const { rowCount } = await pool.query(
            `
            UPDATE pma_platform.devices d SET credential_hash=$2,pair_until=NULL,connection_id=$3,gateway_id=$4,writable=$5
            WHERE d.id=$1 AND EXISTS(SELECT FROM pma_platform.tenant_members m WHERE m.tenant_id=d.tenant_id
                AND m.user_id=d.user_id AND m.disabled_at IS NULL)
            AND CASE WHEN $6::bytea IS NOT NULL THEN d.pair_until>clock_timestamp() AND d.credential_hash=$6
                ELSE d.pair_until IS NULL AND d.credential_hash=$2 AND d.writable=$5 END`,
            [match[1], keyHash(key), connectionId, gateway, write === "true", ticket ? keyHash(ticket) : null],
        );
        if (!rowCount) {
            reject();
            return;
        }
        stream.once("close", () => clear(connectionId));
        if (stream.destroyed || closing) {
            stream.destroy();
            clear(connectionId);
            return;
        }
        sockets.handleUpgrade(req, stream, head, (socket) => {
            const client = peer(socket, connectionId);
            peers.set(connectionId, client);
            let alive = true;
            const interval = setInterval(() => {
                if (!alive) return socket.terminate();
                alive = false;
                socket.ping();
            }, 30000);
            socket.on("pong", () => {
                alive = true;
            });
            socket.once("close", () => {
                clearInterval(interval);
                peers.delete(connectionId);
            });
            socket.send(JSON.stringify({ type: "ready", connectionId }));
        });
    }
    server.on("upgrade", (request, socket, head) => {
        socket.on("error", () => socket.destroy());
        track(
            upgrade(request, socket, head).catch(() => {
                socket.destroy();
            }),
        );
    });

    const listen = new Client(pool.options);
    listen.on("notification", ({ payload }) => {
        if (payload) peers.get(payload)?.socket.close(4001, "Connection replaced or revoked");
    });
    const disconnected = () => {
        if (closing) return;
        // Lost listener: stop accepting new devices until the supervisor restarts this process.
        for (const { socket } of peers.values()) socket.terminate();
        server.close();
        onError?.(Error("Gateway listener disconnected"));
    };
    listen.on("error", disconnected);
    listen.once("end", disconnected);
    try {
        await listen.connect();
        await listen.query("LISTEN pma_device_drop");
        server.listen(port, host);
        await once(server, "listening");
    } catch (error) {
        closing = true;
        await listen.end();
        await replies.close();
        throw error;
    }
    return {
        server,
        port: (server.address() as { port: number }).port,
        async close() {
            closing = true;
            const done = new Promise<void>((resolve) => server.close(() => resolve()));
            const closed = Array.from(peers.values(), ({ socket }) => {
                const finished = once(socket, "close").catch(() => {});
                socket.terminate();
                return finished;
            });
            await Promise.all([...closed, done]);
            while (jobs.size) await Promise.all(jobs);
            await replies.close();
            await listen.end();
            sockets.close();
        },
    };
}
