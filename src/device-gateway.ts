import { randomBytes, randomUUID, timingSafeEqual } from "node:crypto";
import { once } from "node:events";
import { setTimeout as delay } from "node:timers/promises";
import { createServer, type IncomingMessage } from "node:http";
import type { Duplex } from "node:stream";
import { Client, type Pool } from "pg";
import { WebSocket, WebSocketServer } from "ws";
import { commandHash, type Admission } from "./tool-executor.ts";
import { fileClient, type FileService } from "./file-transfer.ts";
import { deviceRelay, type FileHandler } from "./device-relay.ts";
import { ToolReplies, type Delivery } from "./tool-replies.ts";
import { admitDevice, collectDeviceReply, deviceSubmissions, type DeviceReceipt } from "./device-admission.ts";
import { acceptsAction, catalogBytes, decodeActions, validActions, type DeviceAction } from "./device-actions.ts";
import { deviceCommand, keyHash, validKey, validRequest, type DeviceRequest } from "./device-protocol.ts";

type Reply = { text: string; isError: boolean };
const lost = { text: "Device result unknown. Inspect before repeating the operation.", isError: true };
const offline = { text: "Device unavailable. No request sent.", isError: true };

type Pending = DeviceReceipt & {
    finish: (value: Reply) => void;
};
function deviceReplies(pool: Pool) {
    const groups = new Map<string, { connectionId: string; pending: Map<string, Pending> }>();
    return (
        socket: WebSocket,
        connectionId: string,
        deviceId: string,
        boot: string | undefined,
        development: boolean,
        actions: DeviceAction[],
        hostMcp: boolean,
    ) => {
        const key = deviceId + "/" + (boot ?? connectionId);
        const pending = groups.get(key)?.pending ?? new Map<string, Pending>();
        groups.set(key, { connectionId, pending });
        const current = () => groups.get(key)?.connectionId === connectionId;
        const resumed = new Set(pending.keys());
        const checking = new Set<string>();
        let ready = !development;
        let skills: unknown[] = [];
        let tools: string[] = [];
        let closed = false;
        let grace: NodeJS.Timeout | undefined;
        function retire() {
            if (!current()) return;
            groups.delete(key);
            for (const call of pending.values()) call.finish(lost);
        }
        // A reconnect can collect a reply. A run frame always targets its original connection.
        socket.on("error", () => socket.terminate());
        socket.on("close", () => {
            closed = true;
            if (boot && current() && pending.size) grace = setTimeout(retire, 5000);
            else retire();
        });
        socket.on("message", async (frame, binary) => {
            if (closed || !current()) return;
            try {
                const data = JSON.parse(frame.toString());
                if (
                    !binary &&
                    !ready &&
                    data.type === "skills" &&
                    Array.isArray(data.skills) &&
                    Array.isArray(data.tools) &&
                    data.tools.length <= 3 &&
                    data.tools.every((tool: string) => ["python3", "node", "git"].includes(tool)) &&
                    data.skills.length <= 12 &&
                    Buffer.byteLength(JSON.stringify(data.skills)) <= 16000 &&
                    data.skills.every(
                        (s: Record<string, unknown>) =>
                            s &&
                            Object.keys(s).length === 3 &&
                            typeof s.name === "string" &&
                            /^[a-z0-9-]{1,63}$/.test(s.name) &&
                            s.path === "skills/" + s.name + "/SKILL.md" &&
                            typeof s.description === "string" &&
                            s.description.length <= 320,
                    )
                ) {
                    ready = true;
                    skills = data.skills;
                    tools = data.tools;
                    return;
                }
                if (!ready) return socket.terminate();
                const { id, text, isError } = data;
                if (
                    binary ||
                    typeof id !== "string" ||
                    typeof text !== "string" ||
                    text.includes("\0") ||
                    Buffer.byteLength(text) > 32768 ||
                    typeof isError !== "boolean"
                )
                    return socket.terminate();
                const call = pending.get(id);
                if (!call) return;
                if (resumed.has(id)) {
                    if (checking.has(id)) return;
                    checking.add(id);
                    const live = await collectDeviceReply(pool, call, deviceId, connectionId, id);
                    if (!current()) return;
                    if (!live) return call.finish(lost);
                }
                call.finish({ text, isError });
                if (boot && socket.readyState === WebSocket.OPEN)
                    socket.send(JSON.stringify({ type: "received", id, connectionId }));
            } catch {
                socket.terminate();
            }
        });
        return {
            socket,
            collect: [...resumed],
            online: () => ready && current() && socket.readyState === WebSocket.OPEN,
            actions,
            catalog: (files: boolean) =>
                actions.length
                    ? { actions, ...(hostMcp ? { hostMcp } : {}) }
                    : {
                          os: "linux",
                          cwd: "/device",
                          shell: "bash",
                          development,
                          ...(development
                              ? { tools, workspaceTransfers: files, deviceTransfers: true, skills }
                              : { commands: ["pwd", "ls -la"] }),
                      },
            close() {
                if (grace) clearTimeout(grace);
                retire();
            },
            send(
                id: string,
                action: string,
                args: Record<string, unknown>,
                deadline: number,
                sessionId: string,
                revision: string,
                { ticket, signal, direct }: { ticket?: string; signal?: AbortSignal; direct?: DeviceReceipt["direct"] },
            ): Promise<Reply> {
                if (
                    !ready ||
                    socket.readyState !== WebSocket.OPEN ||
                    deadline <= Date.now() ||
                    pending.size >= 8 ||
                    pending.has(id) ||
                    signal?.aborted ||
                    !current()
                )
                    return Promise.resolve(offline);
                return new Promise((resolve) => {
                    const abort = () => finish(lost);
                    const timer = setTimeout(abort, deadline - Date.now());
                    signal?.addEventListener("abort", abort, { once: true });
                    function finish(reply: Reply) {
                        clearTimeout(timer);
                        signal?.removeEventListener("abort", abort);
                        pending.delete(id);
                        resolve(reply);
                    }
                    pending.set(id, { sessionId, revision, direct, finish });
                    socket.send(
                        JSON.stringify({ type: "run", id, action, args, deadline, connectionId, ticket }),
                        (err) => {
                            if (err) socket.terminate();
                        },
                    );
                });
            },
        };
    };
}
type Options = {
    pool: Pool;
    admissionPool?: Pool;
    files?: FileService;
    routes?: Record<string, string>;
    gateway: string;
    secret: string;
    host?: string;
    port?: number;
    onError?: (error: unknown) => void;
};
export async function startDeviceGateway({
    pool,
    admissionPool = pool,
    files,
    routes = {},
    gateway,
    secret,
    host = "127.0.0.1",
    port = 0,
    onError,
}: Options) {
    if (secret.length < 32 || !/^[a-z0-9_-]{1,64}$/.test(gateway)) throw Error("Invalid gateway settings");
    const auth = Buffer.from("Bearer " + secret);
    const filesProxy = files && fileClient(files);
    const tickets = new Map<
        string,
        {
            deviceId: string;
            connectionId: string;
            download: boolean;
            deadline: number;
            stream: FileHandler;
        }
    >();
    const peer = deviceReplies(pool);
    const peers = new Map<string, ReturnType<typeof peer>>();
    const relay = deviceRelay(
        pool,
        gateway,
        secret,
        (sessionId, id) =>
            async ({ path, target, deadline }, stream, signal) => {
                const ticket = randomBytes(32).toString("base64url");
                tickets.set(ticket, {
                    deviceId: target.deviceId,
                    connectionId: target.connectionId,
                    download: true,
                    deadline,
                    stream,
                });
                try {
                    return (
                        (await peers
                            .get(target.connectionId)
                            ?.send(
                                id,
                                "download",
                                { path, workspacePath: "" },
                                deadline,
                                sessionId,
                                target.revision,
                                { ticket, signal },
                            )) ?? offline
                    );
                } finally {
                    tickets.delete(ticket);
                }
            },
    );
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

    const consume = deviceSubmissions();
    async function submit(request: DeviceRequest): Promise<Admission | Delivery> {
        const { command, epoch, leaseId, address } = request;
        const { name, input, guard } = command.arguments;
        const { sessionId, taskId, id, deadline } = address;
        const tool = deviceCommand(name, input);
        const original = peers.get(guard.connectionId);
        const file = tool?.action === "upload" || tool?.action === "download";
        const copy = tool?.action === "copy";
        const direct = !file && !copy && !guard.review;
        if (direct && !original?.online()) return { decision: "unavailable" };
        const remote = guard.peer && guard.peer.gateway !== gateway ? guard.peer.gateway : undefined;
        if (
            !tool ||
            (tool.action === "invoke" &&
                !acceptsAction(original?.actions ?? [], String(input.tool), input.arguments)) ||
            (file && !filesProxy) ||
            copy !== !!guard.peer ||
            (copy && guard.peer?.deviceId !== input.destinationId) ||
            (remote !== undefined && (!Object.hasOwn(routes, remote) || !routes[remote])) ||
            tool.deviceId !== guard.deviceId ||
            tool.hash !== guard.hash ||
            gateway !== guard.gateway ||
            !deadline ||
            deadline > Date.now() + (file || copy ? 310000 : 60000) ||
            commandHash(command) !== address.commandHash
        )
            return "conflict";
        if (direct) {
            const decision = await admitDevice(admissionPool, request, tool.action);
            if (decision !== "allowed") return { decision };
            if (!original?.online() || peers.get(guard.connectionId) !== original) return { decision: "unavailable" };
            if (guard.deadline <= Date.now()) return { decision: "expired" };
            // Only an authorized request can spend a Task. Never await between consumption and send.
            const refused = consume(address);
            if (refused) return { decision: refused };
            const result = original.send(id, tool.action, tool.args, deadline, sessionId, guard.revision, {
                direct: { address, leaseId },
            });
            return replies.deliver(address, leaseId, result, track);
        }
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
                file
                    ? { ...guard, workspacePath: input.workspacePath }
                    : copy
                      ? { ...guard, destinationPath: input.destinationPath }
                      : guard,
                tool.action,
            ],
        );
        if (decision === "accepted") {
            const ticket = file || copy ? randomBytes(32).toString("base64url") : undefined;
            if (ticket) {
                const download = tool.action === "download";
                const stream: FileHandler = copy
                    ? relay.transfer(sessionId, id, deadline, remote ? routes[remote] : undefined)
                    : (req, res) =>
                          filesProxy!(
                              req,
                              res,
                              { sessionId, operationId: id },
                              download,
                              input.workspacePath as string,
                          );
                tickets.set(ticket, {
                    deviceId: guard.deviceId,
                    connectionId: guard.connectionId,
                    download,
                    deadline,
                    stream,
                });
            }
            const result =
                peers
                    .get(guard.connectionId)
                    ?.send(
                        id,
                        copy ? "upload" : tool.action,
                        copy ? { path: input.path, workspacePath: "" } : tool.args,
                        deadline,
                        sessionId,
                        guard.revision,
                        { ticket },
                    ) ?? Promise.resolve(offline);
            track(
                result.then((reply) => {
                    if (ticket) tickets.delete(ticket);
                    return replies.accept(address, reply);
                }),
            );
        }
        return decision;
    }

    // Only the device link and its one-use file endpoint may be proxied externally.
    const server = createServer(async (req, res) => {
        if (req.url?.startsWith("/v1/device-link/")) {
            const key = req.headers.authorization?.match(/^Bearer ([a-zA-Z0-9_-]{43})$/)?.[1];
            const copy = key && tickets.get(key);
            if (
                !copy ||
                req.url !== "/v1/device-link/" + copy.deviceId + "/file" ||
                req.headers.origin ||
                req.method !== (copy.download ? "GET" : "POST") ||
                copy.deadline <= Date.now() ||
                peers.get(copy.connectionId)?.socket.readyState !== WebSocket.OPEN
            ) {
                res.writeHead(403).end();
                return;
            }
            tickets.delete(key!);
            const timer = setTimeout(() => res.destroy(), copy.deadline - Date.now());
            try {
                await copy.stream(req, res);
            } catch {
                if (res.headersSent) res.destroy();
                else res.writeHead(409).end();
            } finally {
                clearTimeout(timer);
            }
            return;
        }
        const token = Buffer.from(req.headers.authorization ?? "");
        if (req.method !== "POST" || token.length !== auth.length || !timingSafeEqual(token, auth)) {
            res.writeHead(403).end();
            return;
        }
        if (req.url === "/private/relay") {
            try {
                await relay.receive(
                    req,
                    res,
                    String(req.headers["x-pma-session"]),
                    String(req.headers["x-pma-operation"]),
                );
            } catch {
                if (res.headersSent) res.destroy();
                else res.writeHead(409).end();
            }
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
                value = body.filter((id) => peers.get(id)?.online());
            } else if (req.url === "/private/catalog" && Array.isArray(body)) {
                value = Object.fromEntries(
                    body.flatMap((id) => {
                        const client = peers.get(id);
                        return client?.online() ? [[id, client.catalog(!!filesProxy)]] : [];
                    }),
                );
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
    const sockets = new WebSocketServer({ noServer: true, perMessageDeflate: false, maxPayload: catalogBytes });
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
                    let backoff = 100;
                    while (drops.size) {
                        const batch: string[] = [];
                        for (const key of drops) {
                            batch.push(key);
                            if (batch.length >= 256) break;
                        }
                        try {
                            await pool.query(
                                `UPDATE pma_platform.devices SET connection_id=NULL,gateway_id=NULL
                                 WHERE connection_id=ANY($1::uuid[]) AND gateway_id=$2`,
                                [batch, gateway],
                            );
                            for (const key of batch) drops.delete(key);
                            backoff = 100;
                        } catch (error) {
                            if (closing) throw error;
                            onError?.(error);
                            await delay(backoff);
                            backoff = Math.min(2000, backoff * 2);
                        }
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
        const development = req.headers["x-pma-development"] === "true";
        const offer = req.headers["x-pma-actions"];
        const hostMcp = offer === "host-mcp";
        const framed = hostMcp || offer === "stdio";
        let actions = framed ? [] : decodeActions(offer);
        const boot = req.headers["x-pma-boot"];
        if (boot !== undefined && (typeof boot !== "string" || !validKey.test(boot))) return reject();
        const ticket = req.headers["x-pma-pairing"],
            write = req.headers["x-pma-writable"];
        if (
            req.method !== "GET" ||
            req.headers.upgrade?.toLowerCase() !== "websocket" ||
            req.headers["sec-websocket-version"] !== "13" ||
            !/^[+/0-9A-Za-z]{22}==$/.test(String(req.headers["sec-websocket-key"])) ||
            !match ||
            !key ||
            !actions ||
            ((framed || actions.length) &&
                (write !== "false" || (req.headers["x-pma-development"] ?? "false") !== "false")) ||
            req.headers.origin ||
            !["true", "false"].includes(String(write)) ||
            (ticket !== undefined && (typeof ticket !== "string" || !validKey.test(ticket)))
        ) {
            reject();
            return;
        }
        // Authenticate before accepting a large declaration. Only the final conditional update consumes the ticket.
        let upgraded: WebSocket | undefined;
        if (framed) {
            const preflight = await pool.query(
                `SELECT FROM pma_platform.devices WHERE id=$1 AND credential_hash=$2 AND
                    CASE WHEN $3 THEN pair_until>clock_timestamp()
                         ELSE pair_until IS NULL AND host_mcp=$4 AND actions<>'[]'::jsonb END`,
                [match[1], keyHash(ticket ?? key), !!ticket, hostMcp],
            );
            if (!preflight.rowCount || stream.destroyed || closing) return reject();
            const frameOffer = await new Promise<{ socket: WebSocket; actions: DeviceAction[] } | undefined>(
                (resolve) => {
                    stream.once("close", () => resolve(undefined));
                    sockets.handleUpgrade(req, stream, head, (socket) => {
                        socket.on("error", () => socket.terminate());
                        const timer = setTimeout(() => socket.terminate(), 10000);
                        socket.once("close", () => clearTimeout(timer));
                        socket.once("message", (frame, binary) => {
                            clearTimeout(timer);
                            try {
                                const list = !binary && JSON.parse(frame.toString());
                                if (validActions(list)) return resolve({ socket, actions: list });
                            } catch {
                                /* Invalid declarations cannot become file exports. */
                            }
                            socket.close(4003);
                            resolve(undefined);
                        });
                    });
                },
            );
            if (!frameOffer || closing || stream.destroyed) {
                stream.destroy();
                return;
            }
            upgraded = frameOffer.socket;
            actions = frameOffer.actions;
        }
        const connectionId = randomUUID();
        const { rowCount } = await pool.query(
            `
            UPDATE pma_platform.devices d SET credential_hash=$2,pair_until=NULL,connection_id=$3,gateway_id=$4,writable=$5,development=$7,actions=$8::jsonb,host_mcp=$9
            WHERE d.id=$1 AND EXISTS(SELECT FROM pma_platform.tenant_members m WHERE m.tenant_id=d.tenant_id
                AND m.user_id=d.user_id AND m.disabled_at IS NULL)
            AND CASE WHEN $6::bytea IS NOT NULL THEN d.pair_until>clock_timestamp() AND d.credential_hash=$6
                ELSE d.pair_until IS NULL AND d.credential_hash=$2 AND d.writable=$5 AND d.development=$7 AND d.actions=$8::jsonb AND d.host_mcp=$9 END`,
            [
                match[1],
                keyHash(key),
                connectionId,
                gateway,
                write === "true",
                ticket ? keyHash(ticket) : null,
                development,
                JSON.stringify(actions),
                hostMcp,
            ],
        );
        if (!rowCount) {
            if (upgraded) upgraded.close(4003);
            else reject();
            return;
        }
        stream.once("close", () => clear(connectionId));
        if (stream.destroyed || closing || (upgraded && upgraded.readyState !== WebSocket.OPEN)) {
            stream.destroy();
            clear(connectionId);
            return;
        }
        const attach = (socket: WebSocket) => {
            const client = peer(socket, connectionId, match[1], boot, development, actions, hostMcp);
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
            socket.send(
                JSON.stringify({
                    type: "ready",
                    connectionId,
                    collect: client.collect,
                    ...(framed ? { hostMcp } : {}),
                }),
            );
        };
        if (upgraded) attach(upgraded);
        else sockets.handleUpgrade(req, stream, head, attach);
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
        for (const socket of sockets.clients) socket.terminate();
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
            const closed = Array.from(peers.values(), (client) => {
                const { socket } = client;
                client.close();
                const finished = once(socket, "close").catch(() => {});
                socket.terminate();
                return finished;
            });
            for (const socket of sockets.clients) socket.terminate();
            await Promise.all([...closed, done]);
            while (jobs.size) await Promise.all(jobs);
            await replies.close();
            await listen.end();
            sockets.close();
        },
    };
}
