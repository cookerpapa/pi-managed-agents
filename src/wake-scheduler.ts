import { startSchedulerServices } from "./scheduler-services.ts";
import { timingSafeEqual } from "node:crypto";
import { createServer } from "node:http";
import { Pool } from "pg";
import { WebSocket, WebSocketServer } from "ws";
import { HISTORY_TTL_MS } from "./entry-history-cache.ts";
import { PlatformTurns } from "./platform-turns.ts";
import { MAX_SESSION_CLAIM_BATCH } from "./session-leases.ts";
import { MAIL_REFRESH_FRAME } from "./session-wake-notifier.ts";
import { LivePublisher } from "./live-transport.ts";

const sessionIdPattern = /^[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}$/i;
const pollPageSize = 128;
const defaultPollMs = 1_000;

type Owner = { sockets: Set<WebSocket>; epoch: string };

export async function startWakeScheduler(options: {
    databaseUrl: string;
    secret: string;
    liveSecret?: string;
    host?: string;
    port?: number;
    pollMs?: number;
    claimTimeoutMs?: number;
    heartbeatMs?: number;
    kafkaTopic?: string;
    onError?: (error: unknown) => void;
}) {
    if (!options.secret) throw new Error("The Worker socket requires a management secret");
    const waiting = new Map<WebSocket, { capacity: number; owned: Set<string> }>();
    const reclaimable = new Map<WebSocket, number>();
    const reclaiming = new Map<WebSocket, number>();
    const claiming = new Map<WebSocket, { capacity: number; timeout: NodeJS.Timeout }>();
    const awaitingPong = new Set<WebSocket>();
    const owners = new Map<string, Owner>();
    const endpoints = new Map<string, { owner: WebSocket; url: string }>();
    const routes = options.liveSecret ? new LivePublisher<string | null>(options.liveSecret, id => endpoints.get(id)?.url) : undefined;
    const warmWorkers = new Map<string, { socket: WebSocket; expires: number }>();
    // Workers can keep claiming a discovered backlog between polls.
    let readySessions = new Set<string>();
    const claimedDuringPoll = new Set<string>();
    const pool = new Pool({ connectionString: options.databaseUrl, connectionTimeoutMillis: 2_000,
        statement_timeout: 10_000, query_timeout: 12_000 });
    const turns = new PlatformTurns(pool);
    let polling: Promise<void> | undefined;
    let scheduled: ReturnType<typeof setImmediate> | undefined;
    let checkRequested = false;
    let retryEmpty = false;
    let retryTimer: NodeJS.Timeout | undefined;
    let moreClaimable = false;
    const abort = new AbortController();
    pool.on("error", (error) => {
        if (!abort.signal.aborted) options.onError?.(error);
    });
    const authorized = Buffer.from("Bearer " + options.secret);
    const sockets = new WebSocketServer({ noServer: true, maxPayload: 8 * 1024 });
    const server = createServer((_request, reply) => {
        reply.statusCode = 404;
        reply.end();
    });
    server.on("upgrade", (request, socket, head) => {
        if (routes && request.url === "/live") return routes.upgrade(request, socket, head);
        const presented = Buffer.from(request.headers.authorization ?? "");
        if (request.url !== "/worker" || presented.length !== authorized.length
            || !timingSafeEqual(presented, authorized)) {
            socket.end("HTTP/1.1 401 Unauthorized\r\nConnection: close\r\n\r\n");
            return;
        }
        sockets.handleUpgrade(request, socket, head, (connection) => sockets.emit("connection", connection, request));
    });

    function clearClaim(socket: WebSocket): boolean {
        clearTimeout(claiming.get(socket)?.timeout);
        return claiming.delete(socket);
    }

    // The Worker excludes its own Sessions until the old Harness closes.
    // A full page may hide more work that its claim can reach.
    function canClaim(owned: Set<string>): boolean {
        if (moreClaimable || owned.size < readySessions.size) return true;
        for (const id of readySessions) if (!owned.has(id)) return true;
        return false;
    }

    function wakeWorkers(): void {
        if (!readySessions.size) {
            if (moreClaimable && (waiting.size || reclaimable.size)) requestCheck();
            return;
        }
        let available = readySessions.size;
        for (const claim of claiming.values()) available -= claim.capacity;
        function wake(socket: WebSocket, sessionId?: string): void {
            const offer = waiting.get(socket);
            if (!offer || (sessionId ? offer.owned.has(sessionId) : !canClaim(offer.owned))) return;
            const { capacity } = offer;
            waiting.delete(socket);
            if (socket.readyState !== WebSocket.OPEN) return;
            const timeout = setTimeout(() => {
                claiming.delete(socket);
                requestCheck();
            }, options.claimTimeoutMs ?? 1_000);
            claiming.set(socket, { capacity, timeout });
            available -= capacity;
            send(socket, sessionId ? "wake:" + sessionId : "wake");
        }
        for (const id of readySessions) {
            if (available <= 0 || waiting.size === 0) break;
            const warm = warmWorkers.get(id);
            if (warm && warm.expires > Date.now()) wake(warm.socket, id);
        }
        if (available > 0 && waiting.size) {
            // Fill occupied Workers first. Keep offer order on ties and wake a burst in parallel.
            const candidates = [...waiting].sort(([, a], [, b]) => b.owned.size - a.owned.size);
            for (const [socket] of candidates) {
                if (available <= 0) break;
                wake(socket);
            }
        }
        for (const count of reclaiming.values()) available -= count;
        for (const [socket, capacity] of reclaimable) {
            if (available <= 0) break;
            if (claiming.has(socket) || reclaiming.has(socket) || socket.readyState !== WebSocket.OPEN) continue;
            const count = Math.min(capacity, available);
            reclaimable.delete(socket);
            reclaiming.set(socket, count);
            available -= count;
            send(socket, "reclaim:" + count);
        }
    }

    function send(socket: WebSocket, frame: string): void {
        socket.send(frame, (error) => { if (error) socket.terminate(); });
    }

    function routeOwnerHint(payload: string): void {
        if (payload.startsWith("stop:") || payload.startsWith("session:") || payload.startsWith("environment:")) {
            const owner = owners.get(payload.split(":")[1]);
            for (const socket of owner?.sockets ?? []) if (socket.readyState === WebSocket.OPEN) send(socket, payload);
            return;
        }
        if (payload === MAIL_REFRESH_FRAME) {
            const sockets = new Set([...owners.values()].flatMap((owner) => [...owner.sockets]));
            for (const socket of sockets) {
                if (socket.readyState === WebSocket.OPEN) send(socket, MAIL_REFRESH_FRAME);
            }
            return;
        }
        if (!payload.startsWith("[")) return;
        let targets: unknown;
        try { targets = JSON.parse(payload); }
        catch { return; }
        if (!Array.isArray(targets)) return;
        for (const target of targets) {
            if (!Array.isArray(target) || target.length !== 2) continue;
            const [id, conversationId] = target;
            if (typeof id !== "string" || (conversationId !== "reply" && (!Number.isSafeInteger(conversationId) || conversationId <= 0))) continue;
            const owner = owners.get(id);
            if (!owner) continue;
            for (const socket of owner.sockets) {
                if (socket.readyState === WebSocket.OPEN) send(socket, conversationId === "reply" ? "reply:" + id + ":" + owner.epoch : "mail:" + id + ":" + owner.epoch + ":" + conversationId);
            }
        }
    }

    function requestCheck(): void {
        if (abort.signal.aborted) return;
        checkRequested = true;
        scheduleCheck();
    }

    function scheduleCheck(): void {
        if (!checkRequested || scheduled || polling || abort.signal.aborted) return;
        scheduled = setImmediate(() => {
            scheduled = undefined;
            checkRequested = false;
            polling = poll().finally(() => {
                polling = undefined;
                scheduleCheck();
            });
        });
    }

    async function poll(): Promise<void> {
        try {
            claimedDuringPoll.clear();
            const due = await turns.pollSessions(pollPageSize, waiting.size > 0 || claiming.size > 0 || reclaimable.size > 0, options.kafkaTopic);
            moreClaimable = due.claimable.length === pollPageSize;
            readySessions = new Set(due.claimable.filter((id) => !claimedDuringPoll.has(id)));
            if (!abort.signal.aborted) wakeWorkers();
        } catch (error) {
            if (!abort.signal.aborted) options.onError?.(error);
        }
    }

    sockets.on("connection", (socket, request) => {
        const owned = new Set<string>();
        const advertised = new Set<string>();
        function dropRoute(id: string) {
            advertised.delete(id);
            if (endpoints.get(id)?.owner !== socket) return;
            endpoints.delete(id);
            routes?.publish(id, null);
        }
        let offered = false;
        function remember(reference: string): string | undefined {
            const [id, epoch, trailing] = reference.split("@");
            if (!sessionIdPattern.test(id) || !epoch || !/^[1-9][0-9]{0,18}$/.test(epoch) || trailing !== undefined) return;
            // Even a superseded Harness excludes this Session locally until it closes.
            owned.add(id);
            const previous = owners.get(id);
            if (previous && BigInt(previous.epoch) > BigInt(epoch)) return;
            // Normal successor Turns reuse the epoch. A reconnect cannot displace the new owner.
            if (previous?.epoch === epoch) previous.sockets.add(socket);
            else owners.set(id, { sockets: new Set([socket]), epoch });
            return id;
        }
        function forget(id: string): void {
            const owner = owners.get(id);
            if (owner?.sockets.delete(socket) && !owner.sockets.size) owners.delete(id);
            if (owned.delete(id) && waiting.has(socket) && readySessions.has(id)) wakeWorkers();
        }
        socket.on("pong", () => awaitingPong.delete(socket));
        socket.on("message", (message) => {
            const frame = message.toString();
            if (routes && frame.startsWith("live:")) {
                const [, lease, rawPort] = frame.split(":");
                const port = Number(rawPort);
                const host = request.socket.remoteAddress;
                if (!host || !sessionIdPattern.test(lease) || !Number.isInteger(port) || port < 0 || port > 65535) return;
                if (!port) return dropRoute(lease);
                const url = `ws://${host.includes(":") ? "[" + host + "]" : host}:${port}/live`;
                advertised.add(lease);
                endpoints.set(lease, { owner: socket, url });
                routes.publish(lease, url);
            } else if (frame.startsWith("ready:")) {
                const capacity = Number(frame.slice("ready:".length));
                if (Number.isInteger(capacity) && capacity > 0 && capacity <= MAX_SESSION_CLAIM_BATCH && !claiming.has(socket)) {
                    reclaimable.delete(socket);
                    waiting.set(socket, { capacity, owned });
                    if (readySessions.size === 0 && !offered) requestCheck();
                    else wakeWorkers();
                    offered = true;
                }
            } else if (frame.startsWith("reclaimable:")) {
                const count = Number(frame.slice("reclaimable:".length));
                if (!Number.isInteger(count) || count < 0 || count > MAX_SESSION_CLAIM_BATCH) return;
                if (count === 0) reclaimable.delete(socket);
                else if (!waiting.has(socket) && !claiming.has(socket)) {
                    reclaimable.set(socket, count);
                    requestCheck();
                }
            } else if (frame === "reclaimed") {
                if (reclaiming.delete(socket)) requestCheck();
            } else if (frame === "draining") {
                offered = false;
                reclaimable.delete(socket);
                const pending = reclaiming.delete(socket);
                waiting.delete(socket);
                if (clearClaim(socket) || pending) requestCheck();
            } else if (frame.startsWith("claimed:") || frame.startsWith("owned:")) {
                const [kind, batch, references, extra] = frame.split(":");
                if (extra !== undefined || !/^[1-9]\d{0,15}$/.test(batch) || references === undefined)
                    return socket.terminate();
                const members = references ? references.split(",") : [];
                if (members.length > MAX_SESSION_CLAIM_BATCH) return socket.terminate();
                const ids = members.map(remember).filter(id => id !== undefined);
                if (members.length) send(socket, "registered:" + batch);
                // Reconnecting a previous owner does not claim its queued successor.
                if (kind === "owned") return;
                if (clearClaim(socket) && ids.length === 0) {
                    // Locally excluded candidates remain available to other Workers.
                    const before = readySessions.size;
                    for (const id of readySessions) if (!owned.has(id)) readySessions.delete(id);
                    // SKIP LOCKED can miss a Turn while a duplicate request holds its Session.
                    if (readySessions.size < before && retryEmpty && !abort.signal.aborted) {
                        retryEmpty = false;
                        retryTimer ??= setTimeout(() => {
                            retryTimer = undefined;
                            requestCheck();
                        }, 25);
                    }
                    moreClaimable = false;
                }
                for (const id of ids) {
                    readySessions.delete(id);
                    claimedDuringPoll.add(id);
                }
                // A newer queue page may have arrived while this capacity was reserved.
                wakeWorkers();
            } else if (frame.startsWith("released:")) {
                forget(frame.slice("released:".length));
                offered = false;
            } else if (frame.startsWith("warm:")) {
                const [id, rawTtl] = frame.slice("warm:".length).split(":");
                const ttl = Number(rawTtl);
                if (sessionIdPattern.test(id) && Number.isSafeInteger(ttl) && ttl > 0 && ttl <= HISTORY_TTL_MS) {
                    warmWorkers.set(id, { socket, expires: Date.now() + ttl });
                }
            } else if (frame.startsWith("cold:")) {
                const id = frame.slice("cold:".length);
                if (warmWorkers.get(id)?.socket === socket) warmWorkers.delete(id);
            }
        });
        socket.on("close", () => {
            waiting.delete(socket);
            reclaimable.delete(socket);
            if (reclaiming.delete(socket)) requestCheck();
            awaitingPong.delete(socket);
            if (clearClaim(socket)) requestCheck();
            for (const id of owned) forget(id);
            for (const id of advertised) dropRoute(id);
            for (const [id, warm] of warmWorkers) if (warm.socket === socket) warmWorkers.delete(id);
        });
        socket.on("error", () => socket.terminate());
    });

    await new Promise<void>((resolve, reject) => {
        server.once("error", reject);
        server.listen(options.port ?? 0, options.host ?? "127.0.0.1", () => {
            server.off("error", reject);
            resolve();
        });
    });
    const port = (server.address() as { port: number }).port;
    const services = startSchedulerServices({
        databaseUrl: options.databaseUrl, pool, signal: abort.signal,
        directTimerMs: options.kafkaTopic ? undefined : defaultPollMs,
        queueReady() {
            retryEmpty = true;
            requestCheck();
        },
        ownerHint: routeOwnerHint, onError: options.onError,
    });
    requestCheck();
    const heartbeat = setInterval(() => {
        for (const socket of sockets.clients) {
            if (socket.readyState !== WebSocket.OPEN) continue;
            if (awaitingPong.has(socket)) socket.terminate();
            else {
                awaitingPong.add(socket);
                socket.ping();
            }
        }
    }, options.heartbeatMs ?? 15_000);
    const timer = setInterval(() => {
        const now = Date.now();
        for (const [id, warm] of warmWorkers) if (warm.expires <= now) warmWorkers.delete(id);
        requestCheck();
    }, options.pollMs ?? defaultPollMs);

    return {
        port,
        get listening() { return services.listening; },
        get waitingWorkers() { return waiting.size; },
        async close(): Promise<void> {
            clearInterval(heartbeat);
            for (const socket of claiming.keys()) clearClaim(socket);
            clearInterval(timer);
            clearTimeout(retryTimer);
            clearImmediate(scheduled);
            abort.abort();
            routes?.close();
            for (const socket of sockets.clients) socket.terminate();
            await Promise.all([services.close(), polling, new Promise<void>((resolve) => server.close(() => resolve()))]);
            await pool.end();
        },
    };
}
