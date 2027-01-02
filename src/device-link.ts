import { randomBytes } from "node:crypto";
import { setTimeout as delay } from "node:timers/promises";
import { WebSocket } from "ws";
import { replayWindow } from "./device-replay.ts";

const uuid = /^[a-f0-9]{8}(?:-[a-f0-9]{4}){3}-[a-f0-9]{12}$/;
export const key = /^[A-Za-z0-9_-]{43}$/;

export type DeviceOptions = {
    url: string;
    id: string;
    /** Private, random 32-byte credential encoded as unpadded base64url. */
    credential: string;
    /** Supply only on first enrollment. Never used on a reconnect. */
    pairingToken?: string;
    signal?: AbortSignal;
    onReady?(connectionId: string): void;
    onReconnect?(): void;
};
/** The original operation identity and absolute deadline in milliseconds. Abort is cooperative. */
export type DeviceCall = { operationId: string; deadline: number; signal: AbortSignal };
export type DeviceResult = { text: string; isError: boolean };

export type DeviceAdapter = {
    writable: boolean;
    development?: boolean;
    mode?: "stdio" | "host-mcp";
    catalog(): Promise<object>;
    run(
        action: string,
        args: Record<string, unknown>,
        call: DeviceCall,
        transfer?: { token: string; url: string; signal: AbortSignal },
    ): Promise<DeviceResult>;
};

export function endpoint(url: string, id: string) {
    const base = new URL(url);
    const local = base.protocol === "ws:" && ["127.0.0.1", "[::1]"].includes(base.hostname);
    if (
        typeof id !== "string" ||
        !uuid.test(id) ||
        (!local && base.protocol !== "wss:") ||
        base.username ||
        base.password ||
        base.pathname !== "/v1/device-link" ||
        base.search ||
        base.hash
    )
        throw Error("Invalid device endpoint");
    return base.origin + "/v1/device-link/" + id;
}

const unknown = { text: "Device result unknown. Inspect before repeating the operation.", isError: true };

async function session(
    options: DeviceOptions,
    local: DeviceAdapter,
    token: string | undefined,
    signal: AbortSignal,
    boot: string,
    jobs: Map<string, Promise<DeviceResult>>,
    consume: ReturnType<typeof replayWindow>,
) {
    const url = endpoint(options.url, options.id);
    if (signal.aborted) return false;
    const catalog = await local.catalog();
    if (signal.aborted) return false;
    const socket = new WebSocket(url, {
        headers: {
            authorization: "Bearer " + options.credential,
            "X-PMA-Writable": String(local.writable),
            "X-PMA-Boot": boot,
            "X-PMA-Development": String(!!local.development),
            ...(local.mode ? { "X-PMA-Actions": local.mode } : {}),
            ...(token ? { "X-PMA-Pairing": token } : {}),
        },
        handshakeTimeout: 10000,
        maxPayload: 36 * 1024,
        perMessageDeflate: false,
        followRedirects: false,
        rejectUnauthorized: true,
    });
    let current = "",
        forbidden = false,
        broken = false;
    const stop = () => socket.terminate();
    const fail = () => {
        broken = true;
        stop();
    };
    signal.addEventListener("abort", stop, { once: true });
    const ready = setTimeout(stop, 12000);
    const idle = setTimeout(stop, 120000);
    socket.on("ping", () => idle.refresh());
    socket.on("unexpected-response", (_req, response) => {
        forbidden = [401, 403, 404].includes(response.statusCode ?? 0);
        response.destroy();
        stop();
    });
    socket.on("error", () => {});
    if (local.mode) socket.once("open", () => socket.send(JSON.stringify(catalog)));
    function report(id: string) {
        const job = jobs.get(id);
        void Promise.resolve(job ?? unknown)
            .then((result) => {
                if (socket.readyState === WebSocket.OPEN)
                    socket.send(JSON.stringify({ id, text: result.text, isError: result.isError }));
            })
            .catch(fail);
    }
    socket.on("message", (frame, binary) => {
        try {
            idle.refresh();
            const request = JSON.parse(frame.toString());
            const { connectionId, id, action, args, deadline, ticket } = request;
            if (signal.aborted || binary || typeof connectionId !== "string" || !uuid.test(connectionId)) return fail();
            if (!current) {
                if (request.type !== "ready" || (local.mode && request.hostMcp !== (local.mode === "host-mcp")))
                    return fail();
                const collect = request.collect ?? [];
                if (
                    !Array.isArray(collect) ||
                    collect.length > 8 ||
                    collect.some((id) => typeof id !== "string" || !uuid.test(id))
                )
                    return fail();
                clearTimeout(ready);
                options.onReady?.(connectionId);
                current = connectionId;
                if (local.development) socket.send(JSON.stringify({ type: "skills", ...catalog }));
                for (const id of collect) {
                    consume(id);
                    report(id);
                }
                return;
            }
            if (request.type === "received" && current === connectionId && typeof id === "string" && uuid.test(id)) {
                jobs.delete(id);
                return;
            }
            if (
                request.type !== "run" ||
                current !== connectionId ||
                typeof id !== "string" ||
                !uuid.test(id) ||
                typeof action !== "string" ||
                !args ||
                typeof args !== "object" ||
                Array.isArray(args) ||
                !Number.isSafeInteger(deadline) ||
                jobs.has(id) ||
                jobs.size >= 8
            )
                return fail();
            const copy = action === "upload" || action === "download";
            const refused = consume(id, deadline);
            if (refused === "unconfirmed") return fail();
            if (refused || (!copy && deadline > Date.now() + 60_000)) {
                socket.send(JSON.stringify({ id, text: "Request expired", isError: true }));
                return;
            }
            if (copy && (!local.development || typeof ticket !== "string" || !key.test(ticket))) return fail();
            const until = local.mode
                ? deadline
                : Math.min(deadline, Date.now() + (copy ? 300000 : action.startsWith("exec") ? 22000 : 12000));
            const call = {
                operationId: id,
                deadline: until,
                signal: AbortSignal.any([signal, AbortSignal.timeout(Math.max(0, until - Date.now()))]),
            };
            const transfer = copy
                ? { token: ticket, url: url.replace(/^ws/, "http") + "/file", signal: call.signal }
                : undefined;
            const job = local.run(action, args, call, transfer).catch(() => unknown);
            jobs.set(id, job);
            void job.then(() => setTimeout(() => jobs.delete(id), 6000).unref());
            report(id);
        } catch {
            fail();
        }
    });
    const code = await new Promise<number>((done) => socket.once("close", done));
    signal.removeEventListener("abort", stop);
    clearTimeout(ready);
    clearTimeout(idle);
    if (signal.aborted) return false;
    if (forbidden || broken || (!current && token)) throw Error("Device handshake or operation failed");
    if (code === 4001 || code === 4003) return false;
    return current ? "reconnect" : "retry";
}

// Pending work belongs to this client boot. A new connection can collect replies, never replay calls.
export async function runLink(options: DeviceOptions, local: DeviceAdapter): Promise<void> {
    const boot = randomBytes(32).toString("base64url");
    const jobs = new Map<string, Promise<DeviceResult>>();
    const consume = replayWindow(local.development ? 310_000 : 60_000);
    const lifetime = new AbortController();
    const signal = options.signal ? AbortSignal.any([lifetime.signal, options.signal]) : lifetime.signal;
    const settings = { ...options };
    let token = settings.pairingToken;
    if (
        typeof settings.credential !== "string" ||
        !key.test(settings.credential) ||
        (token !== undefined && (typeof token !== "string" || !key.test(token) || token === settings.credential))
    )
        throw Error("Invalid device credential or pairing ticket");
    try {
        let backoff = 500;
        while (!signal.aborted) {
            const next = await session(settings, local, token, signal, boot, jobs, consume);
            if (!next || signal.aborted) break;
            token = undefined;
            settings.onReconnect?.();
            if (next === "reconnect") backoff = 500;
            await delay(backoff * (0.5 + 0.5 * Math.random()), undefined, { signal }).catch(() => {});
            backoff = Math.min(30000, backoff * 2);
        }
    } finally {
        lifetime.abort();
    }
}
