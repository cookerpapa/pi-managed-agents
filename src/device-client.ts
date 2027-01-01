import { createHmac, randomBytes } from "node:crypto";
import { constants, writeFileSync } from "node:fs";
import { lstat, mkdir, open, realpath } from "node:fs/promises";
import { homedir, userInfo } from "node:os";
import { dirname, join, resolve } from "node:path";
import { createInterface } from "node:readline/promises";
import { setTimeout as delay } from "node:timers/promises";
import { parseArgs } from "node:util";
import { WebSocket } from "ws";
import { openShare } from "./device-local.ts";

const uuid = /^[a-f0-9]{8}(?:-[a-f0-9]{4}){3}-[a-f0-9]{12}$/;
const key = /^[A-Za-z0-9_-]{43}$/;
type Config = { url: string; id: string; directory: string; writable: boolean; identity: string; seed: string };

function endpoint(url: string, id: string) {
    const base = new URL(url);
    const local = base.protocol === "ws:" && ["127.0.0.1", "[::1]"].includes(base.hostname);
    if (typeof id !== "string" || !uuid.test(id) || (!local && base.protocol !== "wss:") || base.username || base.password ||
        base.pathname !== "/v1/device-link" || base.search || base.hash) throw Error("Invalid device endpoint");
    return base.origin + "/v1/device-link/" + id;
}

async function load(path: string): Promise<Config> {
    const file = await open(path, constants.O_RDONLY | constants.O_NOFOLLOW | constants.O_NONBLOCK);
    try {
        const stat = await file.stat();
        if (!stat.isFile() || stat.uid !== userInfo().uid || (stat.mode & 0o077) || stat.size > 16384 || stat.nlink !== 1)
            throw Error("Invalid device config permissions");
        const data = JSON.parse(await file.readFile("utf8"));
        if (typeof data.seed !== "string" || !key.test(data.seed) || typeof data.writable !== "boolean" || typeof data.identity !== "string" ||
            resolve(data.directory) !== data.directory) throw Error("Invalid enrollment");
        return data;
    } finally {
        await file.close();
    }
}

async function pairToken() {
    if (process.stdin.isTTY) console.error("Paste the single-use pairing ticket, then press Enter.");
    const reader = createInterface({ input: process.stdin, terminal: !!process.stdin.isTTY });
    try {
        for await (const line of reader) {
            if (key.test(line.trim())) return line.trim();
            break;
        }
    } finally {
        reader.close();
    }
    throw Error("Expected pairing token on stdin");
}

async function session(data: Config, config: string, guest: string, token: string | undefined, signal: AbortSignal) {
    const url = endpoint(data.url, data.id);
    const local = await openShare(data, guest, config);
    data.identity = local.identity;
    try {
        if (signal.aborted) return false;
        // A new export, mode or endpoint requires a new enrollment.
        const auth = createHmac("sha256", Buffer.from(data.seed, "base64url"))
            .update(JSON.stringify([url, data.directory, data.identity, data.writable])).digest("base64url");
        const socket = new WebSocket(url, {
            headers: {
                authorization: "Bearer " + auth, "X-PMA-Writable": String(data.writable),
                ...(token ? { "X-PMA-Pairing": token } : {}),
            },
            handshakeTimeout: 10_000, maxPayload: 36 * 1024, perMessageDeflate: false,
            followRedirects: false, rejectUnauthorized: true,
        });
        let current = "", forbidden = false, broken = false, active = 0;
        const stop = () => socket.terminate();
        const fail = () => { broken = true; stop(); };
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
        const used = new Set<string>();
        socket.on("message", async (frame, binary) => {
            try {
                idle.refresh();
                const request = JSON.parse(frame.toString());
                const { connectionId, id, action, args, deadline } = request;
                if (binary || typeof connectionId !== "string" || !uuid.test(connectionId)) return fail();
                if (!current) {
                    if (request.type !== "ready") return fail();
                    clearTimeout(ready);
                    if (token) writeFileSync(config, JSON.stringify(data), { flag: "wx", mode: 0o600 });
                    current = connectionId;
                    console.error(data.writable ? "Device connected (writable)" : "Device connected (read-only)");
                    return;
                }
                if (request.type !== "run" || current !== connectionId || typeof id !== "string" || !uuid.test(id) ||
                    typeof action !== "string" || !args || typeof args !== "object" || Array.isArray(args) ||
                    !Number.isSafeInteger(deadline) || used.has(id) || active >= 8 || used.size >= 65536) return fail();
                used.add(id);
                active++;
                const result = await local.run(action, args, Math.min(deadline, Date.now() + 12000));
                active--;
                if (socket.readyState === WebSocket.OPEN) socket.send(JSON.stringify({ id, ...result }));
            } catch { fail(); }
        });
        const code = await new Promise<number>(done => socket.once("close", done));
        signal.removeEventListener("abort", stop);
        clearTimeout(ready);
        clearTimeout(idle);
        if (forbidden || broken || (!current && token)) throw Error("Device handshake or operation failed");
        if (code === 4001 || code === 4003) return false;
        return current ? "reconnect" : "retry";
    } finally {
        await local.close();
    }
}

async function main() {
    const mode = process.argv[2];
    if (mode === "--help" || !mode) {
        console.log("pma-device pair --url <wss://host/v1/device-link> --id <uuid> --directory <project> [--writable] [--config <file>]");
        console.log("pma-device run [--config <file>]");
        console.log("Use a dedicated clean directory. Pairing reads a single-use ticket on stdin. Ctrl+C disconnects.");
        return;
    }
    if (mode !== "pair" && mode !== "run") throw Error("Expected pair or run");
    const { values } = parseArgs({ args: process.argv.slice(3), options: {
        url: { type: "string" }, id: { type: "string" }, directory: { type: "string" },
        writable: { type: "boolean" }, config: { type: "string" }, guest: { type: "string" },
    } });
    const config = resolve(values.config ?? join(homedir(), ".config/pi-managed-agents/device.json"));
    const guest = resolve(values.guest ?? join(import.meta.dirname, "../guest/target/release/pma-guest"));
    const parent = dirname(config);
    if (mode === "pair") await mkdir(parent, { recursive: true, mode: 0o700 });
    const owner = await lstat(parent);
    if (!owner.isDirectory() || owner.uid !== userInfo().uid || (owner.mode & 0o022) || await realpath(parent) !== parent)
        throw Error("Expected private config directory");
    let data: Config;
    let token: string | undefined;
    if (mode === "pair") {
        if (!values.url || !values.id || !values.directory || await lstat(config).catch(() => undefined))
            throw Error("Missing options or already enrolled");
        endpoint(values.url, values.id);
        data = { url: values.url, id: values.id, directory: resolve(values.directory), writable: !!values.writable,
            identity: "", seed: randomBytes(32).toString("base64url") };
        token = await pairToken();
    } else {
        if (values.url || values.id || values.directory || values.writable) throw Error("Cannot override enrollment");
        data = await load(config);
    }
    const controller = new AbortController();
    for (const event of ["SIGINT", "SIGTERM"]) process.once(event, () => controller.abort());
    let backoff = 500;
    while (!controller.signal.aborted) {
        const next = await session(data, config, guest, token, controller.signal);
        if (!next || controller.signal.aborted) break;
        token = undefined;
        console.error("Disconnected. Reconnecting without replaying commands.");
        if (next === "reconnect") backoff = 500;
        await delay(backoff * (0.5 + 0.5 * Math.random()), undefined, { signal: controller.signal }).catch(() => {});
        backoff = Math.min(30000, backoff * 2);
    }
}

main().catch(() => {
    console.error("Device unavailable. Check enrollment, the private export (mode 700), Bubblewrap, Guest and gateway.");
    process.exitCode = 1;
});
