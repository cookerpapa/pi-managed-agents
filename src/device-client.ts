import { createHmac, randomBytes } from "node:crypto";
import { constants, writeFileSync } from "node:fs";
import { lstat, mkdir, open, realpath } from "node:fs/promises";
import { homedir, userInfo } from "node:os";
import { dirname, join, resolve } from "node:path";
import { createInterface } from "node:readline/promises";
import { setTimeout as delay } from "node:timers/promises";
import { parseArgs } from "node:util";
import { WebSocket } from "ws";
import { DeviceMcpError, inspectMcp, launchConfig, openMcp, type McpLaunch } from "./device-mcp.ts";
import { openShare } from "./device-local.ts";

const uuid = /^[a-f0-9]{8}(?:-[a-f0-9]{4}){3}-[a-f0-9]{12}$/;
const key = /^[A-Za-z0-9_-]{43}$/;
type Config = {
    url: string;
    id: string;
    directory: string;
    writable: boolean;
    development?: boolean;
    mcp?: McpLaunch;
    identity: string;
    seed: string;
};

function endpoint(url: string, id: string) {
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

async function privateConfig(path: string) {
    const file = await open(path, constants.O_RDONLY | constants.O_NOFOLLOW | constants.O_NONBLOCK);
    try {
        const stat = await file.stat();
        if (!stat.isFile() || stat.uid !== userInfo().uid || stat.mode & 0o077 || stat.size > 16384 || stat.nlink !== 1)
            throw Error("Invalid device config permissions");
        return JSON.parse(await file.readFile("utf8"));
    } finally {
        await file.close();
    }
}

async function load(path: string): Promise<Config> {
    const data = await privateConfig(path);
    if (
        (data.development !== undefined && typeof data.development !== "boolean") ||
        typeof data.seed !== "string" ||
        !key.test(data.seed) ||
        typeof data.writable !== "boolean" ||
        typeof data.identity !== "string" ||
        !data.identity ||
        resolve(data.directory) !== data.directory
    )
        throw Error("Invalid enrollment");
    if (data.mcp !== undefined) launchConfig(data.mcp);
    return data;
}

async function pairToken(signal: AbortSignal) {
    if (process.stdin.isTTY) console.error("Paste the single-use pairing ticket, then press Enter.");
    const reader = createInterface({ input: process.stdin, terminal: !!process.stdin.isTTY, signal });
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

type Share = Awaited<ReturnType<typeof openShare | typeof openMcp>>;
type Result = { text: string; isError: boolean };
const unknown = { text: "Device result unknown. Inspect before repeating the operation.", isError: true };

async function session(
    data: Config,
    config: string,
    local: Share,
    token: string | undefined,
    signal: AbortSignal,
    boot: string,
    jobs: Map<string, Promise<Result>>,
) {
    const url = endpoint(data.url, data.id);
    if (signal.aborted) return false;
    const catalog = await local.catalog();
    if (signal.aborted) return false;
    const scope = [url, data.directory, data.identity, data.writable];
    if (data.development) scope.push("development");
    if (data.mcp) scope.push("mcp", JSON.stringify(data.mcp));
    const auth = createHmac("sha256", Buffer.from(data.seed, "base64url"))
        .update(JSON.stringify(scope))
        .digest("base64url");
    const socket = new WebSocket(url, {
        headers: {
            authorization: "Bearer " + auth,
            "X-PMA-Writable": String(data.writable),
            "X-PMA-Boot": boot,
            "X-PMA-Development": String(!!data.development),
            ...("header" in local ? { "X-PMA-Actions": local.header } : {}),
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
    const used = new Set<string>();
    function report(id: string) {
        const job = jobs.get(id);
        void Promise.resolve(job ?? unknown)
            .then((result) => {
                if (socket.readyState === WebSocket.OPEN) socket.send(JSON.stringify({ id, ...result }));
            })
            .catch(fail);
    }
    socket.on("message", (frame, binary) => {
        try {
            idle.refresh();
            const request = JSON.parse(frame.toString());
            const { connectionId, id, action, args, deadline, ticket } = request;
            if (binary || typeof connectionId !== "string" || !uuid.test(connectionId)) return fail();
            if (!current) {
                if (request.type !== "ready") return fail();
                const collect = request.collect ?? [];
                if (
                    !Array.isArray(collect) ||
                    collect.length > 8 ||
                    collect.some((id) => typeof id !== "string" || !uuid.test(id))
                )
                    return fail();
                clearTimeout(ready);
                if (token) writeFileSync(config, JSON.stringify(data), { flag: "wx", mode: 0o600 });
                current = connectionId;
                if (data.development) socket.send(JSON.stringify({ type: "skills", ...catalog }));
                for (const id of collect) {
                    used.add(id);
                    report(id);
                }
                if (data.mcp) console.error("Device connected (MCP tools)");
                else console.error(data.writable ? "Device connected (writable)" : "Device connected (read-only)");
                return;
            }
            if (request.type === "received" && current === connectionId && typeof id === "string" && used.has(id)) {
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
                used.has(id) ||
                jobs.has(id) ||
                jobs.size >= 8 ||
                used.size >= 65536
            )
                return fail();
            used.add(id);
            const copy = action === "upload" || action === "download";
            if (copy && (!data.development || typeof ticket !== "string" || !key.test(ticket))) return fail();
            const until = Math.min(
                deadline,
                Date.now() + (copy ? 300000 : data.mcp ? 25000 : action.startsWith("exec") ? 22000 : 12000),
            );
            const transfer = copy
                ? {
                      token: ticket,
                      url: url.replace(/^ws/, "http") + "/file",
                      signal: AbortSignal.any([signal, AbortSignal.timeout(Math.max(0, until - Date.now()))]),
                  }
                : undefined;
            const job = local.run(action, args, until, transfer).catch(() => unknown);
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

async function main() {
    const mode = process.argv[2];
    if (mode === "--help" || !mode) {
        console.log(
            "pma-device pair --url <wss://host/v1/device-link> --id <uuid> --directory <project> [--writable] [--development] [--config <file>]",
        );
        console.log("pma-device inspect --directory <server> --mcp <private.json>");
        console.log(
            "pma-device pair --url <wss://host/v1/device-link> --id <uuid> --directory <server> --mcp <private.json> [--config <file>]",
        );
        console.log("pma-device run [--config <file>]");
        console.log(
            "--development allows isolated project commands (including hidden files), Skill summaries and file copies.",
        );
        console.log("Use a dedicated clean directory. Pairing reads a single-use ticket on stdin. Ctrl+C disconnects.");
        return;
    }
    if (!["pair", "run", "inspect"].includes(mode)) throw Error("Expected pair, run or inspect");
    const { values } = parseArgs({
        args: process.argv.slice(3),
        options: {
            url: { type: "string" },
            id: { type: "string" },
            directory: { type: "string" },
            writable: { type: "boolean" },
            development: { type: "boolean" },
            config: { type: "string" },
            mcp: { type: "string" },
            guest: { type: "string" },
        },
    });
    const config = resolve(values.config ?? join(homedir(), ".config/pi-managed-agents/device.json"));
    const guest = resolve(values.guest ?? join(import.meta.dirname, "../guest/target/release/pma-guest"));
    const controller = new AbortController();
    for (const event of ["SIGINT", "SIGTERM"]) process.once(event, () => controller.abort());
    const excluded = [config, guest];
    let mcp: McpLaunch | undefined;
    if (values.mcp !== undefined) {
        if (mode === "run" || !values.directory || values.writable || values.development)
            throw new DeviceMcpError(
                "Use a dedicated --directory for MCP. Cannot override enrollment or mix device modes.",
            );
        const path = resolve(values.mcp);
        if (path !== (await realpath(path))) throw Error("Invalid MCP launch path");
        excluded.push(path);
        mcp = launchConfig(await privateConfig(path));
    }
    if (mode === "inspect") {
        if (!mcp || !values.directory || values.url || values.id) throw Error("Inspect requires a local MCP server");
        return inspectMcp({ directory: values.directory, writable: false, mcp }, excluded, controller);
    }
    const parent = dirname(config);
    if (mode === "pair") await mkdir(parent, { recursive: true, mode: 0o700 });
    const owner = await lstat(parent);
    if (
        !owner.isDirectory() ||
        owner.uid !== userInfo().uid ||
        owner.mode & 0o022 ||
        (await realpath(parent)) !== parent
    )
        throw Error("Expected private config directory");
    let data: Config;
    let token: string | undefined;
    if (mode === "pair") {
        if (!values.url || !values.id || !values.directory || (await lstat(config).catch(() => undefined)))
            throw Error("Missing options or already enrolled");
        endpoint(values.url, values.id);
        data = {
            url: values.url,
            id: values.id,
            directory: resolve(values.directory),
            writable: !!values.writable,
            development: !!values.development,
            identity: "",
            mcp,
            seed: randomBytes(32).toString("base64url"),
        };
        token = await pairToken(controller.signal);
    } else {
        if (values.url || values.id || values.directory || values.writable || values.development)
            throw Error("Cannot override enrollment");
        data = await load(config);
    }
    endpoint(data.url, data.id);
    const local = data.mcp
        ? await openMcp({ ...data, mcp: data.mcp }, excluded, controller)
        : await openShare(data, guest, config);
    data.identity = local.identity;
    const boot = randomBytes(32).toString("base64url");
    const jobs = new Map<string, Promise<Result>>();
    try {
        let backoff = 500;
        while (!controller.signal.aborted) {
            const next = await session(data, config, local, token, controller.signal, boot, jobs);
            if (!next || controller.signal.aborted) break;
            token = undefined;
            console.error("Disconnected. Reconnecting without replaying commands.");
            if (next === "reconnect") backoff = 500;
            await delay(backoff * (0.5 + 0.5 * Math.random()), undefined, { signal: controller.signal }).catch(
                () => {},
            );
            backoff = Math.min(30000, backoff * 2);
        }
        if (controller.signal.reason instanceof DeviceMcpError) throw controller.signal.reason;
    } finally {
        controller.abort();
        await local.close();
    }
}

main().catch((error) => {
    console.error(
        error instanceof DeviceMcpError
            ? error.message
            : "Device unavailable. Check enrollment, the private export (700), config (600), Bubblewrap, Guest or MCP and gateway.",
    );
    process.exitCode = 1;
});
