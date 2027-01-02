import { createHmac, randomBytes } from "node:crypto";
import { constants, writeFileSync } from "node:fs";
import { lstat, mkdir, open, realpath } from "node:fs/promises";
import { homedir, userInfo } from "node:os";
import { dirname, join, resolve } from "node:path";
import { createInterface } from "node:readline/promises";
import { parseArgs } from "node:util";
import { endpoint, key, runLink } from "./device-link.ts";
import { toolAdapter } from "./device-sdk.ts";
import { DeviceMcpError, inspectMcp, launchConfig, openMcp, type McpLaunch } from "./device-mcp.ts";
import { openShare } from "./device-local.ts";

type Config = {
    url: string;
    id: string;
    directory: string;
    writable: boolean;
    development?: boolean;
    mcp?: McpLaunch;
    hostMcp?: boolean;
    identity: string;
    seed: string;
};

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
    if (data.hostMcp !== undefined && (data.hostMcp !== true || !data.mcp || !data.identity.startsWith("host:")))
        throw Error("Invalid host enrollment");
    if (data.mcp !== undefined) launchConfig(data.mcp, data.hostMcp);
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
        console.log("pma-device inspect --host-mcp <private.json>");
        console.log(
            "pma-device pair --url <wss://host/v1/device-link> --id <uuid> --host-mcp <private.json> [--config <file>]",
        );
        console.log("--host-mcp runs a trusted local program with your OS permissions, including during inspect.");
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
            "host-mcp": { type: "string" },
            guest: { type: "string" },
        },
    });
    const config = resolve(values.config ?? join(homedir(), ".config/pi-managed-agents/device.json"));
    const guest = resolve(values.guest ?? join(import.meta.dirname, "../guest/target/release/pma-guest"));
    const controller = new AbortController();
    for (const event of ["SIGINT", "SIGTERM"]) process.once(event, () => controller.abort());
    const excluded = [config, guest];
    let mcp: McpLaunch | undefined;
    const hostMcp = values["host-mcp"] !== undefined;
    const launchFile = values["host-mcp"] ?? values.mcp;
    const directory = hostMcp ? process.cwd() : values.directory;
    if (launchFile !== undefined) {
        if (
            mode === "run" ||
            !directory ||
            values.writable ||
            values.development ||
            (hostMcp && (values.directory !== undefined || values.mcp !== undefined))
        )
            throw new DeviceMcpError("Choose a separate enrollment for a host MCP server or an isolated --directory.");
        const path = resolve(launchFile);
        if (path !== (await realpath(path))) throw Error("Invalid MCP launch path");
        excluded.push(path);
        mcp = launchConfig(await privateConfig(path), hostMcp);
    }
    if (mode === "inspect") {
        if (!mcp || !directory || values.url || values.id) throw Error("Inspect requires a local MCP server");
        return inspectMcp({ directory, writable: false, mcp, hostMcp }, excluded, controller);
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
        if (!values.url || !values.id || !directory || (await lstat(config).catch(() => undefined)))
            throw Error("Missing options or already enrolled");
        endpoint(values.url, values.id);
        data = {
            url: values.url,
            id: values.id,
            directory: resolve(directory),
            hostMcp: hostMcp || undefined,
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
    const url = endpoint(data.url, data.id);
    if (data.hostMcp) console.error("Starting trusted MCP server with local user permissions.");
    const local = data.mcp
        ? await openMcp({ ...data, mcp: data.mcp }, excluded, controller)
        : await openShare(data, guest, config);
    data.identity = local.identity;
    try {
        // Keep the original credential scope for existing CLI enrollments.
        const scope = [url, data.directory, data.identity, data.writable];
        if (data.development) scope.push("development");
        if (data.mcp) scope.push(data.hostMcp ? "host-mcp" : "mcp", JSON.stringify(data.mcp));
        const credential = createHmac("sha256", Buffer.from(data.seed, "base64url"))
            .update(JSON.stringify(scope))
            .digest("base64url");
        await runLink(
            {
                url: data.url,
                id: data.id,
                credential,
                pairingToken: token,
                signal: controller.signal,
                onReady() {
                    if (token) writeFileSync(config, JSON.stringify(data), { flag: "wx", mode: 0o600 });
                    token = undefined;
                    if (data.mcp)
                        console.error(data.hostMcp ? "Device connected (host MCP)" : "Device connected (isolated MCP)");
                    else console.error(data.writable ? "Device connected (writable)" : "Device connected (read-only)");
                },
                onReconnect() {
                    console.error("Disconnected. Reconnecting without replaying commands.");
                },
            },
            "listTools" in local
                ? toolAdapter(local, !!data.hostMcp)
                : {
                      writable: data.writable,
                      development: data.development,
                      catalog: local.catalog,
                      run: (action, args, call, transfer) => local.run(action, args, call.deadline, transfer),
                  },
        );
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
