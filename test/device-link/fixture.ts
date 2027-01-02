import { spawn } from "node:child_process";
import { randomUUID } from "node:crypto";
import { once } from "node:events";
import { existsSync } from "node:fs";
import { cp, mkdtemp, mkdir, readFile, rm, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import { expect } from "vitest";
import { WebSocket } from "ws";
import { devices } from "../../src/device-control.ts";
import { startDeviceGateway } from "../../src/device-gateway.ts";
import { deviceTools } from "../../src/device-tools.ts";
import { openLab } from "./lab.ts";

type Service = (directory: string) => Promise<{ command: string; args: string[]; tools: string[] }>;

export async function filesystemMcp(dir: string, tools: string[], path: string) {
    const root = process.env.PMA_TEST_MCP_ROOT!;
    const pkg = "node_modules/@modelcontextprotocol/server-filesystem";
    expect(JSON.parse(await readFile(join(root, pkg, "package.json"), "utf8")).version).toBe("3.0.0");
    await cp(join(root, "node_modules"), join(dir, "node_modules"), { recursive: true, verbatimSymlinks: true });
    return { command: "node", args: ["/device/" + pkg + "/dist/index.js", path], tools };
}

export async function setup(
    clean: AsyncDisposableStack,
    live?: Parameters<typeof openLab>[1],
    writable = true,
    development = false,
    service?: Service,
    hostMcp = false,
) {
    const lab = await openLab(process.env.PMA_TEST_DATABASE_URL!, live, development);
    clean.defer(lab.close);
    const { pool, errors, grant } = lab;
    const gateway = "test", secret = randomUUID();
    const start = (port?: number) => startDeviceGateway({ pool, gateway, secret, port, files: lab.files, onError: e => errors.push(e) });
    let server = await start();
    clean.defer(() => server.close());
    const url = "ws://127.0.0.1:" + server.port + "/v1/device-link";
    const network = { secret, routes: { test: "http://127.0.0.1:" + server.port } };
    const action = (params: Record<string, unknown>) => devices(pool, network, grant, params);
    const pair = await action({ action: "pair", name: "Test Debian" });
    if (!("token" in pair)) throw Error("Expected invitation");
    const { id, token } = pair;
    const root = await mkdtemp("/tmp/pma-share-");
    clean.defer(() => rm(root, { recursive: true }));
    const dir = join(root, "shared");
    await mkdir(dir, { mode: 0o700 });
    const marker = writable ? "test-state" : randomUUID().slice(0, 12);
    const mcp = join(root, "service.json");
    if (service) await writeFile(mcp, JSON.stringify(await service(dir)), { mode: 0o600 });
    else await writeFile(join(dir, "report.txt"), marker);
    if(development){
        await mkdir(join(dir,"skills/example"),{recursive:true});
        await writeFile(join(dir,"skills/example/SKILL.md"),"---\nname: example\ndescription: Device demo\n---\nprivate instructions");
    }
    const config = join(root, "client.json");
    const list = async (root = false) => {
        const data = await action({ action: "list", sessionId: root ? grant.sessionId : null });
        if (!("devices" in data)) throw Error("Missing catalog");
        return data;
    };
    const connection = async () => (await pool.query("SELECT connection_id FROM pma_platform.devices WHERE id=$1", [id])).rows[0]?.connection_id;
    async function connect(pairing: boolean) {
        const old = await connection();
        const flags = service ? ["--mcp", mcp] : [...(writable ? ["--writable"] : []), ...(development ? ["--development"] : [])];
        const launch = hostMcp ? ["--host-mcp", mcp] : ["--directory", dir, ...flags];
        const options = pairing ? ["pair", "--id", id, "--url", url, ...launch] : ["run"];
        const child = spawn(process.execPath, [process.env.PMA_TEST_DEVICE_CLIENT ?? fileURLToPath(new URL("../../src/device-client.ts", import.meta.url)),
            ...options, "--guest", process.env.PMA_TEST_DEVICE_GUEST!, "--config", config],
            { stdio: ["pipe", "ignore", "inherit"], env: hostMcp ? { HOME: root } : {}, cwd: hostMcp ? dir : undefined });
        const exit = once(child, "exit");
        clean.defer(async () => { child.kill(hostMcp ? "SIGTERM" : "SIGKILL"); await exit; });
        child.stdin.on("error", () => child.kill());
        child.stdin.end(pairing ? token + "\n" : "");
        await expect.poll(async () => existsSync(config) && (await connection()) !== old &&
            (await list()).devices[0]?.status === "online", { timeout: 15000 }).toBe(true);
        return { child, exit };
    }
    const { child, exit } = await connect(true);
    const client = () => lab.worker((jobs, lease) => [deviceTools(pool, network, jobs, lease, lab.transport)]);
    const enable = async (mode: string) => {
        const { devices } = await list(true);
        await action({ action: "grant", sessionId: grant.sessionId, id, revision: devices[0].revision, mode, hostMcp,
            workspaceId: grant.workspaceId, crossWorkspace: false });
    };
    const state = async () => (await pool.query("SELECT state FROM pma_platform.turns WHERE session_id=$1", [grant.sessionId])).rows[0]?.state;
    return { lab, id, dir, url, action, list, state, enable, client, connection, exit, child, marker,
        reconnect: () => connect(false),
        replay: async () => {
            const socket = new WebSocket(url + "/" + id, { headers: {
                Authorization: "Bearer " + token, "X-PMA-Pairing": token, "X-PMA-Writable": "true",
            } });
            await expect(once(socket, "open")).rejects.toThrow("401");
        },
        restart: async () => {
            const port = server.port;
            await server.close();
            server = await start(port);
        },
    };
}
