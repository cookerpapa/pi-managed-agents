import { AsyncLocalStorage } from "node:async_hooks";
import { spawn } from "node:child_process";
import { once } from "node:events";
import { constants, fstatSync, readlinkSync } from "node:fs";
import { open } from "node:fs/promises";
import { posix } from "node:path";
import {
    McpClient,
    PipeTransport,
    STATELESS_PROTOCOL_VERSION,
    type JsonRpcMessage,
    type Tool,
} from "@earendil-works/pi-mcp";
import { acceptsAction, mcpAction, validActions } from "./device-actions.ts";
import type { DeviceCall } from "./device-sdk.ts";
import { openDeviceDirectory, type Share } from "./device-local.ts";

export type McpLaunch = { command: string; args?: string[]; tools?: string[] };
export class DeviceMcpError extends Error {}

export function launchConfig(value: unknown, hostMcp = false): McpLaunch {
    const c = value as McpLaunch;
    const safe = (s: unknown) =>
        typeof s === "string" && s.length <= 2048 && !s.includes("\0") && Buffer.from(s).toString() === s;
    if (
        !c ||
        typeof c !== "object" ||
        Object.keys(c).some((k) => !["command", "args", "tools"].includes(k)) ||
        !safe(c.command) ||
        !c.command.trim() ||
        !(
            hostMcp === true ||
            ["node", "python3"].includes(c.command) ||
            (c.command.startsWith("/device/") && posix.normalize(c.command) === c.command)
        ) ||
        (c.args !== undefined && (!Array.isArray(c.args) || c.args.length > 64 || !c.args.every(safe))) ||
        (c.tools !== undefined &&
            (!Array.isArray(c.tools) ||
                !c.tools.length ||
                !c.tools.every((name) => name && safe(name)) ||
                new Set(c.tools).size !== c.tools.length)) ||
        Buffer.byteLength(JSON.stringify(c)) > 8192
    )
        throw new DeviceMcpError(
            "Expected a local MCP command, optional string args and an optional list of unique tools.",
        );
    return c;
}

// One permit per invocation, including when Pi tries to renegotiate and repeat a stateless call.
const dispatch = new AsyncLocalStorage<{ sent: boolean; deadline: number }>();
class DevicePipe extends PipeTransport {
    private pages = 0;
    override async send(message: JsonRpcMessage) {
        if ("method" in message && message.method === "tools/list" && (dispatch.getStore() || ++this.pages > 16))
            throw Error("MCP catalog request refused");
        if ("method" in message && message.method === "tools/call") {
            const permit = dispatch.getStore();
            if (!permit || permit.sent || permit.deadline <= Date.now()) throw Error("MCP dispatch refused");
            permit.sent = true;
        }
        await super.send(message);
    }
}

function catalogOf(tools: Tool[], names?: string[]) {
    const available = new Map(tools.map((t) => [t.name, t]));
    if (available.size !== tools.length) throw new DeviceMcpError("Duplicate MCP names.");
    const chosen = names ?? [...available.keys()].sort();
    const actions = [];
    for (const name of chosen) {
        const tool = available.get(name);
        if (tool) {
            try {
                actions.push(mcpAction(tool));
                continue;
            } catch {
                /* Do not print server data. */
            }
        }
        if (names) throw new DeviceMcpError("Missing or unsupported MCP tool. Check the selection with inspect.");
    }
    if (actions.length < chosen.length)
        console.error("Skipped unsupported MCP tools (%d). Run inspect for details.", chosen.length - actions.length);
    if (!actions.length) throw new DeviceMcpError("No supported MCP tools available.");
    if (!validActions(actions)) throw new DeviceMcpError("Invalid or oversized catalog. Select fewer tools.");
    return actions;
}

type Server = Share & { mcp: McpLaunch; hostMcp?: boolean };

async function hostDirectory(share: Server) {
    if (
        process.platform !== "linux" ||
        !process.getuid?.() ||
        !process.geteuid?.() ||
        !posix.isAbsolute(share.directory)
    )
        throw new DeviceMcpError("Host MCP requires an unprivileged Linux account and an absolute working directory.");
    const handle = await open(share.directory, constants.O_DIRECTORY | constants.O_RDONLY | constants.O_NOFOLLOW);
    // Change directory through the checked descriptor even if the path is replaced before spawn.
    const cwd = "/proc/self/fd/" + handle.fd;
    function verifyExport() {
        const { dev, ino } = fstatSync(handle.fd, { bigint: true });
        const identity = "host:" + dev + ":" + ino;
        if (readlinkSync(cwd) !== share.directory || (share.identity && share.identity !== identity))
            throw new DeviceMcpError("Host MCP working directory changed. Pair again.");
        return identity;
    }
    return { handle, cwd, verifyExport };
}

function hostEnvironment() {
    const env: NodeJS.ProcessEnv = {};
    const desktop = ["DISPLAY", "WAYLAND_DISPLAY", "XDG_RUNTIME_DIR", "DBUS_SESSION_BUS_ADDRESS", "XAUTHORITY"];
    for (const name of ["PATH", "HOME", "USER", "LANG", ...desktop])
        if (process.env[name] !== undefined) env[name] = process.env[name];
    return env;
}

async function connectMcp(share: Server, excluded: string[], controller: AbortController) {
    if (share.writable || share.development || (share.hostMcp !== undefined && typeof share.hostMcp !== "boolean"))
        throw new DeviceMcpError("MCP requires a separate tool-only pairing.");
    const spec = launchConfig(share.mcp, share.hostMcp);
    const directory = share.hostMcp ? await hostDirectory(share) : await openDeviceDirectory(share, excluded);
    const { handle, verifyExport } = directory;
    const client = new McpClient({ name: "pma-device", version: "1.0.0", requestTimeoutMs: 10000 });
    const { signal } = controller;
    let closed = false;
    function lost() {
        if (!closed && !signal.aborted) controller.abort(new DeviceMcpError("MCP unavailable or catalog changed."));
    }
    async function close() {
        closed = true;
        try {
            await client.close();
        } finally {
            await handle.close();
        }
    }
    let listing = true,
        bytes = 0;
    const transport = new DevicePipe({
        maxMessageBytes: 1024 * 1024,
        closeTimeoutMs: 500,
        async open(handlers) {
            const host = "cwd" in directory;
            const child = host
                ? spawn(spec.command, spec.args ?? [], {
                      cwd: directory.cwd,
                      env: hostEnvironment(),
                      detached: true,
                      shell: false,
                      stdio: ["pipe", "pipe", "ignore"],
                  })
                : spawn(
                      "/usr/bin/bwrap",
                      [
                          ...directory.sandbox(false, true),
                          "--proc",
                          "/proc",
                          "--remount-ro",
                          "/",
                          "--chdir",
                          "/tmp",
                          "--",
                          spec.command,
                          ...(spec.args ?? []),
                      ],
                      { env: {}, stdio: ["pipe", "pipe", "ignore", handle.fd] },
                  );
            // The leader can exit while its helpers still hold pipes open.
            let group = host && child.pid;
            const kill = () => {
                if (!group) {
                    child.kill("SIGKILL");
                    return;
                }
                try {
                    process.kill(-group, "SIGKILL");
                } catch (error) {
                    if ((error as NodeJS.ErrnoException).code !== "ESRCH") lost();
                }
            };
            if (group) {
                process.once("exit", kill);
                signal.addEventListener("abort", kill, { once: true });
                child.once("exit", () => {
                    process.off("exit", kill);
                    signal.removeEventListener("abort", kill);
                    kill();
                    group = undefined;
                    lost();
                });
            }
            child.stdin!.on("error", kill);
            child.stdout!.on("error", kill);
            child.stdout!.on("data", (chunk) => {
                if (listing && (bytes += chunk.byteLength) > 2 * 1024 * 1024) return kill();
                handlers.onStdout(chunk);
            });
            return {
                exited: once(child, "close"),
                write: (data) => {
                    if (child.stdin!.writableLength > 1024 * 1024) {
                        kill();
                        throw Error("MCP pipe stalled");
                    }
                    child.stdin!.write(data);
                },
                closeStdin: () => {
                    child.stdin!.end();
                },
                close: kill,
            };
        },
    });
    client.onClose(lost);
    client.onError(lost);
    client.onNotification("notifications/tools/list_changed", lost);
    try {
        signal.throwIfAborted();
        const identity = verifyExport();
        const info = await client.connect(transport);
        if (info.protocolVersion === STATELESS_PROTOCOL_VERSION && info.capabilities.tools?.listChanged) {
            const timer = setTimeout(lost, 10000);
            try {
                const subscription = await client.listen({ toolsListChanged: true }, { signal });
                void subscription.closed.then(lost, lost);
                if (!subscription.notifications.toolsListChanged) lost();
            } finally {
                clearTimeout(timer);
            }
        }
        const tools = await client.listTools({ signal: AbortSignal.any([signal, AbortSignal.timeout(10000)]) });
        signal.throwIfAborted();
        listing = false;
        return { identity, client, close, tools, verifyExport };
    } catch (error) {
        await close();
        throw error;
    }
}

export async function inspectMcp(share: Server, excluded: string[], controller: AbortController) {
    const { tools, close } = await connectMcp(share, excluded, controller);
    try {
        const names = share.mcp.tools;
        for (const tool of tools) {
            let supported = true;
            try {
                mcpAction(tool);
            } catch {
                supported = false;
            }
            console.log(JSON.stringify({ name: tool.name, supported, selected: names?.includes(tool.name) }));
        }
        if (names) catalogOf(tools, names);
    } finally {
        await close();
    }
}

export async function openMcp(share: Server, excluded: string[], controller: AbortController) {
    const { identity, client, tools, close, verifyExport } = await connectMcp(share, excluded, controller);
    const { signal } = controller;
    try {
        const actions = catalogOf(tools, share.mcp.tools);
        async function run(action: string, args: Record<string, unknown>, deadline: number, operation = signal) {
            const name = args.tool;
            if (
                signal.aborted ||
                action !== "invoke" ||
                Object.keys(args).length !== 2 ||
                typeof name !== "string" ||
                !acceptsAction(actions, name, args.arguments) ||
                Buffer.byteLength(JSON.stringify(args)) > 32768 ||
                !Number.isSafeInteger(deadline) ||
                deadline <= Date.now()
            )
                return { isError: true, text: "MCP call outside device policy." };
            const until = AbortSignal.any([
                signal,
                operation,
                AbortSignal.timeout(Math.max(0, Math.min(25000, deadline - Date.now()))),
            ]);
            const result = await dispatch.run({ sent: false, deadline }, () =>
                client.callTool(name, args.arguments as Record<string, unknown>, { signal: until, timeoutMs: 25000 }),
            );
            if (
                (result.isError !== undefined && typeof result.isError !== "boolean") ||
                result.content.some(
                    (p) => !p || typeof p.type !== "string" || (p.type === "text" && typeof p.text !== "string"),
                )
            )
                throw Error("Invalid MCP reply");
            let text = result.content.flatMap((part) => (part.type === "text" ? [part.text] : [])).join("\n");
            if (!text && result.structuredContent !== undefined) text = JSON.stringify(result.structuredContent);
            if (!text) text = result.content.length ? "MCP returned non-text content." : "No output.";
            const bytes = Buffer.from(text.replaceAll("\0", "�"));
            return {
                text:
                    bytes.byteLength > 32768 ? bytes.subarray(0, 32000).toString() + "\n[truncated]" : bytes.toString(),
                isError: !!result.isError,
            };
        }
        return {
            identity,
            actions,
            run,
            close,
            listTools() {
                verifyExport();
                return actions;
            },
            callTool(tool: string, args: Record<string, unknown>, call: DeviceCall) {
                return run("invoke", { tool, arguments: args }, call.deadline, call.signal);
            },
        };
    } catch (error) {
        await close();
        throw error;
    }
}
