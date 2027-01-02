import { AsyncLocalStorage } from "node:async_hooks";
import { spawn } from "node:child_process";
import { once } from "node:events";
import { posix } from "node:path";
import {
    McpClient,
    PipeTransport,
    STATELESS_PROTOCOL_VERSION,
    type JsonRpcMessage,
    type Tool,
} from "@earendil-works/pi-mcp";
import { acceptsAction, decodeActions, mcpAction } from "./device-actions.ts";
import { openDeviceDirectory, type Share } from "./device-local.ts";

export type McpLaunch = { command: string; args?: string[]; tools?: string[] };
export class DeviceMcpError extends Error {}

export function launchConfig(value: unknown): McpLaunch {
    const c = value as McpLaunch;
    const safe = (s: unknown) =>
        typeof s === "string" && s.length <= 2048 && !s.includes("\0") && Buffer.from(s).toString() === s;
    if (
        !c ||
        typeof c !== "object" ||
        Object.keys(c).some((k) => !["command", "args", "tools"].includes(k)) ||
        !safe(c.command) ||
        !(
            ["node", "python3"].includes(c.command) ||
            (c.command.startsWith("/device/") && posix.normalize(c.command) === c.command)
        ) ||
        (c.args !== undefined && (!Array.isArray(c.args) || c.args.length > 64 || !c.args.every(safe))) ||
        (c.tools !== undefined &&
            (!Array.isArray(c.tools) ||
                !c.tools.length ||
                c.tools.length > 8 ||
                !c.tools.every(safe) ||
                new Set(c.tools).size !== c.tools.length)) ||
        Buffer.byteLength(JSON.stringify(c)) > 8192
    )
        throw new DeviceMcpError("Expected a local MCP command, optional string args and up to eight unique tools.");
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
    if (!chosen.length || chosen.length > 8)
        throw new DeviceMcpError("Select 1–8 tools in the local MCP file. Use inspect to list available names.");
    const actions = chosen.map((name) => {
        const tool = available.get(name);
        if (tool) {
            try {
                return mcpAction(tool);
            } catch {
                /* Do not print server data. */
            }
        }
        throw new DeviceMcpError("Missing or unsupported MCP tool. Check the selection with inspect.");
    });
    const header = Buffer.from(JSON.stringify(actions)).toString("base64url");
    if (!decodeActions(header))
        throw new DeviceMcpError("Invalid or oversized catalog. Select fewer tools (6 KiB total).");
    return { actions, header };
}

type Server = Share & { mcp: McpLaunch };

async function connectMcp(share: Server, excluded: string[], controller: AbortController) {
    if (share.writable || share.development) throw new DeviceMcpError("MCP requires a separate tool-only pairing.");
    const spec = launchConfig(share.mcp);
    const { handle, sandbox, verifyExport } = await openDeviceDirectory(share, excluded);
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
            const child = spawn(
                "/usr/bin/bwrap",
                [
                    ...sandbox(false, true),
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
            const kill = () => {
                child.kill("SIGKILL");
            };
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
        const { actions, header } = catalogOf(tools, share.mcp.tools);
        async function run(action: string, args: Record<string, unknown>, deadline: number) {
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
            header,
            run,
            close,
            async catalog() {
                verifyExport();
                return {};
            },
        };
    } catch (error) {
        await close();
        throw error;
    }
}
