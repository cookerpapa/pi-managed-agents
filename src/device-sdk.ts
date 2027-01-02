import { acceptsAction, mcpAction, validActions, type DeviceAction } from "./device-actions.ts";
import { runLink, type DeviceAdapter, type DeviceCall, type DeviceOptions, type DeviceResult } from "./device-link.ts";

export type { DeviceCall, DeviceOptions, DeviceResult };
export type DeviceTool = { name: string; description?: string; inputSchema: object };
export type DeviceProvider = {
    listTools(): readonly DeviceTool[] | Promise<readonly DeviceTool[]>;
    callTool(name: string, args: Record<string, unknown>, call: DeviceCall): DeviceResult | Promise<DeviceResult>;
};

/** Run an outbound tool-only device until stopped, removed or replaced. The caller owns its credentials. */
export function runDevice(options: DeviceOptions, provider: DeviceProvider): Promise<void> {
    return runLink(options, toolAdapter(provider));
}

/** @internal The CLI also uses this adapter for its owner-selected local MCP process. */
export function toolAdapter(provider: DeviceProvider, hostMcp = false): DeviceAdapter {
    let pinned: DeviceAction[] | undefined;
    return {
        writable: false,
        mode: hostMcp ? "host-mcp" : "stdio",
        async catalog() {
            const actions = (await provider.listTools()).map(mcpAction);
            if (!validActions(actions)) throw Error("Invalid device catalog");
            if (pinned && JSON.stringify(pinned) !== JSON.stringify(actions))
                throw Error("Device catalog changed. Pair again.");
            return (pinned ??= actions);
        },
        async run(action, args, call) {
            const name = args.tool;
            if (
                action !== "invoke" ||
                Object.keys(args).length !== 2 ||
                typeof name !== "string" ||
                !pinned ||
                !acceptsAction(pinned, name, args.arguments) ||
                Buffer.byteLength(JSON.stringify(args)) > 32768 ||
                call.signal.aborted ||
                call.deadline <= Date.now()
            )
                return { text: "Request outside device policy.", isError: true };
            const { text, isError } = await provider.callTool(name, args.arguments as Record<string, unknown>, call);
            if (
                call.signal.aborted ||
                call.deadline <= Date.now() ||
                typeof text !== "string" ||
                typeof isError !== "boolean" ||
                text.includes("\0") ||
                Buffer.byteLength(text) > 32768 ||
                Buffer.from(text).toString() !== text
            )
                throw Error("Unconfirmed device result");
            return { text, isError };
        },
    };
}
