import { createHash } from "node:crypto";
import { Type } from "typebox";
import { Value } from "typebox/value";
import { actionArguments, actionName } from "./device-actions.ts";
import { commandHash, type ToolRequest } from "./tool-executor.ts";

export type DeviceNetwork = { routes: Record<string, string>; secret: string };
export type Mode = "read" | "ask" | "auto" | "full";
export type Destination = {
    deviceId: string;
    connectionId: string;
    gateway: string;
    revision: string;
};
export type Guard = Destination & {
    id: string;
    deadline: number;
    hash: string;
    review: boolean;
    peer?: Destination;
};
export const keyHash = (s: string) => createHash("sha256").update(s).digest();
export const validKey = /^[A-Za-z0-9_-]{43}$/;
const uuid = Type.String({ pattern: "^[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}$" });
const text = Type.String({ maxLength: 32768 });
const path = Type.String({ minLength: 1, maxLength: 4096 });
const options = { additionalProperties: false };
export const commands = {
    device_invoke: Type.Object({ deviceId: uuid, tool: actionName, arguments: actionArguments }, options),
    device_exec: Type.Object(
        {
            deviceId: uuid,
            command: Type.String({ minLength: 1, maxLength: 16384 }),
            access: Type.Union([Type.Literal("read"), Type.Literal("write")]),
        },
        options,
    ),
    device_copy: Type.Object({ deviceId: uuid, path, destinationId: uuid, destinationPath: path }, options),
    device_upload: Type.Object({ deviceId: uuid, path, workspacePath: path }, options),
    device_download: Type.Object({ deviceId: uuid, path, workspacePath: path }, options),
    device_read: Type.Object({ deviceId: uuid, path }, options),
    device_edit: Type.Object({ deviceId: uuid, path, oldText: Type.String({ minLength: 1 }), newText: text }, options),
    device_write: Type.Object({ deviceId: uuid, path, content: text }, options),
    device_bash: Type.Object(
        { deviceId: uuid, command: Type.Union([Type.Literal("pwd"), Type.Literal("ls -la")]) },
        options,
    ),
};
export function deviceCommand(name: string, args: Record<string, unknown>) {
    if (!Object.hasOwn(commands, name) || !Value.Check(commands[name as keyof typeof commands], args)) return;
    const { deviceId, ...rest } = args;
    const values = "arguments" in rest ? Object.values(rest.arguments) : Object.values(rest);
    if (values.some((v) => typeof v === "string" && (v.includes("\0") || Buffer.from(v).toString() !== v))) return;
    if (
        "path" in rest &&
        String(rest.path)
            .split("/")
            .some((component) => !component || component.startsWith("."))
    )
        return;
    if (
        "workspacePath" in rest &&
        String(rest.workspacePath)
            .split("/")
            .some((p) => !p || p === "." || p === "..")
    )
        return;
    if (
        "destinationId" in rest &&
        (rest.destinationId === deviceId ||
            rest.destinationPath.split("/").some((part) => !part || part.startsWith(".")))
    )
        return;
    const action = name === "device_exec" && "access" in rest && rest.access === "write" ? "exec_write" : name.slice(7);
    if (Buffer.byteLength(JSON.stringify({ action, args: rest })) > 32768) return;
    return { action, deviceId: String(deviceId), args: rest, hash: commandHash({ name, arguments: args }) };
}
export function policy(mode: Mode, writable: boolean, action: string, development = false) {
    if (action === "invoke") return mode === "read" ? "deny" : mode === "ask" ? "review" : "allow";
    if (action === "read" || action === "bash") return "allow";
    if (!["edit", "write"].includes(action) && !development) return "deny";
    if (!["exec", "upload", "copy"].includes(action) && (!writable || mode === "read")) return "deny";
    if (mode === "read") return action === "exec" ? "allow" : "deny";
    if (mode === "auto" && development) return "allow";
    if (mode === "full" || (mode === "auto" && action === "edit")) return "allow";
    return "review";
}

const time = Type.Integer({ minimum: 1, maximum: 8640000000000000 });
const epoch = Type.String({ pattern: "^[1-9][0-9]{0,18}$" });
const hash = Type.String({ pattern: "^[a-f0-9]{64}$" });
const envelope = Type.Object(
    {
        address: Type.Object(
            {
                sessionId: uuid,
                taskId: Type.Integer({ minimum: 1, maximum: Number.MAX_SAFE_INTEGER }),
                id: uuid,
                deadline: time,
                epoch,
                commandHash: hash,
            },
            options,
        ),
        epoch,
        leaseId: uuid,
        command: Type.Object(
            {
                name: Type.Literal("device"),
                arguments: Type.Object(
                    {
                        name: Type.String(),
                        input: Type.Object({}),
                        guard: Type.Object(
                            {
                                id: uuid,
                                deadline: time,
                                hash,
                                review: Type.Boolean(),
                                peer: Type.Optional(
                                    Type.Object(
                                        {
                                            deviceId: uuid,
                                            connectionId: uuid,
                                            gateway: Type.String(),
                                            revision: uuid,
                                        },
                                        options,
                                    ),
                                ),
                                deviceId: uuid,
                                gateway: Type.String(),
                                revision: uuid,
                                connectionId: uuid,
                            },
                            options,
                        ),
                    },
                    options,
                ),
            },
            options,
        ),
    },
    options,
);
export type DeviceRequest = ToolRequest & {
    command: { arguments: { name: string; input: Record<string, unknown>; guard: Guard } };
};
export function validRequest(value: unknown): value is DeviceRequest {
    return Value.Check(envelope, value);
}

export async function contact(
    network: DeviceNetwork,
    gateway: string,
    method: "submit" | "online" | "catalog",
    body: unknown,
) {
    if (!Object.hasOwn(network.routes, gateway)) throw Error("Unknown gateway");
    const res = await fetch(network.routes[gateway] + "/private/" + method, {
        method: "POST",
        redirect: "error",
        signal: AbortSignal.timeout(method === "submit" ? 5000 : 1800),
        headers: { authorization: "Bearer " + network.secret, "content-type": "application/json" },
        body: JSON.stringify(body),
    });
    if (!res.ok) throw Error("Device gateway unavailable");
    return res.json();
}

export async function connected(
    network: DeviceNetwork,
    devices: { gateway: string | null; connectionId: string | null }[],
    catalogs?: Map<string, unknown>,
) {
    const groups = new Map<string, string[]>();
    const found = new Set<string>();
    for (const { gateway, connectionId } of devices) {
        if (!gateway || !connectionId) continue;
        const ids = groups.get(gateway) ?? [];
        ids.push(connectionId);
        groups.set(gateway, ids);
    }
    await Promise.all(
        Array.from(groups, async ([gateway, ids]) => {
            try {
                const live = await contact(network, gateway, catalogs ? "catalog" : "online", ids);
                if (catalogs) {
                    for (const id of ids)
                        if (live && Object.hasOwn(live, id)) {
                            found.add(id);
                            catalogs.set(id, live[id]);
                        }
                    return;
                }
                if (Array.isArray(live)) for (const id of live) found.add(id);
            } catch {
                /* The peer may have retired since the last connection. */
            }
        }),
    );
    return found;
}
