import { createHash } from "node:crypto";
import { Type } from "typebox";
import { Value } from "typebox/value";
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
};
export const keyHash = (s: string) => createHash("sha256").update(s).digest();
export const validKey = /^[A-Za-z0-9_-]{43}$/;
const uuid = Type.String({ pattern: "^[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}$" });
const text = Type.String({ maxLength: 32768 });
const path = Type.String({ minLength: 1, maxLength: 4096 });
const options = { additionalProperties: false };
export const commands = {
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
    if (
        Object.values(rest).some(
            (val) => typeof val !== "string" || val.includes("\0") || Buffer.from(val).toString() !== val,
        )
    )
        return;
    if (
        "path" in rest &&
        String(rest.path)
            .split("/")
            .some((component) => !component || component.startsWith("."))
    )
        return;
    const action = name.slice(7);
    if (Buffer.byteLength(JSON.stringify({ action, args: rest })) > 32768) return;
    return { action, deviceId: String(deviceId), args: rest, hash: commandHash({ name, arguments: args }) };
}
export function policy(mode: Mode, writable: boolean, action: string) {
    if (action === "read" || action === "bash") return "allow";
    if (!writable || mode === "read") return "deny";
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

export async function contact(network: DeviceNetwork, gateway: string, method: "submit" | "online", body: unknown) {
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
                const live = await contact(network, gateway, "online", ids);
                if (Array.isArray(live)) for (const id of live) found.add(id);
            } catch {
                /* The peer may have retired since the last connection. */
            }
        }),
    );
    return found;
}
