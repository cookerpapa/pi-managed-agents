import { createHash } from "node:crypto";
import {
    AgentDoc,
    defineDoc,
    defineTask,
    GenerationTask,
    hook,
    hookTask,
    LiveDoc,
    ROOT_CONVERSATION_ID,
    type AfterToolsDecision,
    type HookApi,
    type Extension,
} from "@earendil-works/pi-durable";
import type { Context } from "@earendil-works/chord/context";
import { Type, type Static } from "typebox";
import { Value } from "typebox/value";
import { actionList } from "./device-actions.ts";
import { commands } from "./device-protocol.ts";
import { workspaceParameters, type WorkspaceTool } from "./sandbox-tools.ts";

const uuid = commands.device_read.properties.deviceId;
const id = Type.Union([Type.Literal("cloud"), uuid]);
const optionalTarget = Type.Optional(id);
const closed = { additionalProperties: false };
const endpoint = Type.Object({ environment_id: id, path: Type.String({ minLength: 1, maxLength: 4096 }) }, closed);
const working = {
    bash: Type.Object(
        {
            ...workspaceParameters.bash.properties,
            access: Type.Optional(Type.Union([Type.Literal("read"), Type.Literal("write")])),
            environment_id: optionalTarget,
        },
        closed,
    ),
    read: Type.Object({ ...workspaceParameters.read.properties, environment_id: optionalTarget }, closed),
    edit: Type.Object({ ...workspaceParameters.edit.properties, environment_id: optionalTarget }, closed),
    write: Type.Object({ ...workspaceParameters.write.properties, environment_id: optionalTarget }, closed),
};

export const environmentParameters = {
    ...working,
    transfer_file: Type.Object({ source: endpoint, destination: endpoint }, closed),
};
export const selectParameters = Type.Object({ ids: Type.Array(id, { maxItems: 65, uniqueItems: true }) }, closed);

// A device's name is display text. Only the originally selected export and grant can take a new call.
const binding = Type.Object(
    {
        deviceId: uuid,
        connectionId: uuid,
        revision: uuid,
        actions: Type.Optional(actionList),
        deferred: Type.Optional(Type.Literal(true)),
    },
    closed,
);
const selection = Type.Object(
    {
        turnId: uuid,
        ids: selectParameters.properties.ids,
        devices: Type.Array(binding, { maxItems: 64 }),
    },
    closed,
);
export type Selection = Static<typeof selection>;
export type SessionExtension = Extension & {
    prepareSelection?: (choice: Selection) => Promise<void>;
    forSelection?: (choice: Selection) => Extension;
    invalidateDevice?: (id: string, retired: string) => void;
};
export const EnvironmentDoc = defineDoc<Selection>({
    kind: "pma.environments",
    scope: "conversation",
    history: "latest",
    fork: "initial",
    version: 1,
    initial: () => ({ turnId: "", ids: [], devices: [] }),
    checkpointWhen: () => true,
});

export async function selected(reader: Pick<HookApi, "snapshot">, turnId: string, ctx: Context): Promise<Selection> {
    const saved = await reader.snapshot(EnvironmentDoc, ROOT_CONVERSATION_ID, ctx);
    if (saved?.turnId === turnId) return saved;
    return { turnId, ids: ["cloud"], devices: [] };
}

export function selectionHandlers(prepare: (choice: Selection) => Promise<void>) {
    const applySelection = defineTask<Selection, { phase: "apply" }, AfterToolsDecision>({
        name: "pma.select-environments",
        version: 1,
        initial: () => ({ phase: "apply" }),
        phases: {
            async apply(task, runtime, ctx) {
                // A new owner can resume here after the selection result but before the document commit.
                await prepare(task.input);
                return runtime.commit(async (tx) => {
                    Object.assign(await tx.doc(EnvironmentDoc, runtime.conversationId), task.input);
                    // Search loads names into pi.agent. Drop only device discoveries on explicit reselection.
                    const tools = (await tx.doc(AgentDoc, runtime.conversationId)).modelTools;
                    if (tools && !Array.isArray(tools) && tools.add)
                        tools.add = tools.add.filter((name) => !name.startsWith("dev__"));
                    return { status: "terminal", outcome: { status: "completed", result: {} } };
                }, ctx);
            },
        },
        abort: (_task, runtime, ctx) => runtime.commit(() => ({ status: "terminal", outcome: { status: "aborted" } }), ctx),
    });

    // The committed result is also available when a replacement Worker finishes the batch.
    const selectionBoundary = hook(GenerationTask, {
        async afterTools(_assistant, ids, api, ctx) {
            if (ids.length !== 1 || api.conversationId !== ROOT_CONVERSATION_ID) return;
            const live = await api.snapshot(LiveDoc, api.conversationId, ctx);
            if (live?.tools?.[0]?.name !== "select_environments") return;
            const reply = (await api.entry(ids[0], ctx))?.model?.[0];
            if (
                reply?.role !== "toolResult" ||
                reply.toolName !== "select_environments" ||
                reply.isError ||
                !Value.Check(selection, reply.details)
            )
                return;
            return { tasks: [hookTask(applySelection, reply.details)] };
        },
    });
    return { applySelection, selectionBoundary };
}

export type Dispatch =
    | { kind: "cloud"; name: WorkspaceTool; args: Record<string, unknown> }
    | { kind: "device"; name: keyof typeof commands; input: Record<string, unknown> };
export function actionName(deviceId: string, name: string) {
    if (name.length <= 25 && !name.includes("."))
        return "dev__" + deviceId.replaceAll("-", "") + "__" + name;
    // Keep a searchable prefix without aliasing long, punctuated or otherwise similar service names.
    const suffix = createHash("sha256").update(JSON.stringify([deviceId, name])).digest("base64url").slice(0, 22);
    return "dev__" + suffix + "__" + name.slice(0, 35).replaceAll(".", "_");
}

export function computerIds(choice: Selection) {
    const instruments = new Set(choice.devices.filter((d) => d.deferred || d.actions?.length).map((d) => d.deviceId));
    return choice.ids.filter((id) => !instruments.has(id));
}

function relative(path: string) {
    return path.startsWith("/device/") ? path.slice("/device/".length) : path;
}

function copy(input: Static<typeof environmentParameters.transfer_file>, choice: Selection): Dispatch {
    const { source, destination } = input;
    const from = source.environment_id,
        to = destination.environment_id;
    const computers = computerIds(choice);
    if (from === to || !computers.includes(from) || !computers.includes(to))
        throw Error("Choose two different selected environments before transferring.");
    if (from === "cloud" || to === "cloud") {
        const [local, workspace] = from === "cloud" ? [destination, source] : [source, destination];
        return {
            kind: "device",
            name: from === "cloud" ? "device_download" : "device_upload",
            input: {
                deviceId: local.environment_id,
                path: relative(local.path),
                workspacePath: workspace.path,
            },
        };
    }
    return {
        kind: "device",
        name: "device_copy",
        input: {
            deviceId: from,
            path: relative(source.path),
            destinationId: to,
            destinationPath: relative(destination.path),
        },
    };
}

export function resolveAction(name: string, args: Record<string, unknown>, choice: Selection): Dispatch {
    if (name === "transfer_file") {
        if (!Value.Check(environmentParameters.transfer_file, args)) throw Error("Specify both endpoints.");
        return copy(args, choice);
    }
    if (!Object.hasOwn(working, name)) {
        for (const { deviceId, actions } of choice.devices) {
            const item = actions?.find((a) => actionName(deviceId, a.name) === name);
            if (item)
                return { kind: "device", name: "device_invoke", input: { deviceId, tool: item.name, arguments: args } };
        }
        throw Error("Unknown environment operation.");
    }
    const computers = computerIds(choice);
    const { environment_id, access, ...rest } = args;
    const target = environment_id ?? (computers.length === 1 ? computers[0] : undefined);
    if (!target)
        throw Error(
            computers.length
                ? "Multiple targets selected. Specify environment_id."
                : "Select a working environment first.",
        );
    if (typeof target !== "string" || !computers.includes(target))
        throw Error("Target not selected. Use select_environments first.");
    if (target === "cloud") {
        if (access !== undefined)
            throw Error("The access parameter applies only to device Bash. Cloud Bash has no read-only mode.");
        return { kind: "cloud", name: name as WorkspaceTool, args: rest };
    }
    if (name === "bash") {
        if (rest.timeout !== undefined) throw Error("Device commands have a fixed time limit. Omit timeout.");
        const simple = access !== "write" && (rest.command === "pwd" || rest.command === "ls -la");
        return simple
            ? { kind: "device", name: "device_bash", input: { deviceId: target, command: rest.command } }
            : {
                  kind: "device",
                  name: "device_exec",
                  input: { deviceId: target, command: rest.command, access: access ?? "read" },
              };
    }
    if (typeof rest.path !== "string" || rest.limit !== undefined || rest.offset !== undefined)
        throw Error("Device reads require a file path without pagination.");
    return {
        kind: "device",
        name: ("device_" + name) as "device_read" | "device_write" | "device_edit",
        input: { deviceId: target, ...rest, path: relative(rest.path) },
    };
}
