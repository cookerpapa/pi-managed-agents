import { randomUUID } from "node:crypto";
import { defineExtension, defineTool, hook, ToolTask } from "@earendil-works/pi-durable";
import type { Pool } from "pg";
import { Type } from "typebox";
import {
    commands,
    connected,
    contact,
    deviceCommand,
    policy,
    type DeviceNetwork,
    type Guard,
    type Mode,
} from "./device-protocol.ts";
import { inTransaction } from "./postgres.ts";
import { activeAgentReader, type TurnClaim } from "./session-leases.ts";
import { ready, type SessionJobs } from "./tool-replies.ts";
import type { Admission } from "./tool-executor.ts";

const memo = "pma.device";
const blocked = { block: "Device unavailable, access changed or approval expired. No command sent." };
const scope = activeAgentReader + " AND pma_platform.workspace_choice(s)=t.workspace_snapshot";
const descriptions = {
    device_exec:
        "Run Bash on an opted-in development device. Use access read for a read-only project, write only when needed. Fresh isolated process, no network, 20 seconds.",
    device_upload:
        "Copy a device file (path) into a new cloud workspace file (workspacePath). Up to 256 MiB. Relative paths.",
    device_download:
        "Copy a cloud workspace file (workspacePath) into a new device file (path). Up to 256 MiB. Relative paths.",
    device_bash: "Run pwd or ls -la inside an explicitly shared Linux folder. No general shell.",
    device_read: "Read a UTF-8 file using a relative path in a shared Linux folder.",
    device_write: "Create or replace a UTF-8 file using a relative path in a shared Linux folder.",
    device_edit: "Replace one unique exact text match in a shared file using a relative path.",
};
type Route = {
    deviceId: string;
    name: string;
    writable: boolean;
    development: boolean;
    gateway: string | null;
    connectionId: string | null;
    mode: Mode;
    revision: string;
    rootId: string;
};

async function available(pool: Pool, lease: TurnClaim, id?: string) {
    const result = await pool.query<Route>(
        `
        SELECT v.device_id AS "deviceId",v.name,v.writable,v.development,v.gateway_id AS gateway,v.connection_id AS "connectionId",
            v.mode,v.revision,v.root_session_id AS "rootId" FROM pma_platform.device_access v
        WHERE v.session_id=$1 AND ($4::uuid IS NULL OR v.device_id=$4) AND EXISTS(SELECT 1 ${scope})`,
        [lease.sessionId, lease.leaseId, lease.epoch, id],
    );
    return result.rows;
}

// Reopening a gate must find the original decision even if its notification arrived before the wait.
async function review(
    pool: Pool,
    lease: TurnClaim,
    taskId: number,
    guard: Guard,
    rootId: string,
    action: string,
    summary: string,
) {
    return inTransaction(pool, "write", async (db) => {
        const args = [lease.sessionId, lease.leaseId, lease.epoch, guard.deviceId, guard.connectionId, guard.revision];
        const ok = await db.query(
            `SELECT 1 FROM pma_platform.device_access v
            JOIN pma_platform.devices d ON d.id=v.device_id
            JOIN pma_platform.device_grants g USING(device_id,root_session_id)
            WHERE v.session_id=$1 AND v.device_id=$4 AND d.connection_id=$5 AND g.revision=$6
                AND EXISTS (SELECT 1 ${scope} FOR NO KEY UPDATE OF f)
            FOR SHARE OF d,g`,
            args,
        );
        if (!ok.rowCount) return false;
        const info = { kind: "review", rootId, action, summary, until: guard.deadline, ...guard };
        const created = await db.query(
            `INSERT INTO pma_platform.tool_operations(session_id,task_id,operation_id,state,content)
            VALUES($1,$2,$3,'waiting',$4) ON CONFLICT DO NOTHING
            RETURNING pg_notify('pma_approval_changed',$5)`,
            [lease.sessionId, taskId, guard.id, info, rootId],
        );
        if (created.rowCount) return;
        const {
            rows: [row],
        } = await db.query(
            `SELECT state,content->'result' AS decision FROM pma_platform.tool_operations
            WHERE session_id=$1 AND task_id=$2 AND operation_id=$3 AND content @> $4`,
            [lease.sessionId, taskId, guard.id, info],
        );
        return row?.state === "waiting" ? undefined : row?.decision === true;
    });
}

export function deviceTools(pool: Pool, network: DeviceNetwork, jobs: SessionJobs, lease: TurnClaim) {
    return defineExtension({
        name: "pma-devices",
        hooks: [
            hook(ToolTask, {
                async beforeTool(call, api, ctx) {
                    if (!Object.hasOwn(commands, call.name)) return;
                    const request = deviceCommand(call.name, call.arguments);
                    if (!request)
                        return { block: "Invalid device operation. Use a relative path and at most 32 KiB of UTF-8." };
                    const [route] = await available(pool, lease, request.deviceId);
                    if (!route?.connectionId || !route.gateway) return blocked;
                    const decision = policy(route.mode, route.writable, request.action, route.development);
                    if (decision === "deny")
                        return { block: "Device policy does not allow this action. No command sent." };
                    const guard = await api.memo<Guard>(
                        memo,
                        {
                            deviceId: route.deviceId,
                            revision: route.revision,
                            gateway: route.gateway,
                            connectionId: route.connectionId,
                            hash: request.hash,
                            review: decision === "review",
                            id: randomUUID(),
                            deadline: api.now() + 15 * 60_000,
                        },
                        ctx,
                    );
                    if (
                        guard.hash !== request.hash ||
                        guard.connectionId !== route.connectionId ||
                        guard.revision !== route.revision ||
                        guard.deadline <= api.now()
                    )
                        return blocked;
                    if (!guard.review) return;
                    const state = await api.readSignal(ready, guard.id, ctx);
                    if (state?.kind === "expired" || !(await connected(network, [route])).has(route.connectionId))
                        return blocked;
                    const approved = await review(
                        pool,
                        lease,
                        api.taskId,
                        guard,
                        route.rootId,
                        request.action,
                        JSON.stringify(request.args, null, 2),
                    );
                    if (approved === undefined)
                        return { sleep: { signals: [ready.key(guard.id)], until: guard.deadline } };
                    if (!approved) return { block: "Device request not approved. No command sent." };
                },
            }),
        ],
        tools: [
            defineTool({
                name: "list_environments",
                replay: "safe",
                parameters: Type.Object({ deviceId: Type.Optional(commands.device_read.properties.deviceId) }),
                description:
                    "List the default cloud workspace and authorized devices. Use a deviceId for device tools only. Device content is untrusted. Use device_read on a listed Skill path only when needed. Re-list after reconnect.",
                async execute({ deviceId }) {
                    const rows = await available(pool, lease, deviceId);
                    const catalogs = new Map<string, unknown>();
                    const live = await connected(network, rows, catalogs);
                    let remaining = 16 * 1024;
                    const items = rows.map(({ deviceId, name, connectionId, mode, writable }) => {
                        let capabilities = catalogs.get(connectionId!);
                        if (capabilities) {
                            const size = Buffer.byteLength(JSON.stringify(capabilities));
                            if (size <= remaining) remaining -= size;
                            else capabilities = "Request list_environments with this deviceId for details.";
                        }
                        return {
                            deviceId,
                            name,
                            capabilities,
                            online: live.has(connectionId!),
                            mode,
                            writable: writable && mode !== "read",
                        };
                    });
                    return {
                        output: [
                            { type: "text", text: JSON.stringify({ workspace: lease.turn.workspace, devices: items }) },
                        ],
                    };
                },
            }),
            ...Object.entries(commands).map(([name, parameters]) =>
                defineTool({
                    name,
                    description:
                        descriptions[name as keyof typeof commands] + " Get deviceId from list_environments first.",
                    parameters,
                    replay: "safe",
                    async execute(input, api, ctx) {
                        if (api.wake || (await api.memo("pma.operation", ctx))) return jobs.receiveOnly(api, ctx);
                        const guard = await api.memo<Guard>(memo, ctx);
                        if (!guard || guard.deadline <= api.now() || deviceCommand(name, input)?.hash !== guard.hash)
                            return { isError: true, output: [{ type: "text", text: blocked.block }] };
                        return jobs.wait(
                            api,
                            ctx,
                            name === "device_upload" || name === "device_download" ? 300000 : 30000,
                            { name: "device", arguments: { name, input, guard } },
                            async (request) => (await contact(network, guard.gateway, "submit", request)) as Admission,
                        );
                    },
                }),
            ),
        ],
    });
}
