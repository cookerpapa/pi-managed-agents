import { defineExtension, defineTool } from "@earendil-works/pi-durable";
import type { Pool } from "pg";
import { Type } from "typebox";
import type { TurnClaim } from "../../src/session-leases.ts";
import { ToolExecutor } from "../../src/tool-executor.ts";
import { ToolReplies, type SessionJobs } from "../../src/tool-replies.ts";
import { workspaceAccess } from "../../src/workspace-access.ts";
import { listenDevice, unavailable } from "./link.ts";

type Grant = { tenantId: string; userId: string; workspaceId: string; sessionId: string };

export async function deviceTrial(pool: Pool, grant: Grant, onError: (error: unknown) => void) {
    const link = await listenDevice();
    const replies = new ToolReplies(pool);
    const deliveries = new Set<Promise<void>>();
    const name = "device_inspect";
    const executor = new ToolExecutor(pool, async ({ address, command, workspace }) => {
        const deliver = async () => {
            const { action, connectionId, deviceId } = command.arguments;
            const actor = await workspaceAccess(pool, { job: address }).catch(() => undefined);
            const peer = link.current;
            const permitted = actor?.tenantId === grant.tenantId && actor.userId === grant.userId &&
                actor.workspaceId === grant.workspaceId && workspace?.workspaceId === grant.workspaceId &&
                address.sessionId === grant.sessionId && command.name === name && deviceId === link.deviceId;
            const result = permitted && peer && connectionId === peer.id && (action === "pwd" || action === "read")
                ? await peer.send(address.id, action, address.deadline!)
                : unavailable;
            await replies.accept(address, result);
        };
        const job = deliver().catch(onError);
        deliveries.add(job);
        void job.finally(() => deliveries.delete(job));
    });

    function extensions(jobs: SessionJobs, claim: TurnClaim) {
        const allowed = claim.sessionId === grant.sessionId && claim.managed?.tenant_id === grant.tenantId &&
            claim.managed.assigned_user_id === grant.userId && claim.turn.workspace?.workspaceId === grant.workspaceId;
        return [defineExtension({ name: "trial-device", tools: !allowed ? [] : [
            defineTool({
                name: "list_environments", description: "List the default workspace and authorized test device.",
                parameters: Type.Object({}), replay: "safe",
                async execute() {
                    const environments = [{ id: grant.workspaceId, type: "workspace", default: true },
                        ...(link.revoked ? [] : [{ id: link.deviceId, type: "debian", online: !!link.current }])];
                    return { output: [{ type: "text", text: JSON.stringify(environments) }] };
                },
            }),
            defineTool({
                name, replay: "safe",
                description: "Inspect a connected Debian device. Print the isolated working directory or read its shared report.",
                parameters: Type.Object({
                    deviceId: Type.String(),
                    action: Type.Union([Type.Literal("pwd"), Type.Literal("read")]),
                }, { additionalProperties: false }),
                async execute({ deviceId, action }, api, context) {
                    // A recovered invocation may only consume its original result, even after reconnection.
                    if (api.wake || await api.memo("pma.operation", context)) return jobs.receiveOnly(api, context);
                    const connectionId = link.current?.id;
                    if (!connectionId || deviceId !== link.deviceId) {
                        return { output: [{ type: "text", text: unavailable.text }], isError: true };
                    }
                    return jobs.wait(api, context, 30_000, { name, arguments: { deviceId, action, connectionId } },
                        request => executor.submit(request));
                },
            }),
        ] })];
    }
    return { link, extensions, async close() {
        await link.close();
        await Promise.all(deliveries);
        await replies.close();
    } };
}
