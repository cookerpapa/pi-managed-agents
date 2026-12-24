import { childPage, childPageSize } from "./agent-directory.ts";
import { randomUUID } from "node:crypto";
import type { Context } from "@earendil-works/chord/context";
import type { JsonValue } from "@earendil-works/chord/json";
import {
    AgentDoc,
    type ToolExecutionApi,
    type ToolExecutionResult,
    type ToolPark,
} from "@earendil-works/pi-durable";
import type { Pool } from "pg";
import type { Schedule } from "./schedules.ts";
import { afterTime } from "./schedule-time.ts";
import { readPlans } from "./schedule-control.ts";
import { platformResult, type PlatformOperation } from "./platform-command.ts";
import type { TurnClaim } from "./session-leases.ts";
import { commandHash } from "./tool-executor.ts";

type Command =
    | { name: "schedule"; arguments: Record<string, unknown> }
    | { name: "subagent"; arguments: { task: string; context: "fresh" | "branch"; name?: string } }
    | { name: "send_message"; arguments: { target: string; message: string; mode: "steer" | "followUp" } };

type Reply = { text: string; isError: boolean; details?: JsonValue };

export type AgentControl = {
    workspace: TurnClaim["turn"]["workspace"];
    address: string;
    plans(): Promise<Schedule[]>;
    list(options?: { parent?: string; after?: string; limit?: number }): Promise<{
        members: { address: string; state: string }[];
        next?: string;
    }>;
};

export function agentControl(
    pool: Pool,
    lease: TurnClaim,
): AgentControl {
    const { sessionId, epoch, leaseId } = lease;
    return {
        workspace: lease.turn.workspace,
        address: lease.agentPath,
        plans: () => readPlans(pool, lease),
        async list({ parent, after = "", limit = childPageSize } = {}) {
            if (!Number.isSafeInteger(limit) || limit < 1 || limit > childPageSize ||
                (parent !== undefined && !parent.trim()) || !storable([parent ?? "", after]))
                throw Error("Invalid agent directory request");
            const { rows } = await pool.query<{ base: string; name: string | null; state: string }>(
                `WITH origin AS MATERIALIZED (
                    SELECT s.tenant_id,s.assigned_user_id,CASE WHEN $4::text IS NULL THEN s.session_id
                        ELSE pma_platform.agent_target(s.session_id,$4) END AS target
                    FROM pma_platform.sessions s
                    JOIN pma_platform.turns t USING(session_id)
                    JOIN pma_platform.session_fencing f USING(session_id)
                    WHERE s.session_id=$1 AND t.state='running' AND t.lease_id=$2 AND t.lease_until>clock_timestamp()
                        AND NOT t.stop_requested AND f.epoch=$3 AND NOT f.epoch_reserved AND pma_platform.available(s)
                ), directory AS MATERIALIZED (
                    SELECT s.session_id,s.tenant_id,s.assigned_user_id,pma_platform.agent_path(s.session_id) AS base,
                        $5::text AS after_name,$6::int AS page_size
                    FROM origin o JOIN pma_platform.sessions s ON s.session_id=o.target
                    WHERE (s.tenant_id,s.assigned_user_id) IS NOT DISTINCT FROM (o.tenant_id,o.assigned_user_id)
                )
                SELECT p.base,m.name,coalesce(t.state,CASE WHEN m.auto_wake_paused THEN 'paused' ELSE 'idle' END) AS state
                FROM directory p LEFT JOIN LATERAL (${childPage}) m ON true
                LEFT JOIN pma_platform.turns t ON t.session_id=m.child_session_id AND t.state IN ('queued','running','sleeping')
                ORDER BY m.name`,
                [sessionId, leaseId, epoch, parent?.trim(), after, limit],
            );
            if (!rows.length) throw Error("Agent directory unavailable");
            const prefix = rows[0].base === "main" ? "/" : rows[0].base + "/";
            return {
                members: rows.slice(0, limit).flatMap(m => m.name ? [{ address: prefix + m.name, state: m.state }] : []),
                ...(rows.length > limit && { next: rows[limit - 1].name! }),
            };
        },
    };
}

// Reject text PostgreSQL jsonb cannot represent before publishing a durable command.
function storable(value: unknown): boolean {
    if (typeof value === "string") return !/[\u0000\uD800-\uDFFF]/u.test(value);
    return !value || typeof value !== "object" ||
        Object.entries(value).every(([key, item]) => storable(key) && storable(item));
}

export async function executeAgentTool(
    control: AgentControl,
    api: ToolExecutionApi,
    context: Context,
    command: Command,
    branch?: { cut: number; cutSeq: number },
): Promise<ToolExecutionResult | ToolPark> {
    let op = await api.memo<PlatformOperation>("pma.operation", context);
    if (!op) {
        const child = command.name === "subagent";
        const agent = child && !branch ? await api.snapshot(AgentDoc, api.conversationId, context) : undefined;
        const intent: PlatformOperation = {
            id: randomUUID(),
            kind: "platform",
            arguments: command.arguments as Record<string, JsonValue>,
            commandHash: commandHash(command),
            tool: command.name,
            ...(command.name === "schedule"
                ? command.arguments.after !== undefined && {
                      fireAt: afterTime(command.arguments.after, api.now()),
                  }
                : { messageId: randomUUID() }),
            ...(child && { childId: randomUUID(), workspace: control.workspace }),
            ...branch,
            ...(agent && { agent }),
        };
        if (!storable(intent)) return {
            output: [{ type: "text", text: "Platform commands require valid Unicode text without NUL characters." }],
            isError: true,
        };
        op = await api.memo<PlatformOperation>("pma.operation", intent, context);
    }
    if (op.tool !== command.name || op.commandHash !== commandHash(command)) throw Error("Agent tool arguments changed on retry");
    const received = await api.readSignal(platformResult, op.id, context);
    if (received?.kind !== "value") return { kind: "sleep", signals: [platformResult.key(op.id)] };
    const result = JSON.parse(received.value) as Reply;
    return {
        output: [{ type: "text", text: result.text }],
        isError: result.isError,
        ...(result.details !== undefined && { details: result.details }),
    };
}
