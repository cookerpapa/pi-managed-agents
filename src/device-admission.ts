import type { Pool } from "pg";
import { policy, type DeviceRequest, type Mode } from "./device-protocol.ts";
import type { ReplyAddress } from "./tool-replies.ts";

const windowMs = 60_000;

// The original connection dies with this gateway. Keep both keys until every
// possible copy of the immutable request has expired, even after an inline reply.
export function deviceSubmissions() {
    let now = 0;
    let sweep = 0;
    const spent = new Map<string, number>();
    return ({ sessionId, taskId, id, deadline }: ReplyAddress) => {
        now = Math.max(now, Date.now());
        if (now >= sweep) {
            sweep = now + 1000;
            for (const [key, until] of spent) {
                if (until > now) break;
                spent.delete(key);
            }
        }
        const task = sessionId + "/" + taskId;
        if (spent.has(id) || spent.has(task)) return "unconfirmed";
        if (!deadline || deadline <= now || deadline > now + windowMs) return "expired";
        spent.set(id, now + windowMs);
        spent.set(task, now + windowMs);
    };
}

type Decision = "allowed" | "unconfirmed" | "fenced" | "stopped" | "conflict" | "expired" | "unavailable";
type Access = { decision: Decision; mode: Mode; writable: boolean; development: boolean; actions: boolean };

// One fresh primary snapshot. Only the issuing lease can act before its Pi memo is projected.
export async function admitDevice(pool: Pool, request: DeviceRequest, action: string): Promise<Decision> {
    const { address, leaseId, epoch, command: { arguments: { guard } } } = request;
    if (address.epoch !== epoch) return "conflict";
    const { rows: [gate] } = await pool.query<Access>({
        name: "pma-device-command",
        text: `
            SELECT v.mode, v.writable, v.development, v.actions<>'[]'::jsonb AS actions,
              CASE WHEN pg_is_in_recovery() OR f.session_id IS NULL OR t.id IS NULL OR t.lease_until<=clock_timestamp()
                       THEN 'fenced'
                   WHEN t.stop_requested OR pma_platform.workspace_choice(s) IS DISTINCT FROM t.workspace_snapshot
                       THEN 'stopped'
                   WHEN v.device_id IS NULL OR NOT s.environment_selection THEN 'unavailable'
                   WHEN r.kind<>'"pi.tool"' OR (m.memo IS NOT NULL AND NOT (m.memo @> jsonb_build_object(
                       'id',$3::uuid,'epoch',$4::bigint::text,'commandHash',$6::text,
                       'deadline',(extract(epoch FROM $5::timestamptz)*1000)::bigint))) THEN 'conflict'
                   WHEN r.status='terminal' OR EXISTS (SELECT FROM pma_platform.tool_operations o
                       WHERE o.session_id=$1 AND (o.task_id=$2 OR o.operation_id=$3)) THEN 'unconfirmed'
                   WHEN least($5,$12::timestamptz)<=clock_timestamp() THEN 'expired'
                   ELSE 'allowed' END AS decision
            FROM (SELECT $1::uuid AS session_id) q
            LEFT JOIN pma_platform.session_fencing f ON f.session_id=q.session_id AND f.epoch=$4
                AND NOT f.epoch_reserved AND f.retired_at IS NULL
            LEFT JOIN pma_platform.turns t ON t.session_id=q.session_id AND t.lease_id=$7 AND t.state='running'
            LEFT JOIN pma_platform.sessions s ON s.session_id=q.session_id
            LEFT JOIN pma_platform.device_access v ON v.session_id=q.session_id AND v.device_id=$8
                AND v.connection_id=$9 AND v.gateway_id=$10 AND v.revision=$11
            LEFT JOIN pi_durable.tasks r ON r.session_id=q.session_id AND r.id=$2
            CROSS JOIN LATERAL (SELECT (pma_platform.native_metadata(r.record)#>'{memos,pma.operation}')::jsonb AS memo) m`,
        values: [address.sessionId, address.taskId, address.id, epoch, new Date(address.deadline!), address.commandHash,
            leaseId, guard.deviceId, guard.connectionId, guard.gateway, guard.revision, new Date(guard.deadline)],
    });
    if (gate.decision !== "allowed") return gate.decision;
    if (gate.actions !== (action === "invoke") || policy(gate.mode, gate.writable, action, gate.development) !== "allow")
        return "conflict";
    return "allowed";
}

export type DeviceReceipt = {
    sessionId: string;
    revision: string;
    direct?: { address: ReplyAddress; leaseId: string };
};

// A new socket on the same client boot can only return an existing call.
export async function collectDeviceReply(
    pool: Pool, call: DeviceReceipt, deviceId: string, connectionId: string, id: string,
) {
    const op = call.direct?.address;
    const live = op ? await pool.query(
        `SELECT FROM pma_platform.device_access v
        JOIN pma_platform.turns t ON t.session_id=v.session_id AND t.state IN ('running','queued','sleeping')
        JOIN pma_platform.session_fencing f ON f.session_id=v.session_id AND f.retired_at IS NULL
        LEFT JOIN pi_durable.tasks r ON r.session_id=v.session_id AND r.id=$5
        CROSS JOIN LATERAL (SELECT (pma_platform.native_metadata(r.record)#>'{memos,pma.operation}')::jsonb AS memo) m
        WHERE v.session_id=$1 AND v.device_id=$2 AND v.connection_id=$3 AND v.revision=$4
        AND NOT t.stop_requested AND $6::timestamptz>clock_timestamp()
        AND (r.id IS NULL OR (r.kind='"pi.tool"' AND r.status<>'terminal'))
        AND ((m.memo IS NULL AND t.lease_id=$7 AND t.lease_until>clock_timestamp()
              AND f.epoch=$8 AND NOT f.epoch_reserved)
            OR m.memo @> jsonb_build_object('id',$9::uuid,'epoch',$8::bigint::text,'commandHash',$10::text,
                'deadline',(extract(epoch FROM $6)*1000)::bigint))`,
        [call.sessionId, deviceId, connectionId, call.revision, op.taskId, new Date(op.deadline!),
            call.direct!.leaseId, op.epoch, id, op.commandHash],
    ) : await pool.query(
        `
        SELECT FROM pma_platform.device_access v
        JOIN pma_platform.tool_operations o ON o.session_id=v.session_id
        JOIN pma_platform.turns t ON t.session_id=v.session_id AND t.state IN ('running','queued','sleeping')
        WHERE v.session_id=$1 AND v.device_id=$2 AND v.connection_id=$3 AND v.revision=$4
        AND o.operation_id=$5 AND o.state='waiting' AND NOT t.stop_requested
        AND (o.content->>'deadline')::timestamptz>clock_timestamp()`,
        [call.sessionId, deviceId, connectionId, call.revision, id],
    );
    return !!live.rowCount;
}
