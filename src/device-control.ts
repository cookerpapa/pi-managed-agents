import { randomBytes } from "node:crypto";
import type { Pool, PoolClient } from "pg";
import { ControlError, uuid } from "./control-error.ts";
import { connected, keyHash, type DeviceNetwork } from "./device-protocol.ts";
import { inTransaction } from "./postgres.ts";

type Actor = { tenantId: string; userId: string };
type Family = {
    rootSessionId: string;
    workspaceId: string;
    workspaceName: string;
    personal: boolean;
    environmentSelection: boolean;
};
type Device = {
    id: string;
    name: string;
    writable: boolean;
    development: boolean;
    hostMcp: boolean;
    actions: { name: string; description: string }[];
    mode: string | null;
    revision: string | null;
    pairing: boolean;
    gateway: string | null;
    connectionId: string | null;
    crossWorkspace: boolean;
    grantedWorkspaceName: string | null;
};

async function family(db: PoolClient, actor: Actor, session: unknown, lock: boolean) {
    const {
        rows: [root],
    } = await db.query<Family>(
        `
        SELECT r.session_id AS "rootSessionId",r.workspace_id AS "workspaceId",w.name AS "workspaceName",r.personal,
            s.environment_selection AS "environmentSelection"
        FROM pma_platform.sessions s
        LEFT JOIN pma_platform.agent_links a ON a.child_session_id=s.session_id
        JOIN pma_platform.sessions r ON r.session_id=coalesce(a.root_session_id,s.session_id)
        JOIN pma_platform.workspaces w ON w.workspace_id=r.workspace_id
        WHERE s.session_id=$1 AND (s.tenant_id,s.assigned_user_id)=($2,$3)
          AND (r.tenant_id,r.assigned_user_id)=($2,$3)
        ${lock ? "FOR SHARE OF r" : ""}`,
        [uuid(session), actor.tenantId, actor.userId],
    );
    if (!root) throw new ControlError(404);
    return root;
}

const peerValid = `(NOT (o.content ? 'peer') OR EXISTS(
    SELECT FROM pma_platform.device_access peer WHERE peer.session_id=o.session_id
    AND peer.device_id=(o.content#>>'{peer,deviceId}')::uuid
    AND peer.revision=(o.content#>>'{peer,revision}')::uuid
    AND peer.connection_id=(o.content#>>'{peer,connectionId}')::uuid))`;

export async function devices(pool: Pool, network: DeviceNetwork, actor: Actor, input: Record<string, unknown>) {
    const { tenantId, userId } = actor;
    const listing = input.action === "list";
    const data = await inTransaction(pool, listing ? "snapshot" : "write", async (db) => {
        const member = await db.query(
            `SELECT FROM pma_platform.tenant_members WHERE tenant_id=$1 AND user_id=$2
            AND disabled_at IS NULL ${listing ? "" : input.action === "pair" ? "FOR UPDATE" : "FOR SHARE"}`,
            [tenantId, userId],
        );
        if (!member.rowCount) throw new ControlError(403);
        if (listing) {
            const badge = input.approvalsOnly === true;
            const root = input.sessionId ? await family(db, actor, input.sessionId, false) : null;
            const approvals = root
                ? (
                      await db.query(
                          `
                SELECT ${badge ? "1" : `o.operation_id AS id,o.content->>'deviceId' AS "deviceId",o.session_id AS "sessionId",
                    v.host_mcp AS "hostMcp",o.content->>'action' AS action,o.content->>'summary' AS summary,
                    to_timestamp((o.content->>'until')::bigint / 1000.0) AS "expiresAt"`}
                FROM pma_platform.tool_operations o
                JOIN pma_platform.device_access v ON v.session_id=o.session_id AND v.device_id::text=o.content->>'deviceId'
                JOIN pma_platform.turns t ON t.session_id=o.session_id AND t.state IN ('queued','running','sleeping')
                WHERE o.state='waiting' AND o.content->>'kind'='review' AND v.root_session_id=$1 AND NOT t.stop_requested
                    AND o.content->>'revision'=v.revision::text AND o.content->>'connectionId'=v.connection_id::text AND ${peerValid}
                    AND NOT EXISTS(SELECT FROM pi_durable.tasks n WHERE n.session_id=o.session_id AND n.id=o.task_id AND n.status='terminal')
                    AND (o.content->>'until')::bigint>extract(epoch FROM clock_timestamp())*1000
                ${badge ? "" : 'ORDER BY "expiresAt"'} LIMIT 64`,
                          [root.rootSessionId],
                      )
                  ).rows
                : [];
            if (badge) return { approvalCount: approvals.length };
            const { rows } = await db.query<Device>(
                `
                SELECT d.id,d.name,d.connection_id AS "connectionId",d.gateway_id AS gateway,d.writable,d.development,
                    coalesce((SELECT json_agg(json_build_object('name',tool->>'name','description',tool->>'description'))
                        FROM jsonb_array_elements(d.actions) tool),'[]'::json) AS actions,
                    d.host_mcp AS "hostMcp",d.pair_until IS NOT NULL AS pairing,g.mode,g.revision,w.name AS "grantedWorkspaceName",
                    (g.device_id IS NOT NULL AND g.workspace_id IS NULL) AS "crossWorkspace"
                FROM pma_platform.devices d LEFT JOIN pma_platform.device_grants g
                  ON g.device_id=d.id AND g.root_session_id=$3
                LEFT JOIN pma_platform.workspaces w ON w.workspace_id=g.workspace_id
                WHERE d.tenant_id=$1 AND d.user_id=$2 AND (d.pair_until IS NULL OR d.pair_until>clock_timestamp())
                ORDER BY d.name,d.id`,
                [tenantId, userId, root?.rootSessionId],
            );
            return {
                rows,
                approvals,
                rootSessionId: root?.rootSessionId ?? null,
                personal: root?.personal ?? false,
                environmentSelection: root?.environmentSelection ?? false,
                workspaceId: root?.workspaceId ?? null,
                workspaceName: root?.workspaceName ?? null,
            };
        }
        if (input.action === "pair") {
            const name = typeof input.name === "string" ? input.name.trim() : "";
            if (!name || name.length > 64 || /[\u0000-\u001f]/.test(name)) throw new ControlError(400);
            const token = randomBytes(32).toString("base64url");
            await db.query(
                `DELETE FROM pma_platform.devices WHERE tenant_id=$1 AND user_id=$2
                AND pair_until<=clock_timestamp()`,
                [tenantId, userId],
            );
            const {
                rows: [device],
            } = await db.query<{ id: string; expiresAt: Date }>(
                `
                INSERT INTO pma_platform.devices(tenant_id,user_id,name,credential_hash,pair_until)
                SELECT $1,$2,$3,$4,clock_timestamp()+interval '5 minutes'
                WHERE (SELECT count(*) FROM pma_platform.devices WHERE tenant_id=$1 AND user_id=$2)<64
                RETURNING id,pair_until AS "expiresAt"`,
                [tenantId, userId, name, keyHash(token)],
            );
            if (!device) throw new ControlError(409);
            return { ...device, token };
        }
        const id = uuid(input.id);
        if (input.action === "decide") {
            if (typeof input.allow !== "boolean") throw new ControlError(400);
            const {
                rows: [op],
            } = await db.query(
                `SELECT o.session_id FROM pma_platform.tool_operations o
                JOIN pma_platform.sessions s USING(session_id)
                WHERE o.operation_id=$1 AND s.tenant_id=$2 AND s.assigned_user_id=$3
                AND o.content->>'kind'='review'`,
                [id, tenantId, userId],
            );
            if (!op) throw new ControlError(404);
            await db.query("SELECT FROM pma_platform.session_fencing WHERE session_id=$1 FOR UPDATE", [op.session_id]);
            await db.query(
                "SELECT FROM pma_platform.turns WHERE session_id=$1 AND state IN ('queued','running','sleeping') FOR UPDATE",
                [op.session_id],
            );
            const change = await db.query(
                `UPDATE pma_platform.tool_operations o SET state='completed',
                content=o.content||jsonb_build_object('result',$3::boolean)
                FROM pma_platform.device_access v,pma_platform.turns t
                WHERE o.session_id=$1 AND o.operation_id=$2 AND o.state='waiting' AND o.content->>'kind'='review'
                AND o.session_id=t.session_id AND t.state IN ('queued','running','sleeping') AND NOT t.stop_requested
                AND v.session_id=o.session_id AND v.device_id::text=o.content->>'deviceId'
                AND (NOT $3::boolean OR v.host_mcp=$4)
                AND v.revision::text=o.content->>'revision' AND v.connection_id::text=o.content->>'connectionId' AND ${peerValid}
                AND (o.content->>'until')::bigint>extract(epoch FROM clock_timestamp())*1000
                AND NOT EXISTS(SELECT FROM pi_durable.tasks n WHERE n.session_id=o.session_id AND n.id=o.task_id AND n.status='terminal')
                RETURNING pg_notify('pma_turn_ready',json_build_array(json_build_array(o.session_id,'reply'))::text),
                    pg_notify('pma_approval_changed',v.root_session_id::text)`,
                [op.session_id, id, input.allow, input.hostMcp === true],
            );
            if (!change.rowCount) throw new ControlError(409);
            return { ok: true };
        }
        if (input.action === "remove") {
            if (
                !(
                    await db.query("DELETE FROM pma_platform.devices WHERE id=$1 AND tenant_id=$2 AND user_id=$3", [
                        id,
                        tenantId,
                        userId,
                    ])
                ).rowCount
            )
                throw new ControlError(404);
            return { ok: true };
        }
        if (input.action !== "grant" && input.action !== "ungrant") throw new ControlError(400);
        const root = await family(db, actor, input.sessionId, true);
        const owned = await db.query<{ host_mcp: boolean }>(
            `SELECT host_mcp FROM pma_platform.devices WHERE id=$1 AND tenant_id=$2 AND user_id=$3
            AND pair_until IS NULL FOR UPDATE`,
            [id, tenantId, userId],
        );
        if (!owned.rowCount) throw new ControlError(404);
        const rev = input.revision == null ? null : uuid(input.revision);
        if (input.action === "ungrant") {
            if (
                !(
                    await db.query(
                        `DELETE FROM pma_platform.device_grants
                WHERE root_session_id=$1 AND device_id=$2 AND revision=$3`,
                        [root.rootSessionId, id, rev],
                    )
                ).rowCount
            )
                throw new ControlError(409);
        } else {
            if (owned.rows[0].host_mcp !== (input.hostMcp === true)) throw new ControlError(409);
            const usable = await db.query(
                "SELECT FROM pma_platform.workspaces WHERE workspace_id=$1 AND deleted_at IS NULL FOR SHARE",
                [root.workspaceId],
            );
            if (!usable.rowCount || root.workspaceId !== input.workspaceId) throw new ControlError(409);
            const mode = input.mode ?? (root.personal ? "full" : "read");
            if (
                typeof mode !== "string" ||
                !["read", "full", "auto", "ask"].includes(mode) ||
                typeof input.crossWorkspace !== "boolean"
            )
                throw new ControlError(400);
            const result = await db.query(
                rev
                    ? `
                UPDATE pma_platform.device_grants SET mode=$3,workspace_id=$4,revision=gen_random_uuid()
                WHERE root_session_id=$1 AND device_id=$2 AND revision=$5`
                    : `
                INSERT INTO pma_platform.device_grants(root_session_id,device_id,mode,workspace_id)
                VALUES ($1,$2,$3,$4) ON CONFLICT DO NOTHING`,
                [root.rootSessionId, id, mode, input.crossWorkspace ? null : root.workspaceId, ...(rev ? [rev] : [])],
            );
            if (!result.rowCount) throw new ControlError(409);
        }
        await db.query("SELECT pg_notify('pma_approval_changed',$1)", [root.rootSessionId]);
        return { ok: true };
    });
    if (!("rows" in data) || !data.rows) return data;
    const { rows, ...rest } = data;
    const live = await connected(network, rows);
    return {
        ...rest,
        devices: rows.map(({ gateway, connectionId, pairing, ...device }) => ({
            ...device,
            status: pairing ? "pairing" : live.has(connectionId!) ? "online" : "offline",
        })),
    };
}
