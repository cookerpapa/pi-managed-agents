import type { Pool } from "pg";
import { childPage, childPageSize } from "./agent-directory.ts";
import { inTransaction } from "./postgres.ts";
import { ControlError, sessionList, uuid } from "./tenant-control.ts";

type Actor = { tenantId: string; userId: string };
type Branch = { id: string; after?: string };

function branches(value: unknown) {
    if (value === undefined) return [];
    if (!Array.isArray(value) || value.length > 128) throw new ControlError(400);
    return value.map((branch: Branch) => {
        const id = uuid(branch?.id);
        const after = branch.after ?? "";
        if (typeof after !== "string" || after.includes("\0") || [...after].length > 128)
            throw new ControlError(400);
        return { id, after };
    });
}

export function sessionDirectory(pool: Pool, actor: Actor, request: Record<string, unknown>) {
    return inTransaction(pool, "snapshot", async db => {
        const owner = [actor.tenantId, actor.userId];
        const allowed = await db.query(`SELECT FROM pma_platform.tenant_members
            WHERE tenant_id=$1 AND user_id=$2 AND disabled_at IS NULL`, owner);
        if (!allowed.rowCount) throw new ControlError(404);
        const pages = branches(request.branches);
        const ids = request.ids ?? [];
        if (!Array.isArray(ids) || ids.length > 128) throw new ControlError(400);
        const visible = new Set<string>(ids.map(uuid));
        const next: Record<string, string> = {};
        if (request.focus !== undefined) {
            const { rows } = await db.query<{ id: string }>(`
                WITH RECURSIVE path(id) AS (
                    SELECT session_id FROM pma_platform.sessions
                     WHERE tenant_id=$1 AND assigned_user_id=$2 AND session_id=$3
                    UNION ALL
                    SELECT a.parent_session_id FROM path
                    JOIN pma_platform.agent_links a ON a.child_session_id=path.id
                ) SELECT id FROM path`, [...owner, uuid(request.focus)]);
            for (const row of rows) visible.add(row.id);
        }
        if (pages.length) {
            const { rows } = await db.query<{ parent: string; id: string; name: string }>(`
                WITH parents AS MATERIALIZED (
                    SELECT s.session_id, s.tenant_id, s.assigned_user_id, page.after AS after_name, $5::int AS page_size
                    FROM unnest($3::uuid[],$4::text[]) page(id, after)
                    JOIN pma_platform.sessions s ON s.session_id=page.id
                    WHERE s.tenant_id=$1 AND s.assigned_user_id=$2
                )
                SELECT p.session_id AS parent,m.child_session_id AS id,m.name
                FROM parents p CROSS JOIN LATERAL (${childPage}) m
                ORDER BY p.session_id,m.name`, [...owner, pages.map(p => p.id), pages.map(p => p.after), childPageSize]);
            let count = 0;
            for (const [i, row] of rows.entries()) {
                if (row.parent !== rows[i-1]?.parent) count = 0;
                if (++count <= childPageSize) visible.add(row.id);
                else next[row.parent] = rows[i-1].name;
            }
        }
        let more: string | undefined;
        if (request.query !== undefined) {
            const text = request.query;
            if (typeof text !== "string" || !text.trim() || text.includes("\0") || text.length > 512)
                throw new ControlError(400);
            const { rows } = await db.query<{ id: string }>(`
                SELECT s.session_id AS id FROM pma_platform.sessions s
                JOIN pma_platform.agent_links a ON s.session_id=a.child_session_id
                WHERE s.tenant_id=$1 AND s.assigned_user_id=$2 AND ($4::uuid IS NULL OR s.session_id>$4)
                  AND (strpos(lower(s.display_title),lower($3))>0 OR strpos(lower(pma_platform.agent_path(s.session_id)),lower($3))>0)
                ORDER BY s.session_id LIMIT $5`, [...owner,text,request.after === undefined ? null : uuid(request.after),childPageSize+1]);
            for (const row of rows.slice(0,childPageSize)) visible.add(row.id);
            if (rows.length > childPageSize) more = rows[childPageSize-1].id;
        }
        const members = await sessionList(db, actor, undefined, { ids: [...visible], roots: request.roots === true });
        return { members, next, more };
    });
}
