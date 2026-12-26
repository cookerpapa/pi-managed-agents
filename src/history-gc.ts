import type { Pool, PoolClient } from "pg";
import { inTransaction } from "./postgres.ts";

const receiptExpired = `finished_at <= transaction_timestamp() - interval '7 days'`;
const releasedSources = `
    SELECT DISTINCT unnest(gc_sources) AS source FROM pma_platform.history_edits
    WHERE finished_at IS NOT NULL AND cardinality(gc_sources)>0`;

export async function historyGcPlan(pool: Pool) {
    const {
        rows: [plan],
    } = await pool.query<{ sources: number; requests: number }>(`
        SELECT (SELECT count(*)::int FROM (${releasedSources}) candidates) AS sources,
          count(*)::int AS requests FROM pma_platform.history_edits
        WHERE root_session_id=session_id AND ${receiptExpired}
    `);
    return plan;
}

const unreferenced = `NOT EXISTS (SELECT FROM pma_platform.history_links h
    WHERE h.source_session_id=$1 AND h.spans @> t.id)`;

const retiredTables = [
    "pma_platform.user_or_agent_messages",
    "pma_platform.turns",
    "pi_durable.tasks",
    "pi_durable.submissions",
    "pi_durable.document_revisions",
    "pi_durable.documents",
    "pi_durable.conversations",
    "pi_durable.sessions",
];

async function reclaim(db: PoolClient, sessionId: string, retired: boolean, limit: number) {
    let remaining = limit;
    async function remove(table: string, condition = "true", owner = "session_id") {
        if (!remaining) return;
        const result = await db.query(`
            DELETE FROM ${table} WHERE ctid IN (
                SELECT t.ctid FROM ${table} t WHERE t.${owner}=$1 AND ${condition} LIMIT $2
            )`, [sessionId, remaining]);
        remaining -= result.rowCount!;
    }
    await remove("pi_durable.entries", retired ? unreferenced : "conversation_id=1 AND " + unreferenced);
    if (retired) {
        for (const table of retiredTables) await remove(table);
        await remove(
            "pi_durable.record_ids",
            `NOT EXISTS (
            SELECT FROM pi_durable.entries e WHERE e.session_id=$1 AND e.id=t.id)`,
        );
        await remove("pma_platform.agent_links", "true", "root_session_id");
    } else {
        await remove(
            "pi_durable.submissions",
            `conversation_id=1 AND status IN ('unanswered','done')
            AND (record::json->>'entry') IS NOT NULL
            AND NOT EXISTS (SELECT FROM pi_durable.entries e WHERE e.session_id=$1 AND e.id=(t.record::json->>'entry')::bigint)
            AND EXISTS (SELECT FROM pma_platform.user_or_agent_messages m WHERE m.session_id=$1
                AND m.content IS NULL AND t.request_id=to_json('platform-mail:'||m.id::text)::text)`,
        );
        await remove(
            "pi_durable.tasks",
            `conversation_id=1 AND status='terminal' AND kind IN ('"pi.tool"','"pi.generation"')
            AND (record::json#>>'{state,outcome,result,entryId}') IS NOT NULL
            AND NOT EXISTS (SELECT FROM pi_durable.entries e WHERE e.session_id=$1
                AND e.id=(t.record::json#>>'{state,outcome,result,entryId}')::bigint)
            AND NOT EXISTS (SELECT FROM pma_platform.agent_links a
                WHERE a.parent_session_id=$1 AND a.creation_task_id=t.id)
            AND NOT EXISTS (SELECT FROM pi_durable.entries e WHERE e.session_id=$1 AND (e.record::json->>'byTaskId')::bigint=t.id)`,
        );
    }
    return limit - remaining;
}

export async function collectHistory(pool: Pool, limit = 512) {
    if (!Number.isSafeInteger(limit) || limit < 1 || limit > 4096) throw new Error("Invalid history collection limit");
    return inTransaction(pool, "write", async (client) => {
        // A branch released after the snapshot must still pin its pages for this pass.
        await client.query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ");
        // Probe fencing only for released sources, even when most receipts have no work left.
        const {
            rows: [source],
        } = await client.query<{ session_id: string; retired: boolean }>(`
            SELECT idle.* FROM (${releasedSources} ORDER BY source) d
            CROSS JOIN LATERAL (
                SELECT f.session_id,f.retired_at IS NOT NULL AS retired FROM pma_platform.session_fencing f
                WHERE f.session_id=d.source AND NOT f.epoch_reserved AND NOT pma_platform.edit_pending(f.session_id)
                  AND NOT EXISTS (SELECT FROM pma_platform.turns
                    WHERE session_id=f.session_id AND state IN ('queued','running','sleeping'))
                  AND NOT EXISTS (SELECT FROM pma_platform.turns
                    WHERE session_id=f.session_id AND lease_id IS NOT NULL)
                FOR UPDATE OF f SKIP LOCKED
            ) idle LIMIT 1
        `);
        let removed = 0;
        if (source) {
            const id = source.session_id;
            removed = await reclaim(client, id, source.retired, limit);
            if (removed < limit) {
                if (!source.retired) await client.query("SELECT pma_platform.merge_empty_gaps($1)", [id]);
                await client.query(`UPDATE pma_platform.history_edits SET gc_sources=array_remove(gc_sources,$1)
                    WHERE finished_at IS NOT NULL AND $1=ANY(gc_sources)`, [id]);
            }
        }
        const purged = await client.query(
            `
            DELETE FROM pma_platform.history_edits WHERE request_id IN (
                SELECT request_id FROM pma_platform.history_edits WHERE ${receiptExpired}
                GROUP BY request_id HAVING bool_and(cardinality(gc_sources)=0) LIMIT $1
            )
        `,
            [limit],
        );
        return { removed, processed: !!source, receipts: purged.rowCount ?? 0 };
    });
}
