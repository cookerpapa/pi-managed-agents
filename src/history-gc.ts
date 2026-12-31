import type { Pool, PoolClient } from "pg";
import { pausedMail } from "./stop-settlement.ts";
import { inTransaction } from "./postgres.ts";

const batchSize = 512;
const receiptExpired = `finished_at <= transaction_timestamp() - interval '7 days'`;
const releasedSources = `
    SELECT DISTINCT unnest(gc_sources) AS source FROM pma_platform.history_edits
    WHERE finished_at IS NOT NULL AND cardinality(gc_sources)>0`;

export async function historyBacklog(pool: Pool) {
    const {
        rows: [plan],
    } = await pool.query<{ sources: number; requests: number; oldestReleaseAt: Date | null }>(`
        SELECT (SELECT count(*)::int FROM (${releasedSources}) candidates) AS sources,
          (SELECT min(finished_at) FROM pma_platform.history_edits
           WHERE finished_at IS NOT NULL AND cardinality(gc_sources)>0) AS "oldestReleaseAt",
          count(*)::int AS requests FROM pma_platform.history_edits
        WHERE root_session_id=session_id AND ${receiptExpired}
    `);
    return plan;
}

export async function historyGcPlan(pool: Pool) {
    const { sources, requests } = await historyBacklog(pool);
    return { sources, requests };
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

async function removeCompactions(db: PoolClient, sessionId: string, remaining: number) {
    // Look one pair ahead so an odd row budget cannot drop the source from the next sweep.
    const { rows: [result] } = await db.query<{ tasks: number; receipts: number; more: boolean }>(`
        WITH candidates AS MATERIALIZED (
            SELECT t.id AS task_id, s.id AS receipt_id
            FROM pi_durable.tasks t JOIN pi_durable.submissions s
              ON s.session_id=t.session_id AND s.id=(pma_platform.native_metadata(t.record)#>>'{state,outcome,result,submissionId}')::bigint
            WHERE t.session_id=$1 AND t.conversation_id=1 AND t.kind='"pi.compaction"' AND t.status='terminal'
              AND pma_platform.native_metadata(t.record)#>>'{input,reason}'='threshold'
              AND pma_platform.native_metadata(t.record)#>>'{state,outcome,status}'='completed'
              AND s.conversation_id=1 AND s.status='done' AND pma_platform.native_metadata(s.record)->>'type'='write'
              AND s.request_id=to_json('compaction:'||t.id::text)::text
              AND pma_platform.mail_entry_id(s.record) IS NOT NULL
              AND NOT EXISTS (SELECT FROM pi_durable.entries e WHERE e.session_id=$1
                  AND e.id=pma_platform.mail_entry_id(s.record))
              AND NOT EXISTS (SELECT FROM pi_durable.entries e WHERE e.session_id=$1
                  AND (pma_platform.native_metadata(e.record)->>'byTaskId')::bigint=t.id)
              AND NOT EXISTS (SELECT FROM pma_platform.turns WHERE session_id=$1
                  AND state='completed' AND stop_requested AND interrupted_submission_id=s.id)
            LIMIT $2::int + 1
        ), pairs AS (
            SELECT * FROM candidates LIMIT $2
        ), tasks AS (
            DELETE FROM pi_durable.tasks t USING pairs p
            WHERE t.session_id=$1 AND t.id=p.task_id RETURNING 1
        ), receipts AS (
            DELETE FROM pi_durable.submissions s USING pairs p
            WHERE s.session_id=$1 AND s.id=p.receipt_id RETURNING 1
        )
        SELECT (SELECT count(*)::int FROM tasks) AS tasks, (SELECT count(*)::int FROM receipts) AS receipts,
               (SELECT count(*) > $2 FROM candidates) AS more
    `, [sessionId, Math.floor(remaining / 2)]);
    if (result.tasks !== result.receipts) throw new Error("Incomplete compaction collection");
    return result;
}

async function reclaim(db: PoolClient, sessionId: string, retired: boolean, limit: number) {
    let remaining = limit;
    async function remove(table: string, condition = "true", owner = "session_id") {
        if (!remaining) return;
        const result = await db.query(`
            DELETE FROM ${table} WHERE ctid IN (
                SELECT t.ctid FROM ${table} t WHERE t.${owner}=$1 AND ${condition}
                ${table === "pi_durable.entries" ? "ORDER BY t.id DESC" : ""} LIMIT $2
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
            AND pma_platform.mail_entry_id(t.record) IS NOT NULL
            AND NOT EXISTS (SELECT FROM pi_durable.entries e WHERE e.session_id=$1 AND e.id=pma_platform.mail_entry_id(t.record))
            AND EXISTS (SELECT FROM pma_platform.user_or_agent_messages m WHERE m.session_id=$1
                AND m.content IS NULL AND t.request_id=to_json('platform-mail:'||m.id::text)::text)`,
        );
        await remove(
            "pi_durable.tasks",
            `conversation_id=1 AND status='terminal' AND kind IN ('"pi.tool"','"pi.generation"')
            AND (pma_platform.native_metadata(record)#>>'{state,outcome,result,entryId}') IS NOT NULL
            AND NOT EXISTS (SELECT FROM pi_durable.entries e WHERE e.session_id=$1
                AND e.id=(pma_platform.native_metadata(t.record)#>>'{state,outcome,result,entryId}')::bigint)
            AND NOT EXISTS (SELECT FROM pma_platform.agent_links a
                WHERE a.parent_session_id=$1 AND a.creation_task_id=t.id)
            AND NOT EXISTS (SELECT FROM pi_durable.entries e WHERE e.session_id=$1 AND (pma_platform.native_metadata(e.record)->>'byTaskId')::bigint=t.id)`,
        );
        if (remaining) {
            const { tasks, receipts, more } = await removeCompactions(db, sessionId, remaining);
            remaining -= tasks + receipts;
            return { removed: limit - remaining, drained: !more };
        }
    }
    return { removed: limit - remaining, drained: remaining > 0 };
}

/** One short transaction. Share a cursor across a sweep to rotate eligible sources. */
export async function collectHistory(pool: Pool, limit = batchSize, cursor?: { after?: string }) {
    if (!Number.isSafeInteger(limit) || limit < 1 || limit > 4096) throw new Error("Invalid history collection limit");
    const after = cursor?.after;
    const batch = await inTransaction(pool, "write", async (client) => {
        // A branch released after the snapshot must still pin its pages for this pass.
        await client.query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ");
        // Sort before taking any locks. On wrap, false (higher UUIDs) sorts before true.
        const skipped: string[] = [];
        const candidate = async () => (await client.query<{ session_id: string; retired: boolean; receipts: boolean }>(`
            SELECT idle.* FROM (
                SELECT source FROM (${releasedSources}) released WHERE source<>ALL($2::uuid[])
                ORDER BY CASE WHEN $1::uuid IS NULL THEN random() END, source <= $1, source
            ) d
            CROSS JOIN LATERAL (
                SELECT f.session_id,f.retired_at IS NOT NULL AS retired, EXISTS (
                    SELECT FROM pi_durable.submissions WHERE session_id=f.session_id AND status IN ('queued','placed')
                ) AS receipts FROM pma_platform.session_fencing f
                WHERE f.session_id=d.source AND NOT f.epoch_reserved AND NOT pma_platform.edit_pending(f.session_id)
                  AND (f.retired_at IS NOT NULL OR (
                    NOT EXISTS (SELECT FROM pi_durable.tasks WHERE session_id=f.session_id AND status<>'terminal')
                    AND NOT EXISTS (SELECT FROM pi_durable.submissions r WHERE r.session_id=f.session_id
                      AND r.status IN ('queued','placed') AND (r.status='placed' OR r.conversation_id<>1 OR NOT EXISTS (
                        SELECT FROM pma_platform.sessions WHERE session_id=f.session_id AND pause_id IS NOT NULL)))
                  ))
                  AND NOT EXISTS (SELECT FROM pma_platform.turns
                    WHERE session_id=f.session_id AND state IN ('queued','running','sleeping'))
                FOR UPDATE OF f SKIP LOCKED
            ) idle LIMIT 1
        `, [after ?? null, skipped])).rows[0];
        // Bound locks and rescans even if several paused sources have inconsistent native mail.
        let source: Awaited<ReturnType<typeof candidate>> | undefined = await candidate();
        while (source && !source.retired && source.receipts && !await pausedMail(client, source.session_id)) {
            skipped.push(source.session_id);
            source = skipped.length < 4 ? await candidate() : undefined;
        }
        let removed = 0;
        if (source) {
            const id = source.session_id;
            const batch = await reclaim(client, id, source.retired, limit);
            removed = batch.removed;
            if (batch.drained) {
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
        return { removed, source: source?.session_id, receipts: purged.rowCount ?? 0 };
    });
    // The caller owns one cursor per sweep. Advance it only after COMMIT.
    if (cursor && batch.source) cursor.after = batch.source;
    return { removed: batch.removed, processed: !!batch.source, receipts: batch.receipts };
}

export async function sweepHistory(pool: Pool, budget?: number, maxMs = 60_000) {
    const deadline = performance.now() + maxMs;
    const maxBatches = budget ?? 1000;
    // Spend unused row capacity on more small sources, without enlarging a transaction.
    const rowBudget = budget === undefined ? 100 * batchSize : Infinity;
    const cursor = {};
    let removed = 0, receipts = 0, batches = 0;
    while (batches < maxBatches && performance.now() < deadline) {
        const remaining = rowBudget - Math.max(removed, receipts);
        if (remaining < 2) break;
        const batch = await collectHistory(pool, Math.min(batchSize, remaining), cursor);
        removed += batch.removed;
        receipts += batch.receipts;
        if (!batch.processed && !batch.receipts) return { removed, receipts, batches, budgetUsed: false };
        batches++;
    }
    return { removed, receipts, batches, budgetUsed: maxBatches > 0 };
}
