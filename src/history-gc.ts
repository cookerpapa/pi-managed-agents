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

type Release = { request_id: string; session_id: string; finished: string; gc_sources: string[] };
type Page = Map<string, Release[]>;

async function* releasedPages(pool: Pool) {
    let last: Release | undefined;
    for (;;) {
        // Keep microseconds for both pagination and clearing a particular receipt.
        const { rows }: { rows: Release[] } = await pool.query(`
            SELECT request_id,session_id,finished_at::text AS finished,gc_sources
            FROM pma_platform.history_edits
            WHERE finished_at IS NOT NULL AND cardinality(gc_sources)>0
              ${last ? "AND (finished_at,request_id,session_id)>($2,$3,$4)" : ""}
            ORDER BY finished_at,request_id,session_id LIMIT $1`,
            last ? [batchSize,last.finished,last.request_id,last.session_id] : [batchSize]);
        if (!rows.length) return;
        const page: Page = new Map();
        for (const row of rows) for (const source of row.gc_sources) {
            const releases = page.get(source);
            if (releases) releases.push(row);
            else page.set(source, [row]);
        }
        yield page;
        if (rows.length < batchSize) return;
        last = rows.at(-1);
    }
}

async function collectSource(pool: Pool, page: Page, candidates: string[], limit: number) {
    return inTransaction(pool, "write", async (client) => {
        // The page suggests work. Only this snapshot can establish eligibility and references.
        await client.query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ");
        const candidate = async () => (await client.query<{ session_id: string; retired: boolean; receipts: boolean }>(`
            SELECT idle.* FROM unnest($1::uuid[]) d(source)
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
        `, [candidates.slice(0, batchSize)])).rows[0];
        for (let attempt = 0; attempt < 4; attempt++) {
            const source = await candidate();
            if (!source) {
                candidates.splice(0, batchSize);
                break;
            }
            const id = source.session_id;
            candidates.splice(0, candidates.indexOf(id) + 1);
            if (!source.retired && source.receipts && !await pausedMail(client, id)) continue;

            const batch = await reclaim(client, id, source.retired, limit);
            let cleared = 0;
            if (batch.drained && batch.removed < limit) {
                if (!source.retired) await client.query("SELECT pma_platform.merge_empty_gaps($1)", [id]);
                const keys = page.get(id)!.slice(0, limit - batch.removed);
                const result = await client.query(`
                    UPDATE pma_platform.history_edits e SET gc_sources=array_remove(e.gc_sources,$1)
                    FROM unnest($2::uuid[],$3::uuid[],$4::timestamptz[]) k(request_id,session_id,finished_at)
                    WHERE (e.request_id,e.session_id,e.finished_at)=(k.request_id,k.session_id,k.finished_at)
                      AND $1=ANY(e.gc_sources)`, [id, keys.map(k => k.request_id), keys.map(k => k.session_id),
                        keys.map(k => k.finished)]);
                cleared = result.rowCount!;
            }
            return { id, removed: batch.removed, cleared };
        }
    });
}

// Request members must expire together. An oversized group gets a purge to itself.
async function purgeReceipts(pool: Pool, limit: number) {
    return inTransaction(pool, "write", async db => (await db.query(`
        WITH eligible AS (
            SELECT request_id, count(*) AS n FROM pma_platform.history_edits
            GROUP BY request_id
            HAVING bool_and(finished_at IS NOT NULL AND ${receiptExpired} AND cardinality(gc_sources)=0)
            ORDER BY request_id LIMIT $1
        ), budget AS (
            SELECT request_id,n,sum(n) OVER (ORDER BY request_id) AS total FROM eligible
        )
        DELETE FROM pma_platform.history_edits WHERE request_id IN (
            SELECT request_id FROM budget WHERE total<=$1 OR total=n
        )`, [limit])).rowCount!);
}

function rotate(page: Page, after?: string) {
    const ids = [...page.keys()].sort();
    const start = after ? ids.findIndex(id => id > after) : Math.floor(Math.random() * ids.length);
    return start > 0 ? ids.slice(start).concat(ids.slice(0, start)) : ids;
}

export async function collectHistory(pool: Pool, limit = batchSize, cursor?: { after?: string }) {
    if (!Number.isSafeInteger(limit) || limit < 1 || limit > 4096) throw new Error("Invalid history collection limit");
    for await (const page of releasedPages(pool)) {
        const candidates = rotate(page, cursor?.after);
        while (candidates.length) {
            const batch = await collectSource(pool, page, candidates, limit);
            if (!batch) continue;
            if (cursor) cursor.after = batch.id;
            return { removed: batch.removed, cleared: batch.cleared, processed: true, receipts: 0 };
        }
    }
    return { removed: 0, cleared: 0, processed: false, receipts: await purgeReceipts(pool, limit) };
}

export async function sweepHistory(pool: Pool, budget?: number, maxMs = 60_000) {
    const deadline = performance.now() + maxMs;
    const maxBatches = budget ?? 1000;
    const rowBudget = budget === undefined ? 100 * batchSize : Infinity;
    let removed = 0, cleared = 0, receipts = 0, batches = 0;
    const capacity = () => Math.min(batchSize, rowBudget - removed - cleared - receipts);
    const full = () => batches >= maxBatches || performance.now() >= deadline || capacity() < 2;
    const result = (budgetUsed: boolean) => ({ removed, cleared, receipts, batches, budgetUsed });
    if (full()) return result(maxBatches > 0);
    // Give old retries a turn even when a new release backlog fills every sweep.
    if (maxBatches > 1) {
        receipts = await purgeReceipts(pool, capacity());
        if (receipts) batches++;
    }
    while (!full()) {
        const before = removed + cleared;
        for await (const page of releasedPages(pool)) {
            const candidates = rotate(page);
            while (candidates.length) {
                if (full()) return result(true);
                const batch = await collectSource(pool, page, candidates, capacity());
                if (!batch) continue;
                batches++;
                removed += batch.removed;
                cleared += batch.cleared;
            }
            if (full()) return result(true);
        }
        if (before === removed + cleared) break;
    }
    while (!full()) {
        const n = await purgeReceipts(pool, capacity());
        if (!n) return result(false);
        receipts += n;
        batches++;
    }
    return result(true);
}
