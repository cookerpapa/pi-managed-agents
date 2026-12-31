import { once } from "node:events";
import type { ServerResponse } from "node:http";
import type { Pool, PoolClient } from "pg";
import type { EntryRecord } from "@earendil-works/pi-durable";
import { calculateContextTokens, estimateMessageTokens } from "@earendil-works/pi-ai/utils/estimate";
import { openaiProvider } from "@earendil-works/pi-ai/providers/openai";
import { ControlError, uuid } from "./tenant-control.ts";
import { displayEntry, transcriptRecord, type Reader, type TranscriptEntry } from "./transcript.ts";
import { inTransaction } from "./postgres.ts";
import { historyVersion } from "./history-edits.ts";

const assigned = `FROM pma_platform.sessions s
    JOIN pma_platform.tenant_members m ON (m.tenant_id,m.user_id)=(s.tenant_id,s.assigned_user_id)
    JOIN pma_platform.session_fencing f USING(session_id)`;
const visible = `JOIN pma_platform.history_links h ON h.session_id=s.session_id
    JOIN pi_durable.entries e ON e.session_id=h.source_session_id AND e.id <@ h.spans AND e.conversation_id=1`;
const allowed = `s.tenant_id=$1 AND s.assigned_user_id=$2 AND m.disabled_at IS NULL AND f.retired_at IS NULL`;

async function session(db: PoolClient, actor: Reader, id: string) {
    const { rows: [item] } = await db.query(`SELECT s.desired_agent,s.display_title,s.pause_id IS NOT NULL AS paused,
        t.manual_compaction,t.state ${assigned} LEFT JOIN pma_platform.turns t
        ON t.session_id=s.session_id AND t.state IN ('queued','running','sleeping')
        WHERE ${allowed} AND s.session_id=$3`, [actor.tenantId, actor.userId, id]);
    if (!item) throw new ControlError(404);
    return item;
}

function parts(item: TranscriptEntry) {
    switch (item.type) {
        case "input":
            return [item.senderName ?? item.schedule?.name ?? ({ user: "用户", agent: "Agent", schedule: "定时任务", system: "系统" })[item.source], item.text];
        case "assistant":
            return ["Pi", item.parts.map(p => p.type === "text" ? p.text :
                p.name + "\n" + JSON.stringify(p.arguments, null, 2)).join("\n\n")];
        case "toolResult":
            return [item.name + (item.failed ? " · 失败" : ""), item.text + (item.image ? "\n[图片]" : "")];
        case "compaction": return ["已压缩上下文", ""];
        case "reset": return ["已重置上下文", ""];
    }
}

export function sessionProgress(pool: Pool, actor: Reader, id: string) {
    return inTransaction(pool, "snapshot", async db => {
        const state = await session(db, actor, id);
        return { compacting: !!state.manual_compaction, revision: await historyVersion(db, id) };
    });
}

type Cursor = { sessionId: string; position: number };
type HistoryRow = { id: string; record: string };
type SearchRow = HistoryRow & { source: string };
type Excerpt = { label: string; snippet: string };
const pageSize = 30;
const batch = 96;

function excerpt(record: string, term: string, length: number): Excerpt | undefined {
    const item = displayEntry(JSON.parse(record));
    if (!item) return;
    const [label, value] = parts(item);
    const index = value.toLowerCase().indexOf(term);
    if (index < 0) return;
    const from = Math.max(index - 36, 0), end = index + length + 56;
    return { label, snippet: (from ? "…" : "") + value.slice(from, end).replace(/\s+/g, " ") +
        (end < value.length ? "…" : "") };
}

// Keep the permission check and cursor cut identical for candidate selection and hit expansion.
const readers = `SELECT s.session_id,h.source_session_id,
        CASE WHEN s.session_id=$3 THEN h.spans * int8multirange(int8range(NULL,$4))
            ELSE h.spans END AS spans
    ${assigned} JOIN pma_platform.history_links h USING(session_id)
    WHERE ${allowed} AND ($3::uuid IS NULL OR s.session_id >= $3)`;

// Filter the stored text once per source. Collapse equal visibility ranges before
// matching IDs, then overlapping ranges before fetching any transcript bodies.
const sharedCandidates = `WITH readable AS MATERIALIZED (${readers}),
    candidates AS MATERIALIZED (
        SELECT e.session_id AS source,e.id
        FROM (SELECT DISTINCT source_session_id FROM readable) src
        JOIN pi_durable.entries e ON e.session_id=src.source_session_id
        WHERE e.conversation_id=1 AND strpos(lower(e.record),lower($5))>0
    ), ranges AS (
        -- Canonical UUID text in byte order has the same order as PostgreSQL UUIDs.
        SELECT source_session_id,spans,min(session_id::text COLLATE "C") AS first_reader
        FROM readable GROUP BY source_session_id,spans
    )
    SELECT min(r.first_reader)::uuid AS session_id,c.source,c.id
    FROM candidates c JOIN ranges r ON r.source_session_id=c.source AND c.id <@ r.spans
    GROUP BY c.source,c.id`;

const localCandidates = `SELECT s.session_id,e.session_id AS source,e.id
    FROM (${readers}) s JOIN pi_durable.entries e ON e.session_id=s.source_session_id AND e.id <@ s.spans
    WHERE e.conversation_id=1 AND strpos(lower(e.record),lower($5))>0`;

function page(hits: (Cursor & Excerpt)[]) {
    const last = hits.at(-1);
    return { hits, next: hits.length === pageSize && last ? { sessionId: last.sessionId, position: last.position } : null };
}

export async function searchHistory(pool: Pool, actor: Reader, query: unknown, cursor?: unknown) {
    if (typeof query !== "string" || !query.trim() || query.length > 128 || query.includes("\0")) throw new ControlError(400);
    const text = query.trim();
    let after: Cursor | undefined;
    if (cursor !== undefined) {
        const c = cursor as Cursor;
        if (!Number.isSafeInteger(c?.position) || c.position < 1) throw new ControlError(400);
        after = { sessionId: uuid(c.sessionId), position: c.position };
    }
    return inTransaction(pool, "snapshot", async db => {
        const user = [actor.tenantId, actor.userId];
        const params = [...user, after?.sessionId ?? null, after?.position ?? null];
        const { rows: [member] } = await db.query<{ inherited: boolean }>(`
            SELECT EXISTS(SELECT FROM (${readers}) r WHERE r.source_session_id<>r.session_id) AS inherited
            FROM pma_platform.tenant_members WHERE tenant_id=$1 AND user_id=$2 AND disabled_at IS NULL`, params);
        if (!member) throw new ControlError(404);
        const term = text.toLowerCase(), needle = JSON.stringify(text).slice(1, -1);
        // Sort narrow addresses before loading the bodies of the current cursor batch.
        await db.query(`DECLARE session_history NO SCROLL CURSOR FOR
            SELECT k.source,k.id,t.record FROM (
                ${member.inherited ? sharedCandidates : localCandidates}
                ORDER BY session_id,id DESC
            ) k CROSS JOIN LATERAL (
                SELECT ${transcriptRecord} AS record FROM pi_durable.entries e
                WHERE e.session_id=k.source AND e.id=k.id LIMIT 1
            ) t ORDER BY k.session_id,k.id DESC`, [...params, needle]);
        // The first address of every later match has at least pageSize hits ahead
        // of it. Expanding just these Entries is enough even for partial forks.
        const matches: (Excerpt & Pick<SearchRow, "source" | "id">)[] = [];
        for await (const row of readCursor<SearchRow>(db)) {
            const match = excerpt(row.record, term, text.length);
            if (match) matches.push({ source: row.source, id: row.id, ...match });
            if (matches.length === pageSize) break;
        }
        if (!matches.length || !member.inherited)
            return page(matches.map(({ source, id, ...item }) => ({ sessionId: source, position: Number(id), ...item })));
        const addresses = await db.query<{ session_id: string; idx: number }>(`
            SELECT r.session_id,m.idx::int FROM (${readers}) r
            JOIN unnest($5::uuid[],$6::bigint[]) WITH ORDINALITY m(source,id,idx)
              ON m.source=r.source_session_id AND m.id <@ r.spans
            ORDER BY r.session_id,m.id DESC LIMIT ${pageSize}`,
            [...params, matches.map(m => m.source), matches.map(m => m.id)]);
        const hits = addresses.rows.map(({ session_id, idx }) => {
            const { id, label, snippet } = matches[idx - 1];
            return { sessionId: session_id, position: Number(id), label, snippet };
        });
        return page(hits);
    });
}

async function* historyRows(db: PoolClient, actor: Reader, query: { id: string; order: "ASC" | "DESC" }) {
    await db.query(`DECLARE session_history NO SCROLL CURSOR FOR
        SELECT e.id,${transcriptRecord} AS record ${assigned} ${visible}
        WHERE ${allowed} AND s.session_id=$3 ORDER BY e.id ${query.order}`, [actor.tenantId, actor.userId, query.id]);
    yield* readCursor<HistoryRow>(db);
}

async function* readCursor<T extends HistoryRow>(db: PoolClient) {
    // The transaction closes the cursor, even if the caller stops after one page.
    for (;;) {
        const { rows } = await db.query<T>(`FETCH FORWARD ${batch} FROM session_history`);
        yield* rows;
        if (rows.length < batch) return;
    }
}

export async function sessionUsage(pool: Pool, actor: Reader, id: string) {
    return inTransaction(pool, "snapshot", async db => {
        const selected = await session(db, actor, id);
        const modelId = selected.desired_agent?.model?.modelId;
        const limit = openaiProvider().getModels().find(m => m.id === modelId)?.contextWindow ?? null;
        const usage = { input: 0, output: 0, cacheRead: 0, cacheWrite: 0, total: 0, measured: 0, missing: 0 };
        const edits = new Map<number, NonNullable<EntryRecord["edits"]>[number]>();
        let context = 0, head = 0, keep = 0, measured = false;
        for await (const row of historyRows(db, actor, { id, order: "DESC" })) {
            const entry = JSON.parse(row.record) as EntryRecord;
            for (const m of entry.model ?? []) {
                if (m.role !== "assistant" || m.stopReason === "deferred") continue;
                const count = m.usage && calculateContextTokens(m.usage);
                if (!count) { usage.missing++; continue; }
                usage.measured++;
                usage.total += count;
                for (const key of ["input","output","cacheRead","cacheWrite"] as const) usage[key] += m.usage[key] ?? 0;
            }
            if (measured || entry.id < keep) continue;
            if (entry.head !== undefined) {
                if (head) continue;
                head = entry.id;
                keep = entry.head;
            }
            for (const edit of entry.edits ?? []) if (!edits.has(edit.target)) edits.set(edit.target, edit);
            const edit = edits.get(entry.id);
            if (edit?.action === "omit") continue;
            const messages = edit?.action === "replace" ? edit.messages : entry.model ?? [];
            for (const m of [...messages].reverse()) {
                if (m.role === "assistant") {
                    if (["deferred","aborted","error"].includes(m.stopReason)) continue;
                    const count = m.usage && calculateContextTokens(m.usage);
                    if (!head && count) { context += count; measured = true; break; }
                }
                context += estimateMessageTokens(m);
            }
        }
        const { rows: [task] } = await db.query(`SELECT id, record FROM pi_durable.tasks
            WHERE session_id=$1 AND conversation_id=1 AND kind='"pi.compaction"'
              AND pma_platform.native_metadata(record) #>> '{input,reason}'='manual' ORDER BY id DESC LIMIT 1`, [id]);
        const outcome = task && JSON.parse(task.record).state?.outcome;
        return { usage, context, limit, modelId, revision: await historyVersion(db, id),
            compacting: !!selected.manual_compaction, busy: !!selected.state || selected.paused,
            lastCompact: task?.id, compactResult: !outcome ? undefined : outcome.status !== "completed" ? "failed"
                : outcome.result?.submissionId ? "completed" : "unchanged" };
    });
}

export async function exportSession(pool: Pool, actor: Reader, id: string, res: ServerResponse) {
    await inTransaction(pool, "snapshot", async db => {
        const { display_title } = await session(db, actor, id);
        res.writeHead(200, { "content-type": "text/markdown; charset=utf-8",
            "content-disposition": 'attachment; filename="pi-' + id + '.md"', "x-content-type-options": "nosniff" });
        const write = async (text: string) => {
            if (res.destroyed) throw Error("Download interrupted");
            if (!res.write(text)) await once(res, "drain", { signal: AbortSignal.timeout(15000) });
        };
        await write("# " + (display_title || "Pi Managed Agents") + "\n");
        for await (const row of historyRows(db, actor, { id, order: "ASC" })) {
            const item = displayEntry(JSON.parse(row.record));
            if (!item) continue;
            const [label, text] = parts(item);
            let value = text;
            if (item.type === "toolResult") {
                const length = (text.match(/`+/g) ?? []).reduce((size, run) => Math.max(size, run.length+1), 3);
                const fence = "`".repeat(length);
                value = [fence, text, fence].join("\n");
            }
            await write("\n## " + label.replace(/\s+/g, " ") + "\n\n" + value + "\n");
        }
        res.end();
    });
}
