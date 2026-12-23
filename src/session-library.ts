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
    const { rows: [item] } = await db.query(`SELECT s.desired_agent,s.display_title,s.auto_wake_paused,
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
        const hits: (Cursor & { label: string; snippet: string })[] = [];
        const term = text.toLowerCase();
        const { rows: [member] } = await db.query("SELECT FROM pma_platform.tenant_members WHERE tenant_id=$1 AND user_id=$2 AND disabled_at IS NULL", [actor.tenantId, actor.userId]);
        if (!member) throw new ControlError(404);
        for await (const row of historyRows(db, actor, { text, after })) {
            const item = displayEntry(JSON.parse(row.record));
            if (!item) continue;
            const [label, value] = parts(item);
            const index = value.toLowerCase().indexOf(term);
            if (index < 0) continue;
            const from = Math.max(index - 36, 0), end = index + text.length + 56;
            const position = { sessionId: row.session_id, position: Number(row.id) };
            hits.push({ ...position, label, snippet: (from ? "…" : "") + value.slice(from, end).replace(/\s+/g, " ") +
                (end < value.length ? "…" : "") });
            if (hits.length === 30) return { hits, next: position };
        }
        return { hits, next: null };
    });
}

type HistoryRow = { session_id: string; id: string; record: string };
type HistoryQuery = { id: string; order: "ASC" | "DESC" } | { text: string; after?: Cursor };

async function* historyRows(db: PoolClient, actor: Reader, query: HistoryQuery) {
    const batch = 96;
    const select = `SELECT s.session_id, e.id, ${transcriptRecord} AS record ${assigned} ${visible} WHERE ${allowed}`;
    const user = [actor.tenantId, actor.userId];
    if ("text" in query) {
        const sql = `${select} AND ($4::uuid IS NULL OR s.session_id > $4 OR (s.session_id=$4 AND e.id<$5))
            AND strpos(lower(e.record),lower($3))>0 ORDER BY s.session_id, e.id DESC`;
        const needle = JSON.stringify(query.text).slice(1, -1);
        // Keep the small top-N sort for ordinary hits. Metadata-only matches can exhaust many batches.
        const { rows } = await db.query<HistoryRow>(sql + " LIMIT " + batch,
            [...user, needle, query.after?.sessionId ?? null, query.after?.position ?? null]);
        yield* rows;
        if (rows.length < batch) return;
        const last = rows.at(-1)!;
        await db.query("DECLARE session_history NO SCROLL CURSOR FOR " + sql, [...user, needle, last.session_id, last.id]);
    } else {
        await db.query(`DECLARE session_history NO SCROLL CURSOR FOR
            ${select} AND s.session_id=$3 ORDER BY e.id ${query.order}`, [...user, query.id]);
    }
    // The transaction closes the cursor, even if the caller stops after one page.
    for (;;) {
        const { rows } = await db.query<HistoryRow>(`FETCH FORWARD ${batch} FROM session_history`);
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
              AND record::json #>> '{input,reason}'='manual' ORDER BY id DESC LIMIT 1`, [id]);
        const outcome = task && JSON.parse(task.record).state?.outcome;
        return { usage, context, limit, modelId, revision: await historyVersion(db, id),
            compacting: !!selected.manual_compaction, busy: !!selected.state || selected.auto_wake_paused,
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
