import type { Context } from "@earendil-works/chord/context";
import {
    CompactionEntry, CompactionTask, InboxDoc, ROOT_CONVERSATION_ID,
    type CompactionResult, type Harness, type InboxState, type SubmissionRecord, type TaskId,
} from "@earendil-works/pi-durable";
import type { PoolClient } from "pg";
import { platformMailRequestId } from "./platform-mailbox.ts";
import { SessionQueries } from "./postgres.ts";
import { readConversationDocument } from "./storage.ts";

// Pi deliberately leaves passive writes in the Inbox on abort. Only withdraw a summary
// after its producing Task has completed and the generation can no longer place it.
export async function cancelIdleSummaries(harness: Harness, submissions: readonly SubmissionRecord[], context: Context) {
    const writes = submissions.filter(s => s.conversationId === ROOT_CONVERSATION_ID && s.type === "write"
        && s.status === "queued" && /^compaction:[1-9][0-9]*$/.test(s.requestId ?? ""));
    if (!writes.length) return false;
    const inbox = await harness.snapshot(InboxDoc, ROOT_CONVERSATION_ID, context);
    let changed = false;
    for (const write of writes) {
        const item = inbox?.items.find(i => i.id === write.id);
        if (item?.mode !== "write" || item.entry.kind !== CompactionEntry.kind ||
            typeof item.entry.head !== "number" || !Number.isSafeInteger(item.entry.head) || item.entry.head < 1
            || (item.entry.data as { reason?: string })?.reason !== "threshold") continue;
        const id = Number(write.requestId!.slice("compaction:".length)) as TaskId<CompactionResult>;
        if (!Number.isSafeInteger(id)) continue;
        const task = await harness.getTask(id, context);
        if (task?.kind !== CompactionTask.definition.name || task.id !== id || task.conversationId !== ROOT_CONVERSATION_ID
            || !task.background || task.owner !== undefined || (task.input as { reason?: string })?.reason !== "threshold"
            || task.state.status !== "terminal" || task.state.outcome.status !== "completed"
            || task.state.outcome.result?.submissionId !== write.id) continue;
        if (await harness.abortSubmission(write.id, context, ROOT_CONVERSATION_ID) === "aborted") changed = true;
    }
    return changed;
}

// The caller holds the Session lock. Check the projected document, including its deltas,
// so history changes, collection and the Stop owner all accept exactly the same mail.
export async function pausedMail(client: PoolClient, sessionId: string, stopping = false) {
    const db = new SessionQueries(client, sessionId);
    const receipts = await db.all<{
        id: string; record: string; message: string | null; source: string; sender_id: string;
    }>(`
        SELECT * FROM pma_platform.stop_receipts($1,$2) ORDER BY id
    `, stopping);
    if (!receipts.length) return [];
    if (receipts.some(r => !r.message)) return;
    const doc = await readConversationDocument(db, ROOT_CONVERSATION_ID, InboxDoc.definition.kind);
    const inbox = doc?.value as InboxState | undefined;
    if (!Array.isArray(inbox?.items) || inbox.items.length !== receipts.length) return;
    const messages = new Set<string>();
    const ids: number[] = [];
    for (const [index, row] of receipts.entries()) {
        const s = JSON.parse(row.record) as SubmissionRecord;
        const item = inbox.items[index];
        if (!row.message || messages.has(row.message) || !Number.isSafeInteger(s?.id) || String(s.id) !== row.id
            || s.conversationId !== ROOT_CONVERSATION_ID || s.status !== "queued" || s.type !== "input"
            || s.entry !== undefined || s.requestId !== platformMailRequestId(row.message)
            || item.id !== s.id || item.mode !== "steer" || item.onAbort !== "keep" || item.entry?.kind !== "pma.mail") return;
        const data = item.entry.data as { messageId?: string; source?: string; senderId?: string } | undefined;
        if (data?.messageId !== row.message || data.source !== row.source || data.senderId !== row.sender_id) return;
        messages.add(row.message);
        ids.push(s.id);
    }
    return ids;
}
