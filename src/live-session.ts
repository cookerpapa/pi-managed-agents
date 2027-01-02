import type { Pool } from "pg";
import { LiveConnections } from "./live-transport.ts";
import { historyWindow, transcriptPage, type Reader } from "./transcript.ts";
import type { Preview } from "./worker-preview.ts";

export type LiveAccess = { schedulerUrl: string; secret: string };
type Pending = { messageId: string; mode: string; editable: boolean };
type Send = (frame: string) => void;
type Links = { url: string; routes: LiveConnections<string | null>; workers: LiveConnections<Preview> };

const refreshEntries = 128;
const previewBytes = 4 * 1024 * 1024;

function event(kind: "session.snapshot" | "session.update", body: unknown) {
    return "event: " + kind + "\ndata: " + JSON.stringify(body) + "\n\n";
}

class SessionFeed {
    readonly viewers = new Set<Send>();
    private readonly pool: Pool;
    private readonly sessionId: string;
    private readonly actor: Reader;
    private readonly links?: Links;
    private readonly failed: () => void;
    private lease: string | null = null;
    private unsubscribe?: () => void;
    private worker?: () => void;
    private route?: string;
    private nextSeq?: number;
    private joining?: NodeJS.Timeout;
    private tail: (Preview["entries"][number] & { bytes: number })[] = [];
    private tailBytes = 0;
    private sentEntries = 0;
    private sentBytes = 0;
    private omitted = 0;
    private gapThrough?: number;
    private mediaSeq?: number;
    private draft = "";
    private seq = -1;
    private reading = false;
    private dirty = false;
    private pending: Pending[] = [];

    constructor(pool: Pool, actor: Reader, id: string, links: Links | undefined, failed: () => void) {
        this.pool = pool;
        this.actor = actor;
        this.sessionId = id;
        this.links = links;
        this.failed = failed;
    }

    bind(lease: string | null) {
        if (this.lease === lease) return;
        clearTimeout(this.joining);
        this.joining = undefined;
        this.nextSeq = undefined;
        this.unsubscribe?.();
        this.worker?.();
        this.worker = undefined;
        this.lease = lease;
        this.seq = -1;
        this.draft = "";
        this.tail = [];
        this.tailBytes = 0;
        this.omitted = 0;
        this.gapThrough = undefined;
        this.mediaSeq = undefined;
        this.route = undefined;
        const links = this.links;
        if (!lease || !links) return;
        // A missing Worker must never prevent reading confirmed history.
        this.joining = setTimeout(() => {
            this.joining = undefined;
            this.refresh();
        }, 500);
        this.unsubscribe = links.routes.subscribe(links.url, lease, (url) => {
            if (this.lease !== lease || this.route === url) return;
            this.worker?.();
            this.worker = undefined;
            this.route = url ?? undefined;
            if (!url) {
                this.refresh();
                return;
            }
            this.worker = links.workers.subscribe(url, lease, (frame) => {
                if (this.lease === lease && this.route === url && frame.sessionId === this.sessionId)
                    this.receive(frame);
            });
        });
    }

    private receive(frame: Preview) {
        if (frame.seq < this.seq || (!frame.snapshot && frame.seq === this.seq)) return;
        this.seq = frame.seq;
        if (frame.snapshot) {
            this.tail = [];
            this.tailBytes = 0;
            this.omitted = 0;
            this.draft = "";
        }
        this.omitted = Math.max(this.omitted, frame.omitted);
        const entries = [];
        for (const { seq, item, confirm } of frame.entries) {
            if (this.nextSeq !== undefined && seq < this.nextSeq) continue;
            // Viewers can still show a provisional link after its row leaves this bounded tail.
            if (confirm) this.mediaSeq ??= seq;
            const bytes = Buffer.byteLength(JSON.stringify(item));
            this.tail.push({ seq, item, bytes, confirm });
            this.tailBytes += bytes;
            while (this.tail.length > historyWindow || this.tailBytes > previewBytes) {
                const removed = this.tail.shift()!;
                this.tailBytes -= removed.bytes;
                this.omitted = Math.max(this.omitted, removed.seq);
            }
            entries.push(item);
            this.sentBytes += bytes;
        }
        const change = frame.draft;
        if (change)
            this.draft = change.op === "clear" ? "" : change.op === "replace" ? change.text : this.draft + change.text;
        // Subscribe before the final PG read. Updates during that read are folded into its snapshot.
        if (frame.snapshot) {
            clearTimeout(this.joining);
            this.joining = undefined;
            this.refresh();
            return;
        }
        if (this.reading || this.nextSeq === undefined || (!change && !entries.length)) return;
        this.sentEntries += entries.length;
        // One read per feed. While it runs, all viewers will receive the latest bounded tail.
        if (entries.length && (this.sentEntries >= refreshEntries || this.sentBytes >= previewBytes)) return this.refresh();
        this.emit(event("session.update", { sessionId: this.sessionId, entries, draft: change }));
    }

    private emit(frame: string) {
        for (const viewer of this.viewers) viewer(frame);
    }

    refresh() {
        if (!this.viewers.size) return;
        if (this.reading) {
            this.dirty = true;
            return;
        }
        void this.load().catch(this.failed);
    }

    joined(leaseId: string | null) {
        // A newer subscriber may already have observed a claim that the in-flight read missed.
        if (leaseId !== this.lease || (!this.joining && !this.reading)) this.refresh();
    }

    placed(messageId: string) {
        if (this.tail.some(({ item }) => item.type === "input" && item.messageId === messageId)) {
            this.pending = this.pending.filter(m => m.messageId !== messageId);
        } else {
            // A placement receipt carries no text. It can precede both the hint and the preview.
            this.refresh();
        }
    }

    get pendingSeq() {
        if (this.mediaSeq === undefined) return this.gapThrough;
        return this.gapThrough === undefined ? this.mediaSeq : Math.min(this.mediaSeq, this.gapThrough);
    }

    reconcile(rows: Pending[], nextSeq?: number) {
        const pending = this.pendingSeq;
        const caughtUp = pending !== undefined && nextSeq !== undefined && nextSeq > pending;
        if (caughtUp || rows.length !== this.pending.length || rows.some((row, i) => {
            const shown = this.pending[i];
            return row.messageId !== shown.messageId || row.mode !== shown.mode || row.editable !== shown.editable;
        })) this.refresh();
    }

    private async load() {
        this.reading = true;
        try {
            do {
                this.dirty = false;
                const snapshot = await transcriptPage(this.pool, this.actor, this.sessionId);
                if (!this.viewers.size) return;
                if (this.dirty) continue;
                this.bind(snapshot.leaseId);
                if (!this.joining) this.show(snapshot);
            } while (this.dirty);
        } finally {
            this.reading = false;
        }
    }

    private show(snapshot: Awaited<ReturnType<typeof transcriptPage>>) {
        this.nextSeq = snapshot.nextSeq;
        // PG may already have the answer while its draft-clear frame is still in flight.
        if (this.seq > 0 && snapshot.lastAnswer > this.seq) {
            this.draft = "";
            this.seq = snapshot.lastAnswer;
        }
        const { page, nextSeq } = snapshot;
        // Compare against the PG snapshot before hiding entries also visible in the Worker preview.
        this.pending = page.pending.map(({ messageId, mode, editable }) => ({ messageId, mode, editable }));
        const visible = this.tail.filter(e => e.seq >= nextSeq);
        const preview = visible.map(e => e.item);
        // Count the initial preview too. A stalled projection gets a fresh budget
        // instead of forcing another read on every addition to a full tail.
        const gap = this.omitted >= nextSeq;
        this.gapThrough = gap ? this.omitted : undefined;
        if (this.mediaSeq === undefined || this.mediaSeq < nextSeq)
            this.mediaSeq = visible.find(e => e.confirm)?.seq;
        this.sentEntries = gap ? 0 : preview.length;
        this.sentBytes = gap ? 0 : visible.reduce((sum, row) => sum + row.bytes, 0);
        const shown = new Set(preview.flatMap((e) => (e.type === "input" && e.messageId ? [e.messageId] : [])));
        this.emit(
            event("session.snapshot", {
                ...page,
                pending: page.pending.filter((m) => !shown.has(m.messageId)),
                preview,
                draft: this.draft || null,
                gap,
            }),
        );
    }

    close() {
        this.viewers.clear();
        this.bind(null);
    }
}

export class LiveSessions {
    private readonly pool: Pool;
    private readonly links?: Links;
    private readonly feeds = new Map<string, SessionFeed>();
    constructor(pool: Pool, access?: LiveAccess) {
        this.pool = pool;
        if (access) {
            const url = new URL("/live", access.schedulerUrl);
            if (!["ws:", "wss:"].includes(url.protocol)) throw Error("Invalid scheduler URL");
            this.links = {
                url: url.href,
                routes: new LiveConnections(access.secret),
                workers: new LiveConnections(access.secret),
            };
        }
    }
    subscribe(actor: Reader, sessionId: string, leaseId: string | null, send: Send, failed: () => void) {
        let feed = this.feeds.get(sessionId);
        if (!feed) {
            feed = new SessionFeed(
                this.pool,
                { userId: actor.userId, tenantId: actor.tenantId },
                sessionId,
                this.links,
                failed,
            );
            this.feeds.set(sessionId, feed);
            feed.bind(leaseId);
        }
        feed.viewers.add(send);
        feed.joined(leaseId);
        return () => {
            feed.viewers.delete(send);
            if (!feed.viewers.size) {
                feed.close();
                if (this.feeds.get(sessionId) === feed) this.feeds.delete(sessionId);
            }
        };
    }
    changed(sessionId: string) {
        this.feeds.get(sessionId)?.refresh();
    }

    placed(sessionId: string, messageId: string) {
        this.feeds.get(sessionId)?.placed(messageId);
    }

    async reconcileMail(viewed: [string, string][]) {
        for (let i = 0; i < viewed.length; i += 256) {
            const batch = viewed.slice(i, i + 256).filter(([id]) => this.feeds.has(id));
            if (!batch.length) continue;
            const feeds = new Map(batch.map(([id]) => [id, this.feeds.get(id)!]));
            const gaps = batch.filter(([id]) => feeds.get(id)!.pendingSeq !== undefined).map(([id]) => id);
            const progress = new Map<string, number>();
            if (gaps.length) {
                const { rows } = await this.pool.query<{ session_id: string; next_seq: string }>(
                    "SELECT session_id,next_seq FROM pi_durable.sessions WHERE session_id=ANY($1::uuid[])", [gaps]);
                for (const row of rows) progress.set(row.session_id, Number(row.next_seq));
            }
            const { rows } = await this.pool.query<Pending & { session_id: string }>(`
                SELECT m.session_id, m.id AS "messageId", m.mode, m.state='pending' AS editable
                FROM unnest($1::uuid[], $2::text[]) AS v(id, sender)
                JOIN pma_platform.user_or_agent_messages m ON m.session_id=v.id AND m.sender_id=v.sender
                WHERE m.source='user' AND m.state IN ('pending','sending') AND m.content IS NOT NULL
                ORDER BY m.session_id, m.position
            `, [batch.map(([id]) => id), batch.map(([, user]) => user)]);
            const bySession = new Map<string, Pending[]>();
            for (const row of rows) {
                const pending = bySession.get(row.session_id) ?? [];
                pending.push(row);
                bySession.set(row.session_id, pending);
            }
            for (const [id, feed] of feeds) {
                if (this.feeds.get(id) === feed) feed.reconcile(bySession.get(id) ?? [], progress.get(id));
            }
        }
    }

    close() {
        for (const feed of this.feeds.values()) feed.close();
        this.feeds.clear();
    }
}
