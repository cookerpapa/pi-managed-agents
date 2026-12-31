import { MAX_RENEWAL_BATCH } from "./session-leases.ts";

type Heartbeat = {
    regular: number;
    early: number;
    running: boolean;
    phase: number;
    renew: () => Promise<number | void> | void;
};

function dueAt(job: Heartbeat) {
    return job.running ? Infinity : Math.min(job.regular, job.early);
}

export class WorkerRenewals {
    private readonly groups: Set<Heartbeat>[] = [];
    private readonly period: number;
    private readonly spacing: number;
    private readonly start: number;
    private timer?: NodeJS.Timeout;
    private scheduled = Infinity;
    private active = 0;
    private closed = false;

    constructor(maxSessions: number, period: number) {
        this.period = period;
        this.spacing = period / Math.ceil(maxSessions / MAX_RENEWAL_BATCH);
        this.start = performance.now() + Math.random() * period;
    }

    private next(phase: number, began: number) {
        const earliest = began + this.period / 2;
        return phase + Math.ceil((earliest - phase) / this.period) * this.period;
    }

    track(claimedAt: number, renew: Heartbeat["renew"]) {
        let slot = this.groups.findIndex(group => group.size < MAX_RENEWAL_BATCH);
        if (slot < 0) slot = this.groups.push(new Set()) - 1;
        const group = this.groups[slot];
        const phase = this.start + slot * this.spacing;
        const job = { phase, regular: this.next(phase, claimedAt), early: Infinity, running: false, renew };
        group.add(job);
        this.schedule(job.regular);
        return {
            advance: (delayMs: number) => {
                if (this.closed || !group.has(job)) return;
                // Nearby requests share the same batch, including those made during a renewal.
                const at = Math.ceil((performance.now() + delayMs) / 25) * 25;
                job.early = Math.min(job.early, at);
                this.schedule(dueAt(job));
            },
            cancel: () => {
                if (group.delete(job) && this.groups.every(g => !g.size)) {
                    clearTimeout(this.timer);
                    this.scheduled = Infinity;
                }
            },
        };
    }

    private schedule(at: number) {
        if (this.closed || this.active >= 2 || at >= this.scheduled) return;
        clearTimeout(this.timer);
        this.scheduled = at;
        this.timer = setTimeout(() => this.flush(), Math.max(0, Math.ceil(at - performance.now())));
    }

    private flush() {
        if (this.closed || this.active >= 2) return;
        clearTimeout(this.timer);
        this.scheduled = Infinity;
        const now = performance.now();
        const due: Heartbeat[] = [];
        let next = Infinity;
        for (const group of this.groups) for (const job of group) {
            const at = dueAt(job);
            if (at <= now) due.push(job);
            else next = Math.min(next, at);
        }
        if (!due.length) return this.schedule(next);
        due.sort((a, b) => dueAt(a) - dueAt(b));
        const batch = due.splice(0, MAX_RENEWAL_BATCH);
        this.active++;
        // Start the whole batch in one turn so SessionLeases sends a single SQL call.
        void Promise.all(batch.map(async job => {
            job.running = true;
            job.early = Infinity;
            if (job.regular <= now) job.regular = this.next(job.phase, now);
            const retryMs = await job.renew();
            if (retryMs !== undefined) job.early = performance.now() + retryMs;
            job.running = false;
        })).finally(() => {
            this.active--;
            this.flush();
        });
        this.schedule(due.length ? dueAt(due[0]) : next);
    }

    close() {
        this.closed = true;
        clearTimeout(this.timer);
        this.groups.length = 0;
    }
}
