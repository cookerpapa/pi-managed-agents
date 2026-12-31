import { MAX_RENEWAL_BATCH, type Renewal, type RenewalRequest, type SessionLeases } from "./session-leases.ts";

type Owner = {
    prepare: (began: number) => RenewalRequest | void;
    renewed: (result: Renewal | undefined, began: number) => number | void;
    failed: (error: unknown) => void;
};

type Heartbeat = {
    regular: number;
    early: number;
    running?: Promise<void>;
    phase: number;
    owner: Owner;
};

function dueAt(job: Heartbeat) {
    return job.running ? Infinity : Math.min(job.regular, job.early);
}

export class WorkerRenewals {
    private readonly leases: Pick<SessionLeases, "renewWorkerBatch">;
    private readonly groups: Set<Heartbeat>[] = [];
    private readonly period: number;
    private readonly spacing: number;
    private readonly start: number;
    private timer?: NodeJS.Timeout;
    private scheduled = Infinity;
    private active = 0;
    private closed = false;

    constructor(maxSessions: number, period: number, leases: Pick<SessionLeases, "renewWorkerBatch">) {
        this.leases = leases;
        this.period = period;
        this.spacing = period / Math.ceil(maxSessions / MAX_RENEWAL_BATCH);
        this.start = performance.now() + Math.random() * period;
    }

    private next(phase: number, began: number) {
        const earliest = began + this.period / 2;
        return phase + Math.ceil((earliest - phase) / this.period) * this.period;
    }

    track(claimedAt: number, owner: Owner) {
        let slot = this.groups.findIndex(group => group.size < MAX_RENEWAL_BATCH);
        if (slot < 0) slot = this.groups.push(new Set()) - 1;
        const group = this.groups[slot];
        const phase = this.start + slot * this.spacing;
        const job: Heartbeat = { phase, regular: this.next(phase, claimedAt), early: Infinity, owner };
        group.add(job);
        this.schedule(job.regular);
        return {
            get pending() { return job.running; },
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
        const batch: (RenewalRequest & { job: Heartbeat })[] = [];
        for (const job of due.splice(0, MAX_RENEWAL_BATCH)) {
            job.early = Infinity;
            if (job.regular <= now) job.regular = this.next(job.phase, now);
            const request = job.owner.prepare(now);
            if (request) batch.push({ ...request, job });
        }
        if (batch.length) {
            this.active++;
            const results = this.leases.renewWorkerBatch(batch);
            void Promise.all(batch.map(({ job }, index) => {
                job.running = results.then(rows => {
                    const result = rows[index];
                    if (result instanceof Error) throw result;
                    const retryMs = job.owner.renewed(result, now);
                    if (retryMs !== undefined) job.early = performance.now() + retryMs;
                }).catch(job.owner.failed).finally(() => { job.running = undefined; });
                return job.running;
            })).finally(() => {
                this.active--;
                this.flush();
            });
        }
        this.schedule(due.length ? dueAt(due[0]) : next);
    }

    close() {
        this.closed = true;
        clearTimeout(this.timer);
        this.groups.length = 0;
    }
}
