import { afterEach, beforeEach, expect, it, vi } from "vitest";
import type { Pool } from "pg";
import { waitForProjection } from "../src/kafka-writer.ts";
import { SessionLeases, type Renewal, type RenewalRequest, type TurnClaim } from "../src/session-leases.ts";
import { WorkerRenewals } from "../src/worker-renewals.ts";
import { projectionWaits } from "../src/worker-projection.ts";

beforeEach(() => {
    vi.useFakeTimers();
    vi.spyOn(Math, "random").mockReturnValue(0);
});
afterEach(() => {
    vi.restoreAllMocks();
    vi.useRealTimers();
});

it("checks each lagging partition once and only advances past the acknowledged offset", async () => {
    const offsets = new Map([[2, 11n]]);
    const read = vi.fn(async (_ids: number[]) => offsets);
    const waits = projectionWaits(read);
    const delays: number[] = [];
    await vi.advanceTimersByTimeAsync(2000);
    expect(read).not.toHaveBeenCalled();
    for (let i = 0; i < 128; i++) waits.wait(ms => delays.push(ms), { partition: 2, offset: 10n });
    const equal = vi.fn(), missing = vi.fn();
    waits.wait(equal, { partition: 2, offset: 11n });
    waits.wait(missing, { partition: 3, offset: 1n });
    await vi.advanceTimersByTimeAsync(1001);
    expect(read.mock.calls).toEqual([[[2, 3]]]);
    expect(delays).toEqual(Array.from({ length: 128 }, (_, i) => Math.floor(i / 8) * 25));
    expect(equal).not.toHaveBeenCalled();
    expect(missing).not.toHaveBeenCalled();
    waits.cancel(missing);
    offsets.set(2, 12n);
    await vi.advanceTimersByTimeAsync(1000);
    expect(read).toHaveBeenLastCalledWith([2]);
    expect(equal).toHaveBeenCalledOnce();
    expect(vi.getTimerCount()).toBe(0);
    await waits.close();
});

it("does not overlap lag probes or act on a cancelled, superseded or closed wait", async () => {
    let finish!: (offsets: Map<number, bigint>) => void;
    const read = vi.fn(() => new Promise<Map<number, bigint>>(resolve => { finish = resolve; }));
    const error = vi.fn(), active = vi.fn(), cancelled = vi.fn();
    const waits = projectionWaits(read, error);
    read.mockRejectedValueOnce(new Error("database unavailable"));
    waits.wait(active, { partition: 1, offset: 9n });
    waits.wait(cancelled, { partition: 1, offset: 10n });
    await vi.advanceTimersByTimeAsync(4000);
    expect(error).toHaveBeenCalledOnce();
    expect(read).toHaveBeenCalledTimes(2);
    waits.cancel(cancelled);
    waits.wait(active, { partition: 1, offset: 11n });
    finish(new Map([[1, 12n]]));
    await vi.advanceTimersByTimeAsync(1001);
    expect(read).toHaveBeenCalledTimes(3);
    const closing = waits.close();
    finish(new Map([[1, 12n]]));
    await closing;
    expect(active).not.toHaveBeenCalled();
    expect(cancelled).not.toHaveBeenCalled();
    expect(vi.getTimerCount()).toBe(0);
});

it("shares a stalled view read with settlement while keeping each offset, abort and fallback independent", async () => {
    const offsets = new Map([[2, 11n], [5, 8n]]);
    const read = vi.fn(async (_ids: number[]) => offsets);
    const waits = projectionWaits(read);
    const advance = vi.fn();
    waits.wait(advance, { partition: 2, offset: 9n });
    await vi.advanceTimersByTimeAsync(1000);
    const pause = vi.fn((ms: number) => new Promise<void>(resolve => setTimeout(resolve, ms)));
    const caller = (offset: bigint, signal = new AbortController().signal) =>
        waitForProjection({} as Pool, "topic", { partition: 5, offset }, signal, pause, waits.offset);
    const settled = Promise.all(Array.from({ length: 64 }, () => caller(7n)));
    const cancelled = new AbortController();
    const aborted = expect(caller(7n, cancelled.signal)).rejects.toThrow("lost");
    const behind = caller(8n);
    cancelled.abort(new Error("lost"));
    await vi.advanceTimersByTimeAsync(1);
    await Promise.all([settled, aborted]);
    expect(advance).toHaveBeenCalledWith(0);
    expect(read.mock.calls).toEqual([[[2, 5]]]);
    expect(pause.mock.calls).toEqual([[100]]);
    offsets.set(5, 9n);
    await vi.advanceTimersByTimeAsync(101);
    await behind;
    expect(read.mock.calls).toEqual([[[2, 5]], [[5]]]);
    expect(vi.getTimerCount()).toBe(0);
    await waits.close();
});

it("starts a new read for a later settlement even while an older snapshot is in flight", async () => {
    let finish!: (offsets: Map<number, bigint>) => void;
    const read = vi.fn(async () => new Map([[1, 24n]]));
    read.mockImplementationOnce(() => new Promise(resolve => { finish = resolve; }));
    const waits = projectionWaits(read);
    const earlier = waits.offset(1);
    await vi.advanceTimersByTimeAsync(1);
    const later = waits.offset(1);
    await vi.advanceTimersByTimeAsync(1);
    expect(await later).toBe(24n);
    finish(new Map([[1, 18n]]));
    expect(await earlier).toBe(18n);
    expect(read).toHaveBeenCalledTimes(2);
    await waits.close();
});

function owner(id: number, renewed: (result?: Renewal) => number | void = vi.fn(), refresh = false) {
    const lease = { sessionId: String(id) } as TurnClaim;
    return { prepare: () => ({ lease, refresh }), renewed, failed: vi.fn() };
}

const healthyLease = { busy: false, stop: false };

it("spreads 256 simultaneous claims over a period, preserving full PG batches and Worker phase", async () => {
    const calls: { at: number; ids: string[] }[] = [];
    const leases = new SessionLeases({
        async query(_text: string, [ids]: [string[]]) {
            calls.push({ at: performance.now(), ids });
            return { rows: ids.map((_, i) => ({ slot: String(i + 1), must_stop: false, busy: false })) };
        },
    } as unknown as Pool, 30_000);
    const worker = new WorkerRenewals(256, 10_000, leases);
    vi.mocked(Math.random).mockReturnValue(0.125);
    const other = new WorkerRenewals(16, 10_000, { renewWorkerBatch: async () => [healthyLease] });
    const second = vi.fn();
    other.track(0, owner(0, second));
    const cancel = Array.from({ length: 256 }, (_, i) => worker.track(0, owner(i)));
    await vi.advanceTimersByTimeAsync(11_249);
    expect(second).not.toHaveBeenCalled();
    await vi.advanceTimersByTimeAsync(13_750);
    expect(second).toHaveBeenCalledTimes(2);
    expect(calls.map(c => c.at)).toEqual(Array.from({ length: 32 }, (_, i) => 5_000 + 625 * i));
    for (const cycle of [calls.slice(0, 16), calls.slice(16)]) {
        expect(cycle.every(c => c.ids.length === 16)).toBe(true);
        expect(new Set(cycle.flatMap(c => c.ids)).size).toBe(256);
    }
    cancel.forEach(handle => handle.cancel());
    other.close();
    expect(vi.getTimerCount()).toBe(0);
});

it("keeps at most two batches in flight, skips released owners and stops draining on close", async () => {
    const resolvers: (() => void)[] = [];
    const renewWorkerBatch = vi.fn((batch: readonly RenewalRequest[]) => new Promise<Renewal[]>(resolve => {
        resolvers.push(() => resolve(batch.map(() => healthyLease)));
    }));
    const worker = new WorkerRenewals(80, 1_000, { renewWorkerBatch });
    const remove = Array.from({ length: 80 }, (_, i) => worker.track(0, owner(i)));
    await vi.advanceTimersByTimeAsync(1_500);
    expect(renewWorkerBatch).toHaveBeenCalledTimes(2);
    // At phase zero, slots 3 and 4 went first. Slot 0 is the oldest queued group.
    remove[0].cancel();
    resolvers[0]();
    await vi.advanceTimersByTimeAsync(1);
    expect(renewWorkerBatch).toHaveBeenCalledTimes(3);
    expect(renewWorkerBatch.mock.calls.map(([batch]) => batch.length)).toEqual([16, 16, 16]);
    expect(renewWorkerBatch.mock.calls[2][0][0].lease.sessionId).toBe("1");
    expect(vi.getTimerCount()).toBe(0);
    worker.close();
    for (const finish of resolvers) finish();
    await vi.advanceTimersByTimeAsync(3_000);
    expect(renewWorkerBatch).toHaveBeenCalledTimes(3);
    expect(vi.getTimerCount()).toBe(0);
});

it("retries only busy leases, then rejoins the group without moving its regular heartbeat", async () => {
    const times: number[] = [];
    const worker = new WorkerRenewals(16, 1_000, {
        async renewWorkerBatch(batch) {
            return batch.map(({ lease }) => ({ busy: lease.sessionId !== "0" && times.length < 2, stop: false }));
        },
    });
    const healthy = vi.fn();
    worker.track(0, owner(0, healthy));
    worker.track(0, owner(1, result => {
        times.push(performance.now());
        if (result?.busy) return 25;
    }));
    const cancelled = vi.fn(() => 25);
    const remove = worker.track(0, owner(2, cancelled));
    await vi.advanceTimersByTimeAsync(1_001);
    remove.cancel();
    await vi.advanceTimersByTimeAsync(1_000);
    expect(times).toEqual([1_000, 1_025, 1_050, 2_000]);
    expect(healthy).toHaveBeenCalledTimes(2);
    expect(cancelled).toHaveBeenCalledTimes(1);
    worker.close();
});

it("batches early refresh requests, coalesces duplicates and skips cancelled owners", async () => {
    const batches: string[][] = [];
    let active = 0, peak = 0;
    const leases = new SessionLeases({
        async query(_text: string, [ids]: [string[]]) {
            batches.push(ids);
            peak = Math.max(peak, ++active);
            await new Promise(resolve => setTimeout(resolve, 5));
            active--;
            return { rows: ids.map((_, i) => ({ slot: String(i + 1), must_stop: false, busy: false, next_seq: "2" })) };
        },
    } as unknown as Pool, 30_000);
    const worker = new WorkerRenewals(256, 10_000, leases);
    const handles = Array.from({ length: 256 }, (_, i) => worker.track(0, owner(i, undefined, true)));
    for (const h of handles) {
        h.advance(120);
        h.advance(100);
    }
    handles[0].cancel();
    handles[0].advance(10);
    await vi.advanceTimersByTimeAsync(99);
    expect(batches).toHaveLength(0);
    await vi.advanceTimersByTimeAsync(101);
    expect(batches).toHaveLength(16);
    expect(batches.every(b => b.length <= 16)).toBe(true);
    expect(batches.flat()).toHaveLength(255);
    expect(new Set(batches.flat()).size).toBe(255);
    expect(batches.flat()).not.toContain("0");
    expect(peak).toBe(2);
    worker.close();
});

it("preserves the regular phase after a busy early renewal and a request in flight", async () => {
    const times: number[] = [];
    const worker = new WorkerRenewals(16, 10_000, {
        async renewWorkerBatch() {
            times.push(performance.now());
            if (times.length === 1) return [{ busy: true, stop: false }];
            await new Promise(resolve => setTimeout(resolve, 200));
            return [healthyLease];
        },
    });
    const h = worker.track(0, owner(0, result => result?.busy ? 25 : undefined));
    await vi.advanceTimersByTimeAsync(9_100);
    h.advance(100);
    await vi.advanceTimersByTimeAsync(150);
    h.advance(100);
    await vi.advanceTimersByTimeAsync(849);
    expect(times).toEqual([9_200, 9_225, 9_425, 10_000]);
    worker.close();
    await vi.advanceTimersByTimeAsync(10_000);
    expect(times).toHaveLength(4);
});

it("keeps results in slot order and isolates a missing refresh proof", async () => {
    const query = vi.fn(async () => ({ rows: [
        { slot: "4", must_stop: true, busy: false, next_seq: "42" },
        { slot: "1", must_stop: false, busy: false, next_seq: null },
        { slot: "2", must_stop: false, busy: true, next_seq: null },
    ] }));
    const leases = new SessionLeases({ query } as unknown as Pool, 3_000);
    const worker = new WorkerRenewals(16, 1_000, leases);
    const renewed = [vi.fn(), vi.fn(), vi.fn(), vi.fn()];
    const owners = renewed.map((fn, i) => owner(i, fn, true));
    for (const item of owners) worker.track(0, item);
    await vi.advanceTimersByTimeAsync(1_000);
    expect(query).toHaveBeenCalledOnce();
    expect(renewed[0]).not.toHaveBeenCalled();
    expect(owners[0].failed).toHaveBeenCalledWith(expect.objectContaining({ message: "Kafka Session metadata missing at renewal" }));
    expect(renewed[1]).toHaveBeenCalledWith({ busy: true, stop: false, projection: undefined }, 1_000);
    expect(renewed[2]).toHaveBeenCalledWith(undefined, 1_000);
    expect(renewed[3]).toHaveBeenCalledWith({
        busy: false, stop: true, projection: { lease: owners[3].prepare().lease, nextSeq: "42", deadline: 4_000 },
    }, 1_000);
    worker.close();
});

it("retains an in-flight batch for cleanup and fails each owner on rollback", async () => {
    let fail!: (error: unknown) => void;
    const worker = new WorkerRenewals(16, 1_000, {
        renewWorkerBatch: () => new Promise((_, reject) => { fail = reject; }),
    });
    const renewed = vi.fn();
    const first = owner(0, renewed), second = owner(1, renewed);
    const handle = worker.track(0, first);
    worker.track(0, second);
    await vi.advanceTimersByTimeAsync(1_000);
    handle.cancel();
    expect(handle.pending).toBeInstanceOf(Promise);
    const rollback = new Error("rollback");
    fail(rollback);
    await handle.pending;
    expect(renewed).not.toHaveBeenCalled();
    expect(first.failed).toHaveBeenCalledWith(rollback);
    expect(second.failed).toHaveBeenCalledWith(rollback);
    worker.close();
});

it("rejects an empty or oversized renewal batch before acquiring a connection", async () => {
    const query = vi.fn();
    const leases = new SessionLeases({ query } as unknown as Pool, 3_000);
    await expect(leases.renewWorkerBatch([])).rejects.toThrow("batch size");
    await expect(leases.renewWorkerBatch(Array.from({ length: 17 }, (_, i) => owner(i).prepare()))).rejects.toThrow("batch size");
    expect(query).not.toHaveBeenCalled();
});
