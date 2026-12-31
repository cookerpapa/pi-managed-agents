import { afterEach, beforeEach, expect, it, vi } from "vitest";
import type { Pool } from "pg";
import { SessionLeases, type TurnClaim } from "../src/session-leases.ts";
import { WorkerRenewals } from "../src/worker-renewals.ts";

beforeEach(() => {
    vi.useFakeTimers();
    vi.spyOn(Math, "random").mockReturnValue(0);
});
afterEach(() => {
    vi.restoreAllMocks();
    vi.useRealTimers();
});

it("spreads 256 simultaneous claims over a period, preserving full PG batches and Worker phase", async () => {
    const calls: { at: number; ids: string[] }[] = [];
    const leases = new SessionLeases({
        async query(_text: string, [ids]: [string[]]) {
            calls.push({ at: performance.now(), ids });
            return { rows: ids.map((_, i) => ({ slot: String(i + 1), must_stop: false, busy: false })) };
        },
    } as unknown as Pool, 30_000);
    const worker = new WorkerRenewals(256, 10_000);
    vi.mocked(Math.random).mockReturnValue(0.125);
    const other = new WorkerRenewals(16, 10_000);
    const second = vi.fn();
    other.track(0, second);
    const cancel = Array.from({ length: 256 }, (_, i) => worker.track(0, async () => {
        await leases.renewWorker({ sessionId: String(i) } as TurnClaim, false);
    }));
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
    const worker = new WorkerRenewals(80, 1_000);
    const resolvers: (() => void)[] = [];
    const renew = vi.fn((_id: number) => new Promise<void>(resolve => resolvers.push(resolve)));
    const remove = Array.from({ length: 80 }, (_, i) => worker.track(0, () => renew(i)));
    await vi.advanceTimersByTimeAsync(1_500);
    expect(renew).toHaveBeenCalledTimes(32);
    // At phase zero, slots 3 and 4 went first. Slot 0 is the oldest queued group.
    remove[0].cancel();
    for (const finish of resolvers.slice(0, 16)) finish();
    await vi.advanceTimersByTimeAsync(1);
    expect(renew).toHaveBeenCalledTimes(48);
    expect(renew).not.toHaveBeenCalledWith(0);
    expect(renew).toHaveBeenCalledWith(1);
    expect(vi.getTimerCount()).toBe(0);
    worker.close();
    for (const finish of resolvers) finish();
    await vi.advanceTimersByTimeAsync(3_000);
    expect(renew).toHaveBeenCalledTimes(48);
    expect(vi.getTimerCount()).toBe(0);
});

it("retries only busy leases, then rejoins the group without moving its regular heartbeat", async () => {
    const worker = new WorkerRenewals(16, 1_000);
    const times: number[] = [];
    const healthy = vi.fn();
    worker.track(0, healthy);
    worker.track(0, async () => {
        times.push(performance.now());
        if (times.length < 3) return 25;
    });
    const cancelled = vi.fn(async () => 25);
    const remove = worker.track(0, cancelled);
    await vi.advanceTimersByTimeAsync(1_001);
    remove.cancel();
    await vi.advanceTimersByTimeAsync(1_000);
    expect(times).toEqual([1_000, 1_025, 1_050, 2_000]);
    expect(healthy).toHaveBeenCalledTimes(2);
    expect(cancelled).toHaveBeenCalledTimes(1);
    worker.close();
});

it("batches early refresh requests, coalesces duplicates and skips cancelled owners", async () => {
    const worker = new WorkerRenewals(256, 10_000);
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
    const handles = Array.from({ length: 256 }, (_, i) => worker.track(0, async () => {
        await leases.renewWorker({ sessionId: String(i) } as TurnClaim, true);
    }));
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
    const worker = new WorkerRenewals(16, 10_000);
    const times: number[] = [];
    const h = worker.track(0, async () => {
        times.push(performance.now());
        if (times.length === 1) return 25;
        await new Promise(resolve => setTimeout(resolve, 200));
    });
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
