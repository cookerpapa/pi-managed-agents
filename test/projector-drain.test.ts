import { randomUUID } from "node:crypto";
import type { Pool } from "pg";
import { afterEach, expect, it, vi } from "vitest";
import { runKafkaProjector } from "../src/kafka-projector.ts";
import { ProjectionLockTimeout } from "../src/postgres.ts";
import { PartitionProjection } from "../src/postgres-projector.ts";
import { encodeSessionRecord } from "../src/session-log.ts";

type Rebalance = (event: { code: number }, list: { topic: string; partition: number }[]) => void;

const reader = vi.hoisted(() => ({
    revoke: () => {},
    reoffer: () => {},
    release: () => {},
    blocked: false,
    offered: [0],
    bounds: undefined as { lowOffset: number; highOffset: number } | undefined,
    assigned: vi.fn(),
    pause: vi.fn(),
    resume: vi.fn(),
    seek: vi.fn((_target: unknown, _timeout: number, done: (error: Error | null) => void) => done(null)),
    records: [] as { partition: number; key: string; value: Buffer; offset: number }[],
}));

vi.mock("@confluentinc/kafka-javascript", () => ({
    default: {
        CODES: { ERRORS: { ERR__ASSIGN_PARTITIONS: 1 } },
        KafkaConsumer: class {
            private rebalance: Rebalance;
            constructor(options: { rebalance_cb: Rebalance }) {
                this.rebalance = options.rebalance_cb;
                reader.revoke = () => this.rebalance({ code: 2 }, []);
                reader.reoffer = () => this.subscribe(["large"]);
            }
            on() {}
            connect(_options: unknown, callback: () => void) { callback(); }
            subscribe([topic]: string[]) {
                this.rebalance({ code: 1 }, reader.offered.map(partition => ({ topic, partition })));
            }
            queryWatermarkOffsets(_topic: string, _part: number, _timeout: number, callback: (error: null, bounds: { lowOffset: number; highOffset: number }) => void) {
                callback(null, reader.bounds ?? { lowOffset: 0, highOffset: reader.records.length });
            }
            assign = reader.assigned;
            pause = reader.pause;
            resume = reader.resume;
            seek = reader.seek;
            unassign() {}
            setDefaultConsumeTimeout() {}
            consume(limit: number, callback: (error: null, records: typeof reader.records) => void) {
                if (reader.records.length) callback(null, reader.records.splice(0, limit));
                else {
                    reader.blocked = true;
                    reader.release = () => callback(null, []);
                }
            }
            isConnected() { return false; }
        },
    },
}));

afterEach(() => {
    reader.offered = [0];
    reader.bounds = undefined;
    reader.assigned.mockClear();
    reader.pause.mockReset();
    reader.resume.mockReset();
    reader.seek.mockReset();
    vi.restoreAllMocks();
});

it.each(["resume", "empty", "revoke", "expired", "ahead"])("loads one fenced assignment snapshot on %s", async mode => {
    const stop = new AbortController();
    reader.offered = mode === "empty" ? [] : [3, 1, 2];
    reader.blocked = false;
    reader.records = [];
    reader.bounds = { lowOffset: mode === "expired" ? 1 : 0, highOffset: 40 };
    const query = vi.fn(async () => {
        if (mode === "revoke") reader.revoke();
        return { rows: [{ partition: 2, next_offset: mode === "ahead" ? "41" : "40" },
            { partition: 3, next_offset: "13" }] };
    });
    const pool = { on: vi.fn(), off: vi.fn(), query } as unknown as Pool;
    const errors: unknown[] = [];
    const running = runKafkaProjector({ pool, topic: "history", brokers: "stub", signal: stop.signal,
        onError(error) { errors.push(error); stop.abort(); } });
    try {
        await vi.waitFor(() => expect(reader.blocked || stop.signal.aborted).toBe(true));
        expect(query).toHaveBeenCalledTimes(mode === "empty" ? 0 : 1);
        if (mode !== "empty") expect(query).toHaveBeenCalledWith(expect.any(String), ["history", [3, 1, 2]]);
        if (mode === "expired" || mode === "ahead") {
            expect(errors).toEqual([new Error("PG recovery position is outside the readable Kafka partition")]);
            expect(reader.assigned).not.toHaveBeenCalled();
        } else {
            expect(errors).toEqual([]);
            if (mode === "revoke") expect(reader.assigned).not.toHaveBeenCalled();
            else expect(reader.assigned).toHaveBeenCalledWith(mode === "empty" ? [] : [
                { topic: "history", partition: 3, offset: 13 },
                { topic: "history", partition: 1, offset: 0 },
                { topic: "history", partition: 2, offset: 40 },
            ]);
        }
    } finally {
        stop.abort();
        reader.release();
        await running;
    }
});

it.each(["drain", "partial", "elapsed", "revoke", "stop", "rollback"])("serializes queued batches across %s", async mode => {
    const key = randomUUID();
    const value = encodeSessionRecord({ kind: "fence", sessionId: key, epoch: "1" });
    const now = vi.spyOn(performance, "now").mockReturnValue(0);
    reader.blocked = false;
    reader.records = Array.from({ length: mode === "partial" || mode === "elapsed" ? 129 : 256 },
        (_, offset) => ({ key, value, partition: 0, offset }));
    const stop = new AbortController();
    const pool = { on: vi.fn(), off: vi.fn(), query: async () => ({ rows: [] }) } as unknown as Pool;
    let finish!: () => void, fail!: (error: Error) => void;
    const first = new Promise<void>((resolve, reject) => { finish = resolve; fail = reject; });
    const started: [bigint, number][] = [];
    const apply = vi.spyOn(PartitionProjection.prototype, "apply").mockImplementation(async batch => {
        started.push([batch[0].offset, batch.length]);
        if (started.length === 1) await first;
    });
    const errors: unknown[] = [];
    const running = runKafkaProjector({ pool, topic: "queued", brokers: "stub", signal: stop.signal,
        onError(error) { errors.push(error); stop.abort(); } });
    try {
        await vi.waitFor(() => expect(errors.length > 0 || reader.blocked).toBe(true), { interval: 2 });
        expect(errors).toEqual([]);
        expect(started).toEqual([[0n, 128]]);
        if (mode === "elapsed") now.mockReturnValue(51);
        if (mode === "revoke") reader.revoke();
        if (mode === "stop") stop.abort();
        if (mode === "rollback") fail(new Error("rolled back"));
        else finish();
        await Promise.allSettled([apply.mock.results[0].value]);
        await new Promise(resolve => setImmediate(resolve));
        if (mode === "drain") expect(started).toEqual([[0n, 128], [128n, 128]]);
        else if (mode === "elapsed") expect(started).toEqual([[0n, 128], [128n, 1]]);
        else expect(started).toEqual([[0n, 128]]);
        if (mode === "rollback") {
            reader.release();
            await running;
            expect(errors).toEqual([new Error("rolled back")]);
        } else expect(errors).toEqual([]);
    } finally {
        finish();
        stop.abort();
        reader.release();
        await running;
    }
});

it.each(["repeat", "revoke", "stop", "position", "lost-response"])("handles projection retry %s", async mode => {
    const key = randomUUID();
    const value = encodeSessionRecord({ kind: "fence", sessionId: key, epoch: "1" });
    reader.blocked = false;
    reader.records = Array.from({ length: 256 }, (_, offset) => ({ key, value, partition: 0, offset }));
    const stop = new AbortController();
    const query = vi.fn().mockResolvedValue({ rows: [] });
    const pool = { on: vi.fn(), off: vi.fn(), query } as unknown as Pool;
    const seen: bigint[] = [], retries: number[] = [], errors: unknown[] = [];
    const uncertain = new Error("commit outcome is uncertain", { cause: { code: "55P03" } });
    const apply = vi.spyOn(PartitionProjection.prototype, "apply").mockImplementation(async batch => {
        seen.push(batch[0].offset);
        if (mode === "lost-response") throw uncertain;
        if (seen.length <= 2) throw new ProjectionLockTimeout("rolled back");
    });
    const running = runKafkaProjector({
        pool, topic: "test", brokers: "test", signal: stop.signal,
        onLockRetry(_, attempt) {
            retries.push(attempt);
            if (mode === "position") query.mockResolvedValue({ rows: [{ next_offset: "1" }] });
            if (mode === "revoke") reader.revoke();
            if (mode === "stop") stop.abort();
        },
        onError(e) { errors.push(e); stop.abort(); },
    });
    try {
        await vi.waitFor(() => expect(reader.blocked || stop.signal.aborted).toBeTruthy());
        if (mode === "repeat") {
            await vi.waitFor(() => expect(seen).toEqual([0n, 0n, 0n, 128n]));
            expect(retries).toEqual([1, 2]);
            expect(apply.mock.calls[0][0]).toBe(apply.mock.calls[2][0]);
            expect(apply.mock.contexts[0]).not.toBe(apply.mock.contexts[2]);
        } else {
            if (mode !== "lost-response") await vi.waitFor(() => expect(retries).toEqual([1]));
            if (mode === "position") await vi.waitFor(() => expect(query).toHaveBeenCalledTimes(2));
            if (mode === "revoke") await new Promise(resolve => setTimeout(resolve, 150));
            expect(seen).toEqual([0n]);
        }
        if (mode === "position" || mode === "lost-response") {
            reader.release();
            await running;
            expect(errors).toEqual([mode === "position" ? new Error("Kafka projection position changed after rollback") : uncertain]);
        } else expect(errors).toEqual([]);
    } finally {
        stop.abort();
        reader.release();
        await running;
    }
});


it.each(["resume", "revoke", "reoffer"])("isolates a byte-bound partition and handles %s without discarding the active prefix", async mode => {
    const stop = new AbortController();
    const key = randomUUID();
    const small = encodeSessionRecord({ kind: "fence", sessionId: key, epoch: "1" });
    const large = Buffer.alloc(4 * 1024 * 1024, " ");
    small.copy(large);
    reader.offered = [0, 1];
    reader.blocked = false;
    let finishSeek = () => {};
    if (mode === "reoffer") reader.seek.mockImplementationOnce((_target, _timeout, done) => {
        finishSeek = () => done(null);
    });
    reader.records = Array.from({ length: 16 }, (_, offset) => ({ key, value: large, partition: 0, offset }));
    reader.pause.mockImplementationOnce(() => {
        reader.records.push(...Array.from({ length: 128 }, (_, offset) => ({ key, value: small, partition: 1, offset })));
    });
    const now = vi.spyOn(performance, "now").mockReturnValue(0);
    const pool = { on: vi.fn(), off: vi.fn(), query: async () => ({ rows: [] }) } as unknown as Pool;
    let finish!: () => void;
    const first = new Promise<void>(resolve => { finish = resolve; });
    const applied: number[] = [];
    vi.spyOn(PartitionProjection.prototype, "apply").mockImplementation(async function (this: PartitionProjection, batch) {
        if (batch.length === 2) {
            await first;
            Object.defineProperty(this, "nextOffset", { value: 2n });
        }
        applied.push(batch.length);
    });
    const errors: unknown[] = [];
    const running = runKafkaProjector({ pool, topic: "large", brokers: "stub", signal: stop.signal,
        onError(e) { errors.push(e); stop.abort(); } });
    try {
        await vi.waitFor(() => expect(reader.records).toHaveLength(0));
        expect(reader.pause).not.toHaveBeenCalled();
        now.mockReturnValue(500);
        await vi.waitFor(() => expect(reader.blocked).toBe(true));
        expect(reader.pause.mock.calls).toEqual([[[{ topic: "large", partition: 0 }]]]);
        expect(applied).toEqual([128]);
        expect(reader.seek).not.toHaveBeenCalled();
        if (mode === "revoke") reader.revoke();
        finish();
        await vi.waitFor(() => expect(applied).toEqual([128, 2]));
        if (mode === "reoffer") {
            expect(reader.seek).toHaveBeenCalledTimes(1);
            reader.revoke();
            reader.reoffer();
            reader.blocked = false;
            reader.release();
            await new Promise(resolve => setImmediate(resolve));
            expect(reader.assigned).toHaveBeenCalledTimes(1);
            finishSeek();
            await vi.waitFor(() => expect(reader.blocked).toBe(true));
            expect(reader.assigned).toHaveBeenCalledTimes(2);
            expect(reader.resume).toHaveBeenCalledTimes(1);
        } else if (mode === "resume") {
            expect(reader.seek).toHaveBeenCalledWith({ topic: "large", partition: 0, offset: 2 }, 3000, expect.any(Function));
            expect(reader.resume).toHaveBeenCalledWith([{ topic: "large", partition: 0 }]);
        } else {
            expect(reader.seek).not.toHaveBeenCalled();
            expect(reader.resume).not.toHaveBeenCalled();
        }
        expect(errors).toEqual([]);
    } finally {
        finish();
        finishSeek();
        stop.abort();
        reader.release();
        await running;
    }
});
