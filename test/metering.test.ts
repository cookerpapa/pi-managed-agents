import { randomUUID as id } from "node:crypto";
import { setTimeout as wait } from "node:timers/promises";
import kafka, { KafkaJS } from "@confluentinc/kafka-javascript";
import { Pool } from "pg";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import { installMetering, runMetering, storeUsage, usageReport } from "../src/metering.ts";
import { priceBook, usageRows } from "../src/model-usage.ts";

const from = "2026-01-01T00:00:00Z", to = "2026-02-01T00:00:00Z";
const rate = { from, provider: "codex", model: "fixture", input: 2, cached: 1, output: 5 };
const book = priceBook([rate]);
const counts = { input: 100, output: 10, cached: 30, cache_read: 30, cache_write: 0, reasoning: 4, total: 110 };
function attempt() {
    return {
        version: 1, type: "model.attempt", execution_id: id(), request_id: id(), trace_id: id(),
        tenant_id: id(), user_id: id(), session_id: id(), observed_at_ms: Date.parse(from), purpose: "generation",
        model: "alias", provider: rate.provider, response_model: rate.model, outcome: "succeeded", usage: counts,
    };
}
function message<T extends { request_id: string }>(e: T) {
    return { key: e.request_id, value: Buffer.from(JSON.stringify(e)), partition: 0, offset: 1 };
}
function report(pool: Pool, e: ReturnType<typeof attempt>, ...args: string[]) {
    return usageReport(pool, ["--tenant", e.tenant_id, "--from", from, "--to", to, ...args]);
}

it("prices the actual model at observation time, without adding cached or reasoning tokens twice", () => {
    const e = attempt();
    const rates = priceBook([
        { ...rate, from: to, input: 5 },
        { ...rate, tiers: [{ above: 100, input: 3, cached: 1, output: 5 }] },
    ]);
    const rows = usageRows([message(e), message(e), message({ ...e, execution_id: id(), observed_at_ms: Date.parse(to) }),
        message({ ...e, execution_id: id(), usage: { ...counts, input: 101, total: 111 } }),
        message({ ...e, execution_id: id(), observed_at_ms: Date.parse(from) - 1 })], rates);
    expect(rows.map(r => r.pico_usd)).toEqual(["220000000", "430000000", "293000000", undefined]);
    expect(usageRows([message(e)], priceBook([{ ...rate, output: 0.000001 }]))[0].pico_usd).toBe("170000010");
    expect(() => priceBook([rate, rate])).toThrow("Duplicate");
    expect(() => priceBook([{ ...rate, cached: -1 }])).toThrow();
    expect(() => priceBook([{ ...rate, input: 1e-7 }])).toThrow();
});

it("rejects unexpected fields, unknown versions, mismatched keys and invalid counts without echoing contents", () => {
    const e = attempt();
    for (const bad of [
        { ...message(e), key: id() }, message({ ...e, version: 2 }), message({ ...e, prompt: "private" }),
        { ...message(e), value: Buffer.from("private") }, message({ ...e, usage: { ...counts, output: -1 } }),
        message({ ...e, usage: { ...counts, cost: "private" } }),
    ]) expect(() => usageRows([bad], book)).toThrow(/^Invalid usage record at partition 0, offset 1$/);
    for (const usage of [null, { total: 10 }, { input: 100, output: 10 }, { ...counts, cache_read: 12 },
        { ...counts, reasoning: 11 }, { ...counts, cache_write: 15 }, { ...counts, total: 200 }]) {
        expect(usageRows([message({ ...e, usage })], book)[0].pico_usd).toBeUndefined();
    }
});

it("requires an explicit metering installation before joining Kafka", async () => {
    const query = vi.fn().mockRejectedValue(Object.assign(Error("missing table"), { code: "42P01" }));
    const pool = { query } as unknown as Pool;
    await expect(runMetering({ pool, brokers: "unused", topic: "unknown", book, signal: new AbortController().signal }))
        .rejects.toThrow("migrate-metering");
    expect(query).toHaveBeenCalledTimes(1);
    expect(query.mock.calls[0][0]).toMatch(/^SELECT .*pma_metering.model_usage LIMIT 0$/);
});

const url = process.env.PMA_TEST_DATABASE_URL, brokers = process.env.PMA_TEST_KAFKA_BROKERS;
describe.skipIf(!url)("asynchronous metering", () => {
    const pool = new Pool({ connectionString: url });
    beforeAll(() => installMetering(pool));
    afterAll(() => pool.end());

    it("keeps upstream retries distinct, excludes interruptions and filters by immutable attribution", async () => {
        const e = attempt();
        const marker = message({
            type: "model.interrupted", version: 1, request_id: e.request_id, session_id: e.session_id, tenant_id: e.tenant_id,
            user_id: e.user_id, trace_id: e.trace_id, observed_at_ms: e.observed_at_ms, purpose: "generation",
            outcome: "canceled", usage: null,
        });
        const batch = [marker, message(e), message({ ...e, execution_id: id(), outcome: "failed", usage: null }),
            message({ ...e, execution_id: id(), response_model: "other" }),
            message({ ...e, execution_id: id(), observed_at_ms: Date.parse(to) }),
            message({ ...e, execution_id: id(), tenant_id: id() }), marker];
        expect(await storeUsage(pool, batch, book)).toBe(0);
        await installMetering(pool);
        expect(await storeUsage(pool, batch.reverse(), priceBook([{ ...rate, input: 100 }]))).toBe(0);
        expect(await report(pool, e, "--user", e.user_id, "--session", e.session_id)).toEqual([
            expect.objectContaining({ attempts: "1", priced: "1", known_tokens: "110", cached_tokens: "30", estimated_usd: "0.000220000000" }),
            expect.objectContaining({ attempts: "1", failed: "1", missing_usage: "1", known_tokens: null, estimated_usd: null }),
            expect.objectContaining({ attempts: "1", unpriced: "1", model: "other", known_tokens: "110", estimated_usd: null }),
            expect.objectContaining({ attempts: "0", interruptions: "1", known_tokens: null, estimated_usd: null }),
        ]);
        expect(await report(pool, e, "--user", id())).toEqual([]);
        expect(await report(pool, e, "--session", id())).toEqual([]);
        expect(await report(pool, e, "--model", "fixture")).toHaveLength(2);
        await expect(usageReport(pool, ["--from", from, "--to", to])).rejects.toThrow();
    });

    it("excludes conflicting identities within and across batches and still accepts unrelated attempts", async () => {
        const a = attempt(), b = { ...a, execution_id: id() }, c = { ...a, execution_id: id() };
        const conflict = (e: typeof a) => message({ ...e, usage: { ...counts, output: 11, total: 111 } });
        expect(await storeUsage(pool, [message(a), message(b), conflict(b)], book)).toBe(1);
        expect(await storeUsage(pool, [message(c), conflict(a)], book)).toBe(1);
        expect(await storeUsage(pool, [message(a), message(b)], book)).toBe(0);
        expect(await report(pool, a)).toMatchObject([{ attempts: "1", disputed: "2", known_tokens: "110", priced: "1" }]);
    });

    it.skipIf(!brokers)("replays after PG commit and resumes from acknowledged partition offsets", async () => {
        const topic = "usage-" + id(), groupId = "pma-metering-" + topic;
        const client = new KafkaJS.Kafka({ kafkaJS: { brokers: brokers!.split(",") } });
        const admin = client.admin(), producer = client.producer();
        const e = attempt();
        const send = (partition: number, event: typeof e) =>
            producer.send({ topic, messages: [{ partition, key: event.request_id, value: JSON.stringify(event) }] });
        const stop = new AbortController();
        const run = () => runMetering({ pool, brokers: brokers!, topic, book, signal: stop.signal });
        let running: Promise<void> | undefined;
        await admin.connect();
        await admin.createTopics({ topics: [{ topic, numPartitions: 2, replicationFactor: 3 }] });
        await producer.connect();
        const commit = vi.spyOn(kafka.KafkaConsumer.prototype, "commitSync")
            .mockImplementationOnce(() => { throw new Error("lost before Kafka commit"); });
        try {
            await send(0, e);
            await expect(run()).rejects.toThrow("lost before Kafka commit");
            expect(await report(pool, e)).toMatchObject([{ attempts: "1" }]);
            await send(1, { ...e, execution_id: id() });
            running = run();
            await expect.poll(async () => {
                const [result] = await admin.fetchOffsets({ groupId, topics: [topic] });
                return result.partitions.map(p => Number(p.offset));
            }, { timeout: 18000 }).toEqual([1, 1]);
            expect(await report(pool, e)).toMatchObject([{ attempts: "2", known_tokens: "220" }]);

            // Keep records closer than the idle timeout. A per-message wait would
            // hold both the first receipt and shutdown until this stream stops.
            let producing = true;
            const sparse = (async () => {
                while (producing) {
                    await send(0, { ...e, execution_id: id(), request_id: id() });
                    await wait(50);
                }
            })();
            try {
                await expect.poll(async () => Number((await report(pool, e))[0].attempts), { timeout: 2500 })
                    .toBeGreaterThan(2);
                stop.abort();
                const closed = await Promise.race([running.then(() => true), wait(2500, false, { ref: false })]);
                expect(closed).toBe(true);
            } finally {
                producing = false;
                await sparse;
            }
        } finally {
            stop.abort();
            commit.mockRestore();
            await running;
            await producer.disconnect();
            await admin.deleteTopics({ topics: [topic] });
            await admin.disconnect();
        }
    }, 35000);
});
