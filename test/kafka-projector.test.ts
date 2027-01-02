import { randomUUID } from "node:crypto";
import kafka, { KafkaJS } from "@confluentinc/kafka-javascript";
import { Pool } from "pg";
import { expect, it, vi } from "vitest";
import { runKafkaProjector } from "../src/kafka-projector.ts";
import { migratePostgres } from "../src/postgres.ts";
import { PartitionProjection, projectionOffset } from "../src/postgres-projector.ts";
import { encodeSessionRecord } from "../src/session-log.ts";

const databaseUrl = process.env.PMA_TEST_DATABASE_URL;
const brokers = process.env.PMA_TEST_KAFKA_BROKERS;

it.skipIf(!databaseUrl || !brokers)("flushes partial batches independently and resumes both partitions after reassignment", async () => {
    const pool = new Pool({ connectionString: databaseUrl });
    const topic = "pma-poll-" + randomUUID();
    const client = new KafkaJS.Kafka({ kafkaJS: { brokers: brokers!.split(",") } });
    const admin = client.admin();
    const producer = client.producer({ kafkaJS: { acks: -1, allowAutoTopicCreation: false } });
    const ids: string[] = [randomUUID(), randomUUID()];
    const errors: unknown[] = [];
    const retries: [number, number][] = [];
    const launch = () => {
        const stop = new AbortController();
        const running = runKafkaProjector({
            pool, topic, brokers: brokers!, signal: stop.signal, onError: e => errors.push(e),
            onLockRetry: (partition, attempt) => retries.push([partition, attempt]),
        });
        return async () => { stop.abort(); await running; };
    };
    const send = (partition: number, count: number) => {
        const key = ids[partition];
        const value = encodeSessionRecord({ kind: "fence", sessionId: key, epoch: "1" });
        return producer.send({ topic, messages: Array.from({ length: count }, () => ({ key, value, partition })) });
    };
    const position = (p: number) => projectionOffset(pool, topic, p);
    const assign = vi.spyOn(kafka.KafkaConsumer.prototype, "assign");
    const pause = vi.spyOn(kafka.KafkaConsumer.prototype, "pause");
    const resume = vi.spyOn(kafka.KafkaConsumer.prototype, "resume");
    const seek = vi.spyOn(kafka.KafkaConsumer.prototype, "seek");
    const projected = [0n, 0n];
    const apply = PartitionProjection.prototype.apply;
    vi.spyOn(PartitionProjection.prototype, "apply").mockImplementation(async function(this: PartitionProjection, batch) {
        await apply.call(this, batch);
        const p = ids.indexOf(batch[0].record.sessionId);
        for (const message of batch) {
            if (message.offset !== projected[p]++) throw Error("Projection skipped or repeated a Kafka position");
        }
    });
    const timeout = vi.spyOn(kafka.KafkaConsumer.prototype, "setDefaultConsumeTimeout");
    const reads = vi.spyOn(kafka.KafkaConsumer.prototype, "consume");
    const close: (() => Promise<unknown>)[] = [() => pool.end()];
    try {
        await migratePostgres(pool);
        await admin.connect();
        close.push(() => admin.disconnect());
        await admin.createTopics({ topics: [{ topic, numPartitions: 2, replicationFactor: 3 }] });
        close.push(() => admin.deleteTopics({ topics: [topic] }));
        await producer.connect();
        close.push(() => producer.disconnect());
        // Duplicate fences advance offsets without generating any additional business state.
        for (const id of ids) {
            await pool.query("INSERT INTO pma_platform.session_fencing(session_id,storage_binding) VALUES ($1,$2)",
                [id, "kafka:" + topic]);
        }
        close.push(launch());
        await send(0, 1);
        await expect.poll(() => position(0), { timeout: 12000 }).toBe(1n);

        const lock = await pool.connect();
        try {
            await lock.query("BEGIN");
            await lock.query("SELECT FROM pi_durable.projection_offsets WHERE topic=$1 AND partition=0 FOR UPDATE", [topic]);
            await send(0, 512);
            await send(1, 1);
            await expect.poll(() => position(1), { timeout: 4000 }).toBe(1n);
            expect(await position(0)).toBe(1n);
            await expect.poll(() => retries.length, { timeout: 5_000 }).toBeGreaterThan(0);
            await send(1, 1);
            await expect.poll(() => position(1), { timeout: 4000 }).toBe(2n);
            expect(retries[0]).toEqual([0, 1]);
            expect(assign).toHaveBeenCalledTimes(1);
            expect(await position(0)).toBe(1n);
        } finally {
            await lock.query("ROLLBACK");
            lock.release();
        }
        await expect.poll(() => position(0), { timeout: 5000 }).toBe(513n);
        expect(pause).not.toHaveBeenCalled();

        // Fill the entire JS budget behind a lock. A later arrival on another
        // partition still reaches PG. Resume at the committed prefix, including
        // the assignment on which another consumer joins during the pause.
        let end = 513n;
        let other = 2n;
        let second!: () => Promise<void>;
        for (const handoff of [false, true]) {
            const held = await pool.connect();
            try {
                await held.query("BEGIN");
                await held.query("SELECT FROM pi_durable.projection_offsets WHERE topic=$1 AND partition=0 FOR UPDATE", [topic]);
                await send(0, 6000);
                await expect.poll(() => pause.mock.calls.length, { timeout: 5000 }).toBe(handoff ? 2 : 1);
                expect(pause).toHaveBeenLastCalledWith([{topic, partition: 0}]);
                if (handoff) {
                    second = launch();
                    close.push(second);
                    await expect.poll(() => assign.mock.calls.filter(([a]) => a.length === 1).length,
                        { timeout: 16000 }).toBeGreaterThanOrEqual(2);
                    // Keep the lock until the new owner itself has retried. An SQL statement
                    // started before revocation can still finish if the lock is released earlier.
                    const retriesAtAssignment = retries.length;
                    await expect.poll(() => retries.length, { timeout: 6000 }).toBeGreaterThan(retriesAtAssignment);
                } else {
                    await expect.poll(() => retries.length, { timeout: 5000 }).toBeGreaterThan(1);
                }
                await send(1, 1);
                other++;
                await expect.poll(() => position(1), { timeout: 4000 }).toBe(other);
                expect(await position(0)).toBe(end);
            } finally {
                await held.query("ROLLBACK");
                held.release();
            }
            if (!handoff) {
                await expect.poll(() => seek.mock.calls.length, { timeout: 5000 }).toBe(1);
                const resumeAt = seek.mock.calls[0][0];
                expect(resumeAt).toMatchObject({ topic, partition: 0 });
                expect(resumeAt.offset).toBeGreaterThan(Number(end));
                expect(resumeAt.offset).toBeLessThanOrEqual(Number(end) + 128);
            }
            end += 6000n;
            await expect.poll(() => position(0), { timeout: 9000 }).toBe(end);
            expect(projected[0]).toBe(end);
        }
        expect(resume).toHaveBeenCalledWith([{ topic, partition: 0 }]);
        await send(1, 259);
        await expect.poll(() => position(1), { timeout: 5000 }).toBe(other + 259n);
        await second();
        close.pop();
        await expect.poll(() => assign.mock.calls.at(-1)?.[0].length, { timeout: 16000 }).toBe(2);
        expect(assign.mock.calls.at(-1)?.[0]).toEqual(expect.arrayContaining([
            { topic, partition: 0, offset: Number(end) }, { topic, partition: 1, offset: Number(other) + 259 },
        ]));
        await send(0, 1);
        await send(1, 1);
        await expect.poll(() => Promise.all([position(0), position(1)]), { timeout: 5000 }).toEqual([end + 1n, other + 260n]);
        expect(errors).toEqual([]);
        const sizes = reads.mock.calls as unknown as [number][];
        expect(sizes.some(([count]) => count > 1)).toBe(true);
        expect(sizes.some(([count]) => count === 1)).toBe(true);
        expect(sizes.every(([count], i) => count === 1 || timeout.mock.calls[i]?.[0] === 0)).toBe(true);
    } finally {
        for (const stop of close.reverse()) await stop();
        vi.restoreAllMocks();
    }
}, 65000);
