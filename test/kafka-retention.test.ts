import { randomUUID } from "node:crypto";
import { Pool } from "pg";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import { migratePostgres } from "../src/postgres.ts";
import { retainSessionLog } from "../src/kafka-retention.ts";

const url = process.env.PMA_TEST_DATABASE_URL;
describe.skipIf(!url)("Kafka retention", () => {
    const pool = new Pool({ connectionString: url });
    beforeAll(() => migratePostgres(pool));
    afterAll(() => pool.end());

    it("uses only this topic’s projected prefix and leaves partitions without a cursor alone", async () => {
        const topic = randomUUID();
        await pool.query("INSERT INTO pi_durable.projection_offsets VALUES ($1,0,90),($1,1,30)", [topic]);
        const admin = {
            fetchTopicOffsets: async () => [0, 1, 2].map(partition => ({ partition, low:"0", high:"120", offset:"120" })),
            fetchTopicOffsetsByTimestamp: vi.fn(async () => [0, 1, 2].map(partition => ({ partition, offset:"120" }))),
            deleteTopicRecords: vi.fn(async () => []),
        };
        await pool.query("INSERT INTO pi_durable.projection_offsets VALUES ($1,2,60)", [randomUUID()]);
        expect(await retainSessionLog(pool,admin,topic)).toEqual([
            {partition: 0, earliest: 0, next: 90, keepFrom: 90},
            {partition: 1, earliest: 0, next: 30, keepFrom: 30},
        ]);
        expect(admin.deleteTopicRecords).not.toHaveBeenCalled();
        await retainSessionLog(pool,admin,topic,true);
        expect(admin.deleteTopicRecords).toHaveBeenCalledWith({topic, partitions:[
            { partition:0,offset:"90" },{ partition:1,offset:"30" },
        ]});
        admin.deleteTopicRecords.mockClear();
        admin.fetchTopicOffsets = async () => [
            {partition: 0, low:"0", high:"120", offset:"120"},
            {partition: 1, low:"31", high:"120", offset:"120"},
        ];
        await expect(retainSessionLog(pool,admin,topic,true)).rejects.toThrow("unavailable");
        expect(admin.deleteTopicRecords).not.toHaveBeenCalled();
    });

    it("protects a week of records and an older unprojected tail independently in every partition", async () => {
        const topic = randomUUID(), now = Date.now();
        await pool.query("INSERT INTO pi_durable.projection_offsets VALUES ($1,0,90),($1,1,30),($1,2,70)", [topic]);
        const bounds = [0,1,2].map(partition => ({ partition, low:"10", high:"120", offset:"120" }));
        const recent = ["50","60","10"].map((offset, partition) => ({ offset, partition }));
        const admin = {
            fetchTopicOffsets: async () => bounds,
            fetchTopicOffsetsByTimestamp: vi.fn(async () => recent),
            deleteTopicRecords: vi.fn(async () => []),
        };
        const plan = await retainSessionLog(pool, admin, topic, false, now);
        expect(admin.fetchTopicOffsetsByTimestamp).toHaveBeenCalledWith(topic, now - 604800000);
        expect(plan.map(p => p.keepFrom)).toEqual([50, 30, 10]);
        expect(admin.deleteTopicRecords).not.toHaveBeenCalled();
        expect(await retainSessionLog(pool, admin, topic, true, now)).toEqual(plan);
        expect(admin.deleteTopicRecords).toHaveBeenCalledWith({ topic, partitions: [
            { partition:0, offset:"50" }, { partition:1, offset:"30" },
        ] });
        for (const p of plan) bounds[p.partition].low = String(p.keepFrom);
        await retainSessionLog(pool, admin, topic, true, now);
        expect(admin.deleteTopicRecords).toHaveBeenCalledTimes(1);
        bounds[0].low = "10";
        recent.pop();
        await expect(retainSessionLog(pool, admin, topic, true, now)).rejects.toThrow("time boundary");
        expect(admin.deleteTopicRecords).toHaveBeenCalledTimes(1);
    });

    it("never calls Kafka when the synchronous confirmation fails", async () => {
        const topic = randomUUID();
        await pool.query("INSERT INTO pi_durable.projection_offsets VALUES ($1,0,5)", [topic]);
        const admin = {
            fetchTopicOffsets: async () => [{ partition:0,low:"0",high:"20",offset:"20" }],
            fetchTopicOffsetsByTimestamp: async () => [{ partition:0, offset:"20" }],
            deleteTopicRecords: vi.fn(async () => []),
        };
        const client = await pool.connect();
        const original = client.query;
        client.query = new Proxy(original, {
            apply(target, receiver, args) {
                if (args[0] !== "COMMIT") return Reflect.apply(target,receiver,args);
                return Promise.reject(new Error("lost connection"));
            },
        });
        client.release();
        await expect(retainSessionLog(pool,admin,topic,true)).rejects.toThrow("commit outcome is uncertain");
        expect(admin.deleteTopicRecords).not.toHaveBeenCalled();
    });

    it.skipIf(!process.env.PMA_TEST_KAFKA_BROKERS)("protects recent, lagging and untracked partitions on a real broker", async () => {
        const { KafkaJS } = await import("@confluentinc/kafka-javascript");
        const kafka = new KafkaJS.Kafka({ kafkaJS: { brokers: process.env.PMA_TEST_KAFKA_BROKERS!.split(",") } });
        const topic = "gc-" + randomUUID();
        const admin = kafka.admin(), producer = kafka.producer();
        await admin.connect();
        let created = false;
        try {
            await admin.createTopics({ topics: [{ topic, numPartitions: 3, replicationFactor: 3,
                configEntries: [{name:"retention.ms",value:"-1"}, {name:"message.timestamp.type",value:"CreateTime"}],
            }] });
            created = true;
            await producer.connect();
            const now = Date.now();
            await producer.send({ topic, messages: [[10, 8, 7, 1], [9, 8], [10]].flatMap(
                (ages, partition) => ages.map(days => ({ partition, value:"event", timestamp:String(now - days*86400000) })),
            ) });
            await pool.query("INSERT INTO pi_durable.projection_offsets VALUES ($1,0,4),($1,1,1)", [topic]);
            const lows = async () => (await admin.fetchTopicOffsets(topic))
                .sort((a,b) => a.partition-b.partition).map(row => row.low);
            const plan = await retainSessionLog(pool, admin, topic, false, now);
            expect(plan.map(p => p.keepFrom)).toEqual([2,1]);
            expect(await lows()).toEqual(["0","0","0"]);
            await retainSessionLog(pool, admin, topic, true, now);
            expect(await lows()).toEqual(["2","1","0"]);
            await retainSessionLog(pool, admin, topic, true, now);
            expect(await lows()).toEqual(["2","1","0"]);
        } finally {
            await producer.disconnect();
            if (created) await admin.deleteTopics({topics:[topic]});
            await admin.disconnect();
        }
    }, 30000);
});
