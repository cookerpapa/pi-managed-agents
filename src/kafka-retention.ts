import type { KafkaJS } from "@confluentinc/kafka-javascript";
import type { Pool } from "pg";
import { inTransaction } from "./postgres.ts";

type Admin = Pick<KafkaJS.Admin, "fetchTopicOffsets" | "fetchTopicOffsetsByTimestamp" | "deleteTopicRecords">;
const week = 7 * 24 * 60 * 60 * 1000;

function offset(value: string) {
    if (!/^\d+$/.test(value) || !Number.isSafeInteger(Number(value))) throw new Error("Invalid Kafka recovery offset");
    return Number(value);
}

export async function retainSessionLog(pool: Pool, admin: Admin, topic: string, apply = false, now = Date.now()) {
    if (!topic.trim()) throw new Error("Missing Session log topic");
    if (!Number.isSafeInteger(now) || now <= week) throw new Error("Invalid retention clock");
    const plan = await inTransaction(pool, apply ? "write" : "snapshot", async db => {
        const { rows } = await db.query<{ partition: number; next_offset: string }>(
            "SELECT partition,next_offset FROM pi_durable.projection_offsets WHERE topic=$1 ORDER BY partition", [topic],
        );
        const boundaries = rows.map(row => ({ partition: row.partition, next: offset(row.next_offset) }));
        if (apply && boundaries.length) {
            // A read-only COMMIT need not flush WAL. One real logged update covers the entire preceding snapshot.
            const first = boundaries[0];
            const proof = await db.query(`
                UPDATE pi_durable.projection_offsets SET next_offset=next_offset
                WHERE topic=$1 AND partition=$2 AND next_offset >= $3 AND current_setting('fsync')='on'
            `, [topic, first.partition, first.next]);
            if (proof.rowCount !== 1) throw new Error("Cannot confirm durable projection progress");
        }
        return boundaries;
    });
    if (!plan.length) return [];
    // Kafka returns the log end when there is no record at or after the cutoff.
    const recent = await admin.fetchTopicOffsetsByTimestamp(topic, now - week);
    const partitions = await admin.fetchTopicOffsets(topic);
    const retention = plan.map(p => {
        const bounds = partitions.find(row => row.partition === p.partition);
        if (!bounds || offset(bounds.low) > p.next || offset(bounds.high) < p.next)
            throw new Error("Required Kafka recovery range is unavailable");
        const byTime = recent.find(row => row.partition === p.partition);
        if (!byTime || offset(byTime.offset) < offset(bounds.low) || offset(byTime.offset) > offset(bounds.high))
            throw new Error("Kafka retention time boundary is unavailable");
        return { ...p, keepFrom: Math.min(p.next, offset(byTime.offset)), earliest: offset(bounds.low) };
    });
    const remove = retention.filter(p => p.earliest < p.keepFrom)
        .map(p => ({ partition: p.partition, offset: String(p.keepFrom) }));
    if (apply && remove.length) await admin.deleteTopicRecords({ topic, partitions: remove });
    return retention;
}
