import { readFile } from "node:fs/promises";
import { parseArgs } from "node:util";
import type { Message } from "@confluentinc/kafka-javascript";
import type { Pool } from "pg";
import { Value } from "typebox/value";
import { modelName, priceBook, UsageError, usageRows, utc, uuid, type UsageMessage } from "./model-usage.ts";
import { inTransaction } from "./postgres.ts";

type Book = ReturnType<typeof priceBook>;

export async function installMetering(pool: Pool) {
    const ddl = await readFile(new URL("./metering.sql", import.meta.url), "utf8");
    await inTransaction(pool, "write", async db => {
        await db.query("SELECT pg_advisory_xact_lock(795281,2)");
        await db.query(ddl);
    });
}

export async function storeUsage(pool: Pool, messages: readonly UsageMessage[], book: Book) {
    const rows = usageRows(messages, book);
    return inTransaction(pool, "write", async db => {
        const result = await db.query<{ disputed: boolean }>(`
            INSERT INTO pma_metering.model_usage AS stored
            SELECT * FROM jsonb_populate_recordset(NULL::pma_metering.model_usage,$1) ORDER BY id
            ON CONFLICT (id) DO UPDATE SET disputed=true
                WHERE NOT stored.disputed AND (excluded.disputed OR stored.event<>excluded.event)
            RETURNING disputed`, [JSON.stringify(rows)]);
        return result.rows.filter(row => row.disputed).length;
    });
}

export async function runMetering(options: {
    pool: Pool; brokers: string; topic: string; book: Book; signal: AbortSignal;
}) {
    const { pool, brokers, topic, book, signal } = options;
    // Installing indexes during consumer startup can block other writers.
    try {
        await pool.query("SELECT id,event,price,pico_usd,disputed FROM pma_metering.model_usage LIMIT 0");
    } catch (error) {
        if (error && typeof error === "object" && "code" in error && (error.code === "42P01" || error.code === "42703"))
            throw new UsageError("Run migrate-metering before starting the usage consumer");
        throw error;
    }
    const { default: kafka } = await import("@confluentinc/kafka-javascript");
    const consumer = new kafka.KafkaConsumer({
        "metadata.broker.list": brokers, "group.id": "pma-metering-" + topic,
        "enable.auto.commit": false, "enable.auto.offset.store": false, "auto.offset.reset": "earliest",
        "allow.auto.create.topics": false, "isolation.level": "read_committed",
        "queued.max.messages.kbytes": 8192, "fetch.wait.max.ms": 100,
        "session.timeout.ms": 10000, "heartbeat.interval.ms": 3000,
    });
    let fatal = false;
    consumer.on("event.error", e => { if (e.isFatal) fatal = true; });
    try {
        await new Promise<void>((resolve, reject) => consumer.connect(undefined, e => e ? reject(e) : resolve()));
        consumer.subscribe([topic]);
        function read(count: number, timeout: number) {
            consumer.setDefaultConsumeTimeout(timeout);
            return new Promise<Message[]>((resolve, reject) =>
                consumer.consume(count, (error, rows) => error ? reject(error) : resolve(rows)));
        }
        while (!signal.aborted) {
            if (fatal) throw new UsageError("Usage consumer stopped");
            // The binding applies its timeout per record. Do not wait for 255 more arrivals.
            const batch = await read(1, 200);
            if (!batch.length) continue;
            if (!signal.aborted) batch.push(...await read(255, 0));
            const disputed = await storeUsage(pool, batch, book);
            if (disputed) console.warn("New conflicting usage identities", disputed);
            const next = new Map<number, number>();
            for (const { partition, offset } of batch) next.set(partition, offset + 1);
            consumer.commitSync(Array.from(next, ([partition, offset]) => ({ topic, partition, offset })));
        }
    } finally {
        if (consumer.isConnected()) await new Promise<void>(done => consumer.disconnect(() => done()));
    }
}

export async function usageReport(pool: Pool, args: string[]) {
    const arg = { type: "string" } as const;
    const { values: { tenant, from, to, user, session, model } } = parseArgs({
        args, options: { tenant: arg, from: arg, to: arg, user: arg, session: arg, model: arg },
    });
    if (!Value.Check(uuid, tenant) || !from || !to || utc(from) >= utc(to) ||
        (user !== undefined && !Value.Check(uuid, user)) || (session !== undefined && !Value.Check(uuid, session)) ||
        (model !== undefined && !Value.Check(modelName, model))) throw new UsageError("Expected --tenant, --from and --to with valid filters");
    const result = await pool.query(`
        WITH selected AS (
            SELECT event->>'provider' AS provider, coalesce(event->>'response_model',event->>'model') AS model,
                event->>'purpose' AS purpose, event->>'outcome' AS outcome, price->>'from' AS revision,
                NOT disputed AND event->>'type'='model.attempt' AS attempt,
                NOT disputed AND event->>'type'='model.interrupted' AS interrupted,
                nullif(event->'usage','null'::jsonb) AS u, pico_usd, disputed
            FROM pma_metering.model_usage
            WHERE event->>'tenant_id'=$1 AND (event->>'observed_at_ms')::bigint >= $2
              AND (event->>'observed_at_ms')::bigint < $3
              AND ($4::text IS NULL OR event->>'user_id'=$4)
              AND ($5::text IS NULL OR event->>'session_id'=$5)
        )
        SELECT provider,model,purpose,revision,
            count(*) FILTER (WHERE attempt) AS attempts,
            count(*) FILTER (WHERE attempt AND outcome='failed') AS failed,
            count(*) FILTER (WHERE interrupted) AS interruptions,
            count(*) FILTER (WHERE disputed) AS disputed,
            count(*) FILTER (WHERE attempt AND u IS NULL) AS missing_usage,
            count(*) FILTER (WHERE attempt AND u IS NOT NULL AND pico_usd IS NULL) AS unpriced,
            count(*) FILTER (WHERE attempt AND pico_usd IS NOT NULL) AS priced,
            sum((u->>'input')::bigint) FILTER (WHERE attempt) AS input_tokens,
            sum((u->>'output')::bigint) FILTER (WHERE attempt) AS output_tokens,
            sum(coalesce((u->>'cache_read')::bigint,(u->>'cached')::bigint)) FILTER (WHERE attempt) AS cached_tokens,
            sum(coalesce(nullif((u->>'total')::bigint,0),(u->>'input')::bigint+(u->>'output')::bigint))
                FILTER (WHERE attempt) AS known_tokens,
            sum(pico_usd) FILTER (WHERE attempt) * 0.000000000001 AS estimated_usd
        FROM selected WHERE $6::text IS NULL OR model=$6
        GROUP BY provider, model, purpose, revision ORDER BY provider, model, purpose, revision`,
        [tenant.toLowerCase(), utc(from), utc(to), user?.toLowerCase(), session?.toLowerCase(), model]);
    return result.rows;
}
