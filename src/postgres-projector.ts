import { collectCommands, enqueueCommands, type PlatformCommands } from "./platform-command.ts";
import type { Pool, PoolClient } from "pg";
import { projectLive, type LiveVersions } from "./kafka-drafts.ts";
import { applyNativeProjection, canBatchNativeCommit, type NativeCommit } from "./native-projection.ts";
import { inTransaction, SessionQueries } from "./postgres.ts";
import type { SessionRecord } from "./session-log.ts";
import { PostgresStorage } from "./storage.ts";

type ProjectionSession = {
    epoch: string;
    next_seq: string | null;
    kafka_partition: number | null;
    live_versions: LiveVersions;
};
export type ProjectionRecord = Readonly<{ offset: bigint; record: SessionRecord }>;

function acceptCommit(state: ProjectionSession, commands: PlatformCommands, commit: NativeCommit) {
    if (String(commit.seq) !== state.next_seq) throw new Error("Kafka native commit sequence is out of order");
    collectCommands(commands, commit.sessionId, commit.writes);
    state.next_seq = String(BigInt(commit.seq) + 1n);
}

export async function projectionOffsets(pool: Pool, topic: string, partitions: number[]) {
    const positions = new Map<number, bigint>();
    if (partitions.length) {
        const { rows } = await pool.query<{ partition: number; next_offset: string }>(
            "SELECT partition,next_offset FROM pi_durable.projection_offsets WHERE topic=$1 AND partition=ANY($2::int[])",
            [topic, partitions],
        );
        for (const row of rows) positions.set(row.partition, BigInt(row.next_offset));
    }
    return positions;
}

export async function projectionOffset(pool: Pool, topic: string, partition: number): Promise<bigint> {
    const { rows } = await pool.query<{ next_offset: string }>(
        "SELECT next_offset FROM pi_durable.projection_offsets WHERE topic=$1 AND partition=$2",
        [topic, partition],
    );
    return BigInt(rows[0]?.next_offset ?? "0");
}

async function loadSessions(client: PoolClient, topic: string, ids: Set<string>, changed: Map<string, ProjectionSession>) {
    const { rows } = await client.query<ProjectionSession & { session_id: string }>(`
        SELECT f.session_id, f.epoch, s.next_seq, f.kafka_partition, COALESCE((
            SELECT jsonb_object_agg(d.id, latest.version)
            FROM pi_durable.documents d
            LEFT JOIN LATERAL (
                SELECT version FROM pi_durable.document_revisions r
                WHERE (r.session_id,r.document_id)=(d.session_id,d.id) ORDER BY seq DESC LIMIT 1
            ) latest ON true
            WHERE d.session_id=f.session_id AND d.kind='"pi.live"' AND d.scope_kind='conversation'
              AND d.retired_at IS NULL AND pma_platform.native_metadata(d.record)->>'history'='latest'
        ), '{}'::jsonb) AS live_versions
        FROM pma_platform.session_fencing f LEFT JOIN pi_durable.sessions s USING (session_id)
        WHERE f.session_id=ANY($1::uuid[]) AND f.storage_binding='kafka:'||$2`, [[...ids], topic]);
    if (rows.length !== ids.size) throw new Error("Session is not bound to this Kafka topic");
    for (const row of rows) changed.set(row.session_id, row);
}

export class PartitionProjection {
    private readonly pool: Pool;
    private readonly topic: string;
    private readonly partition: number;
    private next: bigint;
    private readonly sessions = new Map<string, ProjectionSession>();

    constructor(pool: Pool, topic: string, partition: number, next: bigint) {
        this.pool = pool;
        this.topic = topic;
        this.partition = partition;
        this.next = next;
    }

    get nextOffset() {
        return this.next;
    }

    async apply(batch: readonly ProjectionRecord[]): Promise<void> {
        if (!batch.length) return;
        const expected = this.next;
        // Stage mutable copies. Neither failed batches nor ambiguous commits may warm the cache.
        const changed = new Map<string, ProjectionSession>();
        const missing = new Set<string>();
        let offset = expected - 1n;
        for (const message of batch) {
            if (message.offset <= offset) throw new Error("Kafka projection batch is out of order");
            offset = message.offset;
            const id = message.record.sessionId;
            if (changed.has(id)) continue;
            const cached = this.sessions.get(id);
            if (cached) changed.set(id, { ...cached, live_versions: { ...cached.live_versions } });
            else missing.add(id);
        }
        const next = offset + 1n;
        await inTransaction(this.pool, "projection", async (client) => {
            const position = [this.topic, this.partition];
            if (expected === 0n) await client.query(
                "INSERT INTO pi_durable.projection_offsets VALUES ($1,$2,0) ON CONFLICT DO NOTHING", position,
            );
            const { rows } = await client.query<{ next_offset: string }>(
                "SELECT next_offset FROM pi_durable.projection_offsets WHERE topic=$1 AND partition=$2 FOR UPDATE",
                position,
            );
            if (rows[0]?.next_offset !== expected.toString()) throw new Error("Kafka projection position changed");
            if (missing.size) await loadSessions(client, this.topic, missing, changed);
            const bindings: { session_id: string; epoch: string }[] = [];
            const commands: PlatformCommands = [];
            const commits: NativeCommit[] = [];
            async function flush() {
                if (bindings.length) {
                    const result = await client.query(`
                        UPDATE pma_platform.session_fencing f SET kafka_partition=$2
                        FROM jsonb_to_recordset($3::jsonb) AS b(session_id uuid, epoch bigint)
                        WHERE f.session_id=b.session_id AND f.epoch=b.epoch AND f.storage_binding='kafka:'||$1
                          AND (f.kafka_partition IS NULL OR f.kafka_partition=$2)`,
                        [...position, JSON.stringify(bindings)]);
                    if (result.rowCount !== bindings.length) throw new Error("Kafka record does not match its Session grant");
                    bindings.length = 0;
                }
                if (!commits.length) return;
                await applyNativeProjection(client, commits);
                commits.length = 0;
            }
            for (const { record } of batch) {
                const db = new SessionQueries(client, record.sessionId);
                const state = changed.get(record.sessionId)!;
                const incoming = BigInt(record.epoch);
                const applied = BigInt(state.epoch);
                if (incoming < applied) continue;
                if (record.kind === "fence") {
                    if (incoming === applied) continue;
                    await flush();
                    const updated = await db.get<{ kafka_partition: number }>(
                        `UPDATE pma_platform.session_fencing
                         SET epoch=$2,epoch_reserved=false,kafka_partition=$3
                         WHERE session_id=$1 AND epoch=$2::bigint-1 AND epoch_reserved
                           AND (kafka_partition IS NULL OR kafka_partition=$3)
                         RETURNING kafka_partition`, record.epoch, this.partition,
                    );
                    if (!updated) throw new Error("Kafka fence does not match its Session reservation");
                    state.epoch = record.epoch;
                    state.kafka_partition = updated.kafka_partition;
                    continue;
                }
                if (incoming !== applied) throw new Error("Kafka writer has no projected fence");
                if (state.next_seq === null) throw new Error("Kafka Session has no native storage");
                if (record.kind === "work_parked") {
                    if (state.kafka_partition !== this.partition) throw new Error("Session handoff changed partition");
                    await flush();
                    await db.run("SELECT pma_platform.park_turn($1,$2,$3,$4)", record.epoch, record.leaseId,
                        record.wakeAt === undefined ? null : new Date(record.wakeAt).toISOString());
                    continue;
                }
                if (state.kafka_partition === null) {
                    bindings.push({ session_id: record.sessionId, epoch: record.epoch });
                    state.kafka_partition = this.partition;
                } else if (state.kafka_partition !== this.partition) throw new Error("Kafka Session partition changed");
                if (record.kind === "tool_group") {
                    // The decoder admits only Task updates. Collect every command before coalescing Task state.
                    const { sessionId, epoch } = record;
                    for (const { seq, nextId, writes } of record.parts) {
                        const commit: NativeCommit = { kind: "commit", sessionId, epoch, seq, nextId, writes };
                        acceptCommit(state, commands, commit);
                        commits.push(commit);
                    }
                    continue;
                }
                acceptCommit(state, commands, record);
                const projected = projectLive(record, state.live_versions);
                if (canBatchNativeCommit(projected)) commits.push(projected);
                else {
                    await flush();
                    await PostgresStorage.writeNativeBatch(db, projected.writes, record.seq, record.nextId);
                }
            }
            await flush();
            if (commands.length) await enqueueCommands(client, commands);
            await client.query(
                "UPDATE pi_durable.projection_offsets SET next_offset=$3 WHERE topic=$1 AND partition=$2",
                [...position, next.toString()],
            );
        });
        this.next = next;
        for (const [id, state] of changed) {
            this.sessions.delete(id);
            this.sessions.set(id, state);
        }
        while (this.sessions.size > 4096) this.sessions.delete(this.sessions.keys().next().value!);
    }
}
