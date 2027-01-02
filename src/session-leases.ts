import type { Pool, PoolClient } from "pg";
import { inTransaction } from "./postgres.ts";
import type { SessionRecord } from "./session-log.ts";
import { membersCommitted, type SessionWakeNotifier } from "./session-wake-notifier.ts";
import { turnFromRow, type PlatformTurn, type TurnRow } from "./turn-record.ts";

export const activeAgentReader = `
    FROM pma_platform.sessions s
    JOIN pma_platform.turns t USING(session_id)
    JOIN pma_platform.session_fencing f USING(session_id)
    WHERE s.session_id=$1 AND t.state='running' AND t.lease_id=$2 AND t.lease_until>clock_timestamp()
        AND NOT t.stop_requested AND f.epoch=$3 AND NOT f.epoch_reserved AND pma_platform.available(s)`;

export type SessionLease = Readonly<{ sessionId: string; epoch: string; leaseId: string }>;
export type RenewedProjection = Readonly<{ lease: SessionLease; nextSeq: string; deadline: number }>;
export type TurnClaim = SessionLease & {
    turn: PlatformTurn;
    agentPath: string;
    scheduleEnabled?: boolean;
    environmentSelection?: boolean;
    managed?: { tenant_id: string; assigned_user_id: string };
    projectedNextSeq?: string;
};

export class SessionLeaseLost extends Error {
    constructor(sessionId: string) {
        super("The Pi Session write lease is no longer valid: " + sessionId);
        this.name = "SessionLeaseLost";
    }
}

export const MAX_SESSION_CLAIM_BATCH = 128;
export const MAX_RENEWAL_BATCH = 16;

export async function ensureSessionFencing(client: PoolClient, sessionId: string): Promise<void> {
    await client.query(`
        INSERT INTO pma_platform.session_fencing (session_id,epoch) VALUES ($1,0)
        ON CONFLICT (session_id) DO NOTHING
    `, [sessionId]);
}

export async function lockSessionFencing(client: PoolClient, sessionId: string, initialEpoch: 0 | 1 = 0): Promise<void> {
    // ON CONFLICT holds the Session lock even when the epoch is already initialized.
    await client.query(`
        INSERT INTO pma_platform.session_fencing (session_id,epoch) VALUES ($1,$2)
        ON CONFLICT (session_id) DO UPDATE SET epoch=excluded.epoch
        WHERE session_fencing.epoch < excluded.epoch
    `, [sessionId, initialEpoch]);
}

export async function assertSessionWrite(client: PoolClient, sessionId: string, lease?: SessionLease): Promise<void> {
    if (lease && lease.sessionId !== sessionId) throw new SessionLeaseLost(sessionId);
    const valid = await client.query<{ valid: boolean }>(
        "SELECT pma_platform.turn_writer_is_live($1,$2) AS valid", [sessionId, lease?.leaseId ?? null],
    );
    if (!valid.rows[0]?.valid) throw new SessionLeaseLost(sessionId);
}

export function storageBinding(topic?: string) {
    if (topic !== undefined && !topic.trim()) throw new Error("Missing Kafka topic");
    return topic === undefined ? "postgres" : "kafka:" + topic;
}

const queuedTurns = "SELECT session_id,created_at FROM pma_platform.turns WHERE state='queued'";
// Direct PG recovery also claims abandoned runs. Merge two ordered streams before applying the batch limit.
const expiredTurn = "state='running' AND (lease_id IS NULL OR lease_until<=statement_timestamp())";
const directTurns = `
    (${queuedTurns} ORDER BY created_at,session_id)
    UNION ALL
    (SELECT session_id,created_at FROM pma_platform.turns
     WHERE ${expiredTurn}
     ORDER BY created_at,session_id)
`;

export function claimableTurns(kafka: boolean): string {
    return `
        SELECT t.session_id FROM (${kafka ? queuedTurns : directTurns}) t
        JOIN pma_platform.session_fencing l USING (session_id)
        WHERE l.retired_at IS NULL AND NOT l.epoch_reserved
          AND ${kafka ? "l.epoch>0" : "l.kafka_partition IS NULL"}
          AND (l.storage_binding IS NULL OR l.storage_binding=$2)
    `;
}

export async function pendingKafkaFences(pool: Pool, limit: number, topic: string, after?: string): Promise<SessionRecord[]> {
    const { rows } = await pool.query<{ session_id: string; epoch: string }>(`
        SELECT session_id,epoch+1 AS epoch FROM pma_platform.session_fencing
        WHERE epoch_reserved AND storage_binding=$2 ${after ? "AND session_id > $3" : ""}
        ORDER BY session_id LIMIT $1
    `, [limit, storageBinding(topic), ...(after ? [after] : [])]);
    return rows.map(({ session_id, epoch }) => ({ kind: "fence", sessionId: session_id, epoch }));
}

export type Renewal = { stop: boolean; busy: boolean; projection?: RenewedProjection };
export type RenewalRequest = { lease: TurnClaim; refresh: boolean };

export class SessionLeases {
    private readonly pool: Pool;
    private readonly wake?: SessionWakeNotifier;
    private readonly kafkaTopic?: string;
    readonly durationMs: number;

    constructor(pool: Pool, durationMs: number, wake?: SessionWakeNotifier, kafkaTopic?: string) {
        if (!Number.isSafeInteger(durationMs) || durationMs < 1) throw new Error("Invalid Turn lease duration");
        this.pool = pool;
        this.wake = wake;
        this.kafkaTopic = kafkaTopic;
        this.durationMs = durationMs;
    }

    async claimNext(excludedSessions: readonly string[] = []): Promise<TurnClaim | undefined> {
        return (await this.claimBatch(1, excludedSessions))[0];
    }

    claimBatch(limit: number, excludedSessions: readonly string[] = [], preferredSession?: string): Promise<TurnClaim[]> {
        if (!Number.isSafeInteger(limit) || limit < 1 || limit > MAX_SESSION_CLAIM_BATCH) {
            throw new Error("Invalid Turn claim batch size");
        }
        return this.pool.query<TurnRow & {
            epoch: string; lease_id: string; projected_next_seq: string | null; agent_path: string;
            tenant_id: string | null; assigned_user_id: string | null; schedule_enabled: boolean | null;
            environment_selection: boolean | null;
        }>("SELECT * FROM pma_platform.claim_turns($1,$2,$3,$4,$5)", [
            limit, excludedSessions, preferredSession ?? null, storageBinding(this.kafkaTopic), this.durationMs,
        ]).then(({ rows }) => {
            membersCommitted(this.pool, this.wake, rows.map(row => row.session_id));
            return rows.map(row => ({
                sessionId: row.session_id,
                agentPath: row.agent_path,
                ...(row.tenant_id && row.assigned_user_id ? {
                    scheduleEnabled: row.schedule_enabled === true,
                    environmentSelection: row.environment_selection === true,
                    managed: { tenant_id: row.tenant_id, assigned_user_id: row.assigned_user_id },
                } : {}),
                epoch: row.epoch,
                leaseId: row.lease_id,
                projectedNextSeq: this.kafkaTopic ? row.projected_next_seq ?? undefined : undefined,
                turn: turnFromRow(row),
            }));
        });
    }

    async renewWorker(lease: TurnClaim, refresh: boolean): Promise<Renewal | undefined> {
        const [result] = await this.renewWorkerBatch([{ lease, refresh }]);
        if (result instanceof Error) throw result;
        return result;
    }

    async renewWorkerBatch(group: readonly RenewalRequest[]): Promise<(Renewal | Error | undefined)[]> {
        if (!group.length || group.length > MAX_RENEWAL_BATCH) throw new Error("Invalid Worker renewal batch size");
        const deadline = performance.now() + this.durationMs;
        const { rows } = await this.pool.query<{
            slot: string; must_stop: boolean; next_seq: string | null; busy: boolean;
        }>("SELECT * FROM pma_platform.renew_worker_leases($1,$2,$3,$4,$5,$6,$7)", [
            group.map(j => j.lease.sessionId), group.map(j => j.lease.leaseId),
            group.map(j => j.lease.epoch), group.map(j => j.refresh), group.map(j => !!j.lease.managed),
            storageBinding(this.kafkaTopic), this.durationMs,
        ]);
        const results = new Map(rows.map(row => [Number(row.slot) - 1, row]));
        return group.map(({ lease, refresh }, index) => {
            const row = results.get(index);
            if (!row) return;
            // A corrupt snapshot proof invalidates only this owner, even when its siblings renewed.
            const projection = refresh && !row.busy ? this.projection(lease, deadline, row.next_seq) : undefined;
            if (projection instanceof Error) return projection;
            return { stop: row.must_stop, busy: row.busy, projection };
        });
    }

    async renew(lease: SessionLease): Promise<boolean> {
        return !!await this.updateDeadline(lease, this.durationMs);
    }

    async renewWithProjection(lease: SessionLease): Promise<RenewedProjection | undefined> {
        const deadline = performance.now() + this.durationMs;
        const row = await this.updateDeadline(lease, this.durationMs, true);
        if (!row) return;
        const projection = this.projection(lease, deadline, row.next_seq);
        if (projection instanceof Error) throw projection;
        return projection;
    }

    private projection(lease: SessionLease, deadline: number, nextSeq?: string | null): RenewedProjection | Error {
        if (nextSeq == null) return new Error("Kafka Session metadata missing at renewal");
        return { lease, nextSeq, deadline };
    }

    async expire(lease: SessionLease): Promise<boolean> {
        const expired = !!await this.updateDeadline(lease, 0);
        if (expired) this.wake?.markDirty();
        return expired;
    }

    private updateDeadline(lease: SessionLease, durationMs: number, projection = false) {
        return inTransaction(this.pool, "write", async (client) => {
            const locked = await client.query(`
                SELECT 1 FROM pma_platform.session_fencing WHERE session_id=$1 AND epoch=$2
                    AND NOT epoch_reserved AND storage_binding=$3 FOR NO KEY UPDATE
            `, [lease.sessionId, lease.epoch, storageBinding(this.kafkaTopic)]);
            if (locked.rowCount !== 1) return;
            const changed = await client.query<{ next_seq?: string }>(`
                UPDATE pma_platform.turns SET lease_until=clock_timestamp()+$3::bigint*interval '1 millisecond'
                WHERE session_id=$1 AND lease_id=$2::uuid AND state='running' AND lease_until>clock_timestamp()
                RETURNING ${projection ? "(SELECT next_seq FROM pi_durable.sessions WHERE session_id=$1)" : "NULL"} AS next_seq
            `, [lease.sessionId, lease.leaseId, durationMs]);
            return changed.rows[0];
        });
    }
}
