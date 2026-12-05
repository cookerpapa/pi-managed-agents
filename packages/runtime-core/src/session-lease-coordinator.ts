import { databaseTime, type Database } from "@pi-cloud/database";
import { releaseExecutionScope } from "./session-lease-release.ts";
import { transitionWorker } from "@pi-cloud/domain";
import {
  parseControlToSupervisorMessage,
  createExecutionReference,
  parseExecutionReference,
  parseSupervisorToControlMessage,
  type SupervisorHeartbeatAckMessage,
} from "@pi-cloud/protocol";
import { sql, type Kysely, type Transaction, type Selectable } from "kysely";
import type {
  TurnExecutionReference,
  TurnExecutionAuthority,
  TurnExecutionRequest,
  ExecutionAdmissionFacts,
} from "./run-executor.ts";

const DEFAULT_LEASE_DURATION_MS = 60_000;

export type SessionLeaseCoordinatorOptions = {
  database: Kysely<Database>;
  workerId: string;
  clock?: () => Date;
  idGenerator?: () => string;
  leaseDurationMs?: number;
  renewalDatabase?: Kysely<Database>;
  independentSession?: boolean;
};

export type SupervisorHeartbeatIdentity = {
  supervisorId: string;
  bootId: string;
  connectionId: string;
};

export class SessionLeaseCoordinatorError extends Error {
  readonly code: string;
  readonly retryable: boolean;

  constructor(code: string, safeMessage: string, retryable: boolean) {
    super(safeMessage);
    this.name = "SessionLeaseCoordinatorError";
    this.code = code;
    this.retryable = retryable;
  }
}

function positiveInteger(value: number, name: string): number {
  if (!Number.isSafeInteger(value) || value < 1) {
    throw new TypeError(`${name} must be a positive safe integer`);
  }
  return value;
}

function validDate(clock: () => Date): Date {
  const value = clock();
  if (!(value instanceof Date) || Number.isNaN(value.valueOf())) {
    throw new TypeError("ExecutionReference coordinator clock must return a valid Date");
  }
  return value;
}

function safeInteger(value: string | number | bigint, name: string): number {
  const parsed = Number(value);
  if (!Number.isSafeInteger(parsed) || parsed < 0) {
    throw new SessionLeaseCoordinatorError(
      "session_lease_invariant",
      `${name} is outside the supported integer range`,
      false,
    );
  }
  return parsed;
}

type CurrentAssignmentRequest = Pick<
  TurnExecutionRequest,
  "tenantId" | "projectId" | "workspaceId" | "sessionId" | "runId" | "turnId"
>;

export class SessionLeaseCoordinator implements TurnExecutionAuthority {
  readonly #database: Kysely<Database>;
  readonly #renewalDatabase: Kysely<Database>;
  readonly #workerId: string;
  readonly #clock: () => Date;
  readonly #idGenerator: () => string;
  readonly #leaseDurationMs: number;
  readonly #heartbeatConnectionId: string;
  readonly #workColumn: "turn_id" | "run_id";

  constructor(options: SessionLeaseCoordinatorOptions) {
    this.#database = options.database;
    this.#workColumn = options.independentSession ? "turn_id" : "run_id";
    this.#renewalDatabase = options.renewalDatabase ?? options.database;
    this.#workerId = options.workerId;
    this.#clock = options.clock ?? (() => new Date());
    this.#idGenerator = options.idGenerator ?? (() => globalThis.crypto.randomUUID());
    this.#leaseDurationMs = positiveInteger(
      options.leaseDurationMs ?? DEFAULT_LEASE_DURATION_MS,
      "leaseDurationMs",
    );
    // This correlation identity belongs to the direct Worker renewer, never to
    // a registration socket. Transport reconnect cannot renew or revoke leases.
    this.#heartbeatConnectionId = globalThis.crypto.randomUUID();
  }

  get heartbeatIntervalMs(): number {
    return Math.max(1, Math.floor(this.#leaseDurationMs / 3));
  }

  async heartbeatIdentity(): Promise<SupervisorHeartbeatIdentity> {
    const worker = await this.#renewalDatabase
      .selectFrom("workers")
      .select(["supervisor_id", "boot_id", "state"])
      .where("id", "=", this.#workerId)
      .executeTakeFirst();
    if (worker === undefined || worker.state === "terminated") {
      throw new SessionLeaseCoordinatorError(
        "sandbox_unavailable",
        "Heartbeat worker identity is unavailable",
        false,
      );
    }
    return {
      supervisorId: worker.supervisor_id,
      bootId: worker.boot_id,
      connectionId: this.#heartbeatConnectionId,
    };
  }

  async renewFromHeartbeat(value: unknown): Promise<SupervisorHeartbeatAckMessage> {
    const heartbeat = parseSupervisorToControlMessage(value);
    if (heartbeat.type !== "supervisor.heartbeat")
      throw new SessionLeaseCoordinatorError(
        "invalid_heartbeat",
        "Session renewal requires a Worker heartbeat",
        false,
      );
    if (heartbeat.payload.connectionId !== this.#heartbeatConnectionId)
      throw new SessionLeaseCoordinatorError(
        "stale_connection",
        "Worker heartbeat connection is stale",
        false,
      );
    const { renewals, deferrals, now } = await this.#renewalDatabase
      .transaction()
      .execute(async (tx) => {
        const worker = await tx
          .selectFrom("workers")
          .selectAll()
          .where("id", "=", this.#workerId)
          .executeTakeFirst();
        if (
          !worker ||
          worker.supervisor_id !== heartbeat.payload.supervisorId ||
          worker.boot_id !== heartbeat.payload.bootId ||
          worker.max_concurrent_sessions !== heartbeat.payload.maxConcurrentSessions ||
          worker.state !== "ready"
        )
          throw new SessionLeaseCoordinatorError(
            "stale_supervisor",
            "Worker heartbeat identity is stale",
            false,
          );
        // One update per physical Session. Task progress/timeouts are not owner liveness.
        const families = heartbeat.payload.families;
        const locked = families.length
          ? await tx
              .selectFrom("session_leases")
              .select("lease_id")
              .where("worker_id", "=", this.#workerId)
              .where("released_at", "is", null)
              .where(
                "lease_id",
                "in",
                families.map((family) => family.leaseId),
              )
              .orderBy("lease_id")
              .forNoKeyUpdate()
              .skipLocked()
              .execute()
          : [];
        const rows =
          families.length === 0
            ? []
            : (
                await sql<{
                  lease_id: string;
                  fencing_token: string;
                  valid_until: Date | null;
                  renewed_at: Date;
                }>`
        with decision as materialized (select clock_timestamp() as at), reported as (
          select * from jsonb_to_recordset(${JSON.stringify(families)}::jsonb)
            as x("tenantId" uuid,"piSessionId" text,"leaseId" uuid,"writerId" uuid,"fencingToken" bigint)
        ), eligible as materialized (
          select l.lease_id,l.fencing_token from session_leases l, reported p,decision d,workers owner
         where l.lease_id=p."leaseId" and l.tenant_id=p."tenantId" and l.pi_session_id=p."piSessionId"
           and l.lease_id=p."writerId" and l.fencing_token=p."fencingToken" and l.worker_id=${this.#workerId}::uuid
           and l.valid_until>d.at and l.released_at is null
           and owner.id=l.worker_id and owner.state='ready'
           and l.writer_failed_at is null and l.writer_sealed_at is null
        ), renewed as (
          update session_leases l set valid_until=d.at + ${this.#leaseDurationMs} * interval '1 millisecond', renewed_at=d.at
          from eligible e, decision d where l.lease_id=e.lease_id
            and l.lease_id=any(${locked.map((row) => row.lease_id)}::uuid[])
          returning l.lease_id,l.valid_until
        ) select e.lease_id,e.fencing_token,r.valid_until,d.at as renewed_at
          from eligible e cross join decision d left join renewed r on r.lease_id=e.lease_id
      `.execute(tx)
              ).rows;
        const now = rows[0]?.renewed_at ?? (await databaseTime(tx));
        return {
          now,
          renewals: rows.flatMap((r) =>
            r.valid_until === null
              ? []
              : [
                  {
                    leaseId: r.lease_id,
                    fencingToken: Number(r.fencing_token),
                    validUntil: r.valid_until.toISOString(),
                  },
                ],
          ),
          deferrals: rows
            .filter((r) => r.valid_until === null)
            .map((r) => ({
              leaseId: r.lease_id,
              fencingToken: Number(r.fencing_token),
            })),
        };
      });
    const ack = parseControlToSupervisorMessage({
      protocolVersion: 1,
      messageId: this.#idGenerator(),
      sentAt: now.toISOString(),
      type: "supervisor.heartbeat.ack",
      payload: {
        acknowledgedMessageId: heartbeat.messageId,
        connectionId: heartbeat.payload.connectionId,
        familyLeaseRenewals: renewals,
        familyLeaseDeferrals: deferrals,
      },
    });
    if (ack.type !== "supervisor.heartbeat.ack")
      throw new Error("Invalid heartbeat acknowledgement");
    return ack;
  }

  async quarantineWorker(): Promise<void> {
    const now = validDate(this.#clock);
    await this.#renewalDatabase.transaction().execute(async (transaction) => {
      const worker = await transaction
        .selectFrom("workers")
        .select(["state"])
        .where("id", "=", this.#workerId)
        .forNoKeyUpdate()
        .executeTakeFirst();
      if (worker === undefined || worker.state === "failed" || worker.state === "terminated") {
        return;
      }
      await transaction
        .updateTable("workers")
        .set({ state: transitionWorker(worker.state, "failed"), updated_at: now })
        .where("id", "=", this.#workerId)
        .where("state", "=", worker.state)
        .executeTakeFirstOrThrow();
    });
  }

  /** SQL only; production admission supplies the claim transaction. */
  async acquireInTransaction(
    tx: Transaction<Database>,
    request: TurnExecutionRequest,
    facts: ExecutionAdmissionFacts,
    mark: (stage: string) => void = () => {},
  ): Promise<TurnExecutionReference> {
    const session = await tx
      .selectFrom("sessions")
      .selectAll()
      .where("id", "=", request.sessionId)
      .forUpdate()
      .executeTakeFirst();
    if (
      !session ||
      session.tenant_id !== request.tenantId ||
      session.project_id !== request.projectId ||
      session.workspace_id !== request.workspaceId ||
      session.pi_session_id !== request.piSessionId
    )
      throw new SessionLeaseCoordinatorError(
        "session_unavailable",
        "Session is unavailable for execution",
        false,
      );
    if (!["cold", "idle"].includes(session.state))
      throw new SessionLeaseCoordinatorError(
        "invalid_state",
        "Session is not ready for execution",
        true,
      );
    mark("lease_session_lock");
    const lease = await this.grantLockedPhysicalSession(
      tx,
      request.tenantId,
      request.piSessionId,
      facts.physical.leaseEpoch,
      mark,
    );
    return {
      executionReference: createExecutionReference(
        lease.lease_id,
        request.runId,
        Number(lease.fencing_token),
      ),
    };
  }

  /** Caller owns the locked physical Session row and admits the Turn in this
   * transaction. Shared by the normal Run executor and the segmented candidate. */
  async grantLockedPhysicalSession(
    tx: Transaction<Database>,
    tenantId: string,
    piSessionId: string,
    leaseEpoch: string | number,
    mark: (stage: string) => void = () => {},
  ) {
    const worker = await tx
      .selectFrom("workers")
      .selectAll()
      .where("id", "=", this.#workerId)
      .forShare()
      .executeTakeFirst();
    if (!worker || worker.state !== "ready")
      throw new SessionLeaseCoordinatorError("sandbox_unavailable", "Worker is unavailable", true);
    mark("lease_worker_lock");
    const existing = await tx
      .selectFrom("session_leases")
      .selectAll()
      .where("tenant_id", "=", tenantId)
      .where("pi_session_id", "=", piSessionId)
      .where("released_at", "is", null)
      .forNoKeyUpdate()
      .executeTakeFirst();
    if (existing)
      throw new SessionLeaseCoordinatorError(
        "session_lease_conflict",
        "Previous Session owner must finish closure before takeover",
        true,
      );

    mark("lease_read");
    const epoch = Number(leaseEpoch) + 1;
    if (!Number.isSafeInteger(epoch)) throw new Error("Session execution epoch exhausted");
    const created = await sql<Selectable<Database["session_leases"]>>`with advanced_epoch as (
        update pi_sessions set lease_epoch=${epoch}
          where tenant_id=${tenantId}::uuid and id=${piSessionId}
            and lease_epoch=${leaseEpoch}::bigint returning id
      ) insert into session_leases(tenant_id,pi_session_id,lease_id,worker_id,
          fencing_token,valid_until,acquired_at,renewed_at)
        select ${tenantId}::uuid,id,${this.#idGenerator()}::uuid,${worker.id}::uuid,
          ${epoch},
          clock_timestamp()+${this.#leaseDurationMs}*interval '1 millisecond',
          clock_timestamp(),clock_timestamp() from advanced_epoch
        returning *`.execute(tx);
    const lease = created.rows[0];
    if (!lease)
      throw new SessionLeaseCoordinatorError(
        "session_lease_invariant",
        "Locked Session epoch changed during admission",
        false,
      );
    mark("lease_write");
    return lease;
  }

  /** The caller has locked the ready Worker and its eligible logical Sessions
   * and reserved capacity in this transaction. An existing physical owner,
   * including one awaiting its seal, prevents a grant for the entire batch. */
  async grantPhysicalSessionBatch(
    tx: Transaction<Database>,
    sessions: readonly { tenantId: string; sessionId: string }[],
  ) {
    const tenants = sessions.map((s) => s.tenantId);
    const ids = sessions.map((s) => s.sessionId);
    const writers = sessions.map(() => this.#idGenerator());
    // A separate statement makes newly initialized rows visible to the epoch update.
    await sql`insert into pi_sessions(tenant_id,id)
      select tenant,id from unnest(${tenants}::uuid[],${ids}::text[]) as s(tenant,id)
      order by tenant,id on conflict(tenant_id,id) do nothing`.execute(tx);
    const { rows } = await sql<{ lease_id: string; fencing_token: string | number }>`
      with requested(tenant,id,writer) as materialized (
        select * from unnest(${tenants}::uuid[],${ids}::text[],${writers}::uuid[])
      ), advanced as (
        update pi_sessions p set lease_epoch=p.lease_epoch+1
        from requested s where p.tenant_id=s.tenant and p.id=s.id
          and p.lease_epoch<9007199254740991
          and not exists(select from session_leases l where l.tenant_id=p.tenant_id
            and l.pi_session_id=p.id and l.released_at is null)
        returning p.tenant_id,p.id,p.lease_epoch,s.writer
      ) insert into session_leases(tenant_id,pi_session_id,lease_id,worker_id,
        fencing_token,valid_until,acquired_at,renewed_at)
        select tenant_id,id,writer,${this.#workerId}::uuid,lease_epoch,
          clock_timestamp()+${this.#leaseDurationMs}*interval '1 millisecond',
          clock_timestamp(),clock_timestamp() from advanced
        returning lease_id,fencing_token`.execute(tx);
    if (rows.length !== sessions.length)
      throw new SessionLeaseCoordinatorError(
        "session_lease_conflict",
        "Could not grant every reserved Session",
        true,
      );
    // UPDATE/RETURNING order is independent of the scheduler's priority order.
    const byWriter = new Map(rows.map((row) => [row.lease_id, row]));
    return writers.map((id) => byWriter.get(id)!);
  }

  async assertCurrent(
    transaction: Transaction<Database>,
    request: TurnExecutionRequest,
    acknowledgement: TurnExecutionReference,
  ): Promise<void> {
    await this.#currentGrant(transaction, request, acknowledgement, true);
  }

  async assertCurrentOrExpired(
    transaction: Transaction<Database>,
    request: TurnExecutionRequest,
    acknowledgement: TurnExecutionReference,
  ): Promise<void> {
    await this.#currentGrant(transaction, request, acknowledgement, false);
  }

  async assertCurrentGrant(
    request: TurnExecutionRequest,
    acknowledgement: TurnExecutionReference,
  ): Promise<void> {
    await this.#database.transaction().execute(async (transaction) => {
      await this.#currentGrant(transaction, request, acknowledgement, true);
    });
  }

  async currentAssignment(request: CurrentAssignmentRequest): Promise<TurnExecutionReference> {
    return this.#database.transaction().execute(async (transaction) => {
      const session = await transaction
        .selectFrom("sessions")
        .select(["tenant_id", "project_id", "workspace_id", "state"])
        .where("id", "=", request.sessionId)
        .forUpdate()
        .executeTakeFirst();
      if (
        session === undefined ||
        session.tenant_id !== request.tenantId ||
        session.project_id !== request.projectId ||
        session.workspace_id !== request.workspaceId
      ) {
        throw new SessionLeaseCoordinatorError(
          "session_unavailable",
          "Session is unavailable for cancellation",
          false,
        );
      }
      if (session.state !== "running") {
        throw new SessionLeaseCoordinatorError(
          "invalid_state",
          "Session no longer has an active execution to cancel",
          false,
        );
      }

      const grant = await transaction
        .selectFrom("active_execution_scopes")
        .select([
          "tenant_id",
          "project_id",
          "workspace_id",
          "worker_id",
          "lease_id",
          "fencing_token",
          "turn_id",
        ])
        .where(this.#workColumn, "=", request.runId)
        .where("session_id", "=", request.sessionId)
        .where("valid_until", ">", sql<Date>`clock_timestamp()`)
        .executeTakeFirst();
      const generation =
        grant === undefined
          ? -1
          : safeInteger(grant.fencing_token, "ExecutionReference fencing token");
      if (
        grant === undefined ||
        grant.worker_id !== this.#workerId ||
        grant.tenant_id !== request.tenantId ||
        grant.project_id !== request.projectId ||
        grant.workspace_id !== request.workspaceId ||
        grant.turn_id !== request.turnId
      ) {
        throw new SessionLeaseCoordinatorError(
          "stale_session_lease",
          "ExecutionReference is stale",
          false,
        );
      }
      return {
        executionReference: createExecutionReference(grant.lease_id, request.runId, generation),
      };
    });
  }

  async releaseCurrent(
    transaction: Transaction<Database>,
    request: TurnExecutionRequest,
    acknowledgement: TurnExecutionReference,
    now: Date,
  ): Promise<void> {
    await this.#currentGrant(transaction, request, acknowledgement, false);
    const identity = parseExecutionReference(acknowledgement.executionReference);
    await releaseExecutionScope(transaction, {
      tenantId: request.tenantId,
      runId: identity.runId,
      leaseId: identity.leaseId,
      fencingToken: identity.fencingToken,
      now,
    });
  }

  async #currentGrant(
    transaction: Transaction<Database>,
    request: TurnExecutionRequest,
    acknowledgement: TurnExecutionReference,
    requireUnexpired: boolean,
  ) {
    const identity = parseExecutionReference(acknowledgement.executionReference);
    if (identity.runId !== request.runId) {
      throw new SessionLeaseCoordinatorError(
        "stale_session_lease",
        "ExecutionReference belongs to another Run execution",
        false,
      );
    }
    await transaction
      .selectFrom("session_leases")
      .select("lease_id")
      .where("lease_id", "=", identity.leaseId)
      .forKeyShare()
      .executeTakeFirst();
    const grant = await transaction
      .selectFrom("active_execution_scopes")
      .select([
        "tenant_id",
        "project_id",
        "workspace_id",
        "worker_id",
        "lease_id",
        "fencing_token",
        "turn_id",
      ])
      .where(this.#workColumn, "=", request.runId)
      .where("session_id", "=", request.sessionId)
      .where("lease_id", "=", identity.leaseId)
      .where("fencing_token", "=", String(identity.fencingToken))
      .where(sql<boolean>`(${!requireUnexpired} or valid_until > clock_timestamp())`)
      .executeTakeFirst();
    if (
      grant === undefined ||
      grant.tenant_id !== request.tenantId ||
      grant.project_id !== request.projectId ||
      grant.workspace_id !== request.workspaceId ||
      grant.turn_id !== request.turnId ||
      grant.worker_id !== this.#workerId
    ) {
      throw new SessionLeaseCoordinatorError(
        "stale_session_lease",
        "ExecutionReference is stale",
        false,
      );
    }
    return grant;
  }
}
