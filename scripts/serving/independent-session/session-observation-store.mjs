import { sql } from "kysely";

// Ownership follows the routing decision of the observer service. The database
// assigns the term and decides whether a previous owner's deadline has passed.
export class SessionObservationStore {
  constructor(db) {
    this.db = db;
  }

  async heartbeat(sourceId, replicaId, lifetimeMs) {
    return this.db.transaction().execute(async (tx) => {
      await sql`insert into session_observer_replicas(source_id,replica_id,valid_until)
        values(${sourceId},${replicaId}::uuid,clock_timestamp() + ${lifetimeMs}::int * interval '1 millisecond')
        on conflict(source_id,replica_id) do update set valid_until=excluded.valid_until`.execute(
        tx,
      );
      const { rows } = await sql`select replica_id as id from session_observer_replicas
        where source_id=${sourceId} and valid_until>clock_timestamp()
        order by replica_id`.execute(tx);
      return rows.map((row) => row.id);
    });
  }

  async removeReplica(sourceId, replicaId) {
    await sql`delete from session_observer_replicas
      where source_id=${sourceId} and (replica_id=${replicaId}::uuid or valid_until<=clock_timestamp())`.execute(
      this.db,
    );
  }

  async acquire(sourceId, partition, ownerId, lifetimeMs) {
    return this.db.transaction().execute(async (tx) => {
      await sql`set local synchronous_commit=on`.execute(tx);
      const {
        rows: [owner],
      } = await sql`
        insert into session_observer_partitions as p(source_id, partition, owner_id, term, valid_until)
        values(${sourceId}, ${partition}, ${ownerId}::uuid, 1,
          clock_timestamp() + ${lifetimeMs}::int * interval '1 millisecond')
        on conflict(source_id,partition) do update
          set owner_id=excluded.owner_id, term=p.term+1,
            valid_until=clock_timestamp() + ${lifetimeMs}::int * interval '1 millisecond'
          where p.valid_until <= clock_timestamp()
        returning source_id as "sourceId",partition,owner_id as "ownerId",term::text,valid_until as "validUntil"
      `.execute(tx);
      return owner;
    });
  }

  async renew(owner, lifetimeMs) {
    const {
      rows: [row],
    } = await sql`
      update session_observer_partitions
      set valid_until=clock_timestamp() + ${lifetimeMs}::int * interval '1 millisecond'
      where source_id=${owner.sourceId} and partition=${owner.partition}
        and owner_id=${owner.ownerId}::uuid and term=${owner.term}::bigint
        and valid_until>clock_timestamp()
      returning valid_until as "validUntil"
    `.execute(this.db);
    return row?.validUntil;
  }

  async release(owner) {
    await sql`
      update session_observer_partitions set valid_until=clock_timestamp()
      where source_id=${owner.sourceId} and partition=${owner.partition}
        and owner_id=${owner.ownerId}::uuid and term=${owner.term}::bigint
    `.execute(this.db);
  }

  async position(owner, { tenantId, sessionId }) {
    const {
      rows: [position],
    } = await sql`
      select source_offset::text as offset,ordinal from session_observation_positions
      where source_id=${owner.sourceId} and partition=${owner.partition}
        and tenant_id=${tenantId}::uuid and session_id=${sessionId}::uuid
    `.execute(this.db);
    return position ?? null;
  }

  async #ownsTerm(tx, owner, databaseStart) {
    const { rows } = await sql`
      select term from session_observer_partitions
      where source_id=${owner.sourceId} and partition=${owner.partition}
        and owner_id=${owner.ownerId}::uuid and term=${owner.term}::bigint
        and valid_until>clock_timestamp()
        and (extract(epoch from pg_postmaster_start_time()) * 1000000)::bigint::text=${databaseStart}
      for share
    `.execute(tx);
    return rows.length === 1;
  }

  async workspaceAttempt(owner, session, expected, fact, databaseStart) {
    const offset = BigInt(fact.offset);
    if (
      expected &&
      (offset < BigInt(expected.offset) ||
        (offset === BigInt(expected.offset) && fact.ordinal <= expected.ordinal))
    )
      return;
    const op = fact.command.operation;
    return this.db.transaction().execute(async (tx) => {
      await sql`set local synchronous_commit=on`.execute(tx);
      await sql`set local lock_timeout='500ms'`.execute(tx);
      if (!(await this.#ownsTerm(tx, owner, databaseStart))) return;
      const {
        rows: [position],
      } = await sql`
        select source_offset::text as offset,ordinal from session_observation_positions
        where source_id=${owner.sourceId} and partition=${owner.partition}
          and tenant_id=${session.tenantId}::uuid and session_id=${session.sessionId}::uuid
        for update
      `.execute(tx);
      if (position?.offset !== expected?.offset || position?.ordinal !== expected?.ordinal) return;
      const {
        rows: [attempt],
      } = await sql`
        insert into session_workspace_handoffs as h(source_id,partition,tenant_id,session_id,
          source_offset,ordinal,operation_id,deadline_at,attempts,failure)
        values(${owner.sourceId},${owner.partition},${session.tenantId}::uuid,${session.sessionId}::uuid,
          ${fact.offset}::bigint,${fact.ordinal},${op.operationId}::uuid,${op.reply.deadlineAt}::bigint,1,
          case when ${op.reply.deadlineAt}::bigint<=extract(epoch from clock_timestamp())*1000 then
            jsonb_build_object('code','tool_execution_not_started','effect','not_started',
              'message','The Guest dispatch deadline elapsed before submission.') end)
        on conflict(source_id,partition,tenant_id,session_id) do update
        set attempts=case when h.failure is null and h.attempts<3
          and h.deadline_at>extract(epoch from clock_timestamp())*1000 then h.attempts+1 else h.attempts end,
          failure=coalesce(h.failure,case when h.attempts>=3 or h.deadline_at<=extract(epoch from clock_timestamp())*1000 then
            case when h.guest_key is null then jsonb_build_object('code','tool_execution_not_started',
              'effect','not_started','message','The tool could not be submitted within its dispatch budget.')
            else jsonb_build_object('code','tool_operation_outcome_unknown','effect','unknown',
              'message','The original Guest did not confirm admission. Inspect effects before repeating the operation.')
            end end)
        where h.source_offset=excluded.source_offset and h.ordinal=excluded.ordinal
          and h.operation_id=excluded.operation_id and h.deadline_at=excluded.deadline_at
        returning attempts,failure
      `.execute(tx);
      if (!attempt) throw Error("Conflicting pending Workspace handoff");
      return attempt;
    });
  }

  finishWorkspace(tx, owner, session, fact) {
    return sql`delete from session_workspace_handoffs where source_id=${owner.sourceId}
      and partition=${owner.partition} and tenant_id=${session.tenantId}::uuid
      and session_id=${session.sessionId}::uuid and source_offset=${fact.offset}::bigint
      and ordinal=${fact.ordinal} and operation_id=${fact.command.operation.operationId}::uuid`.execute(
      tx,
    );
  }

  async advance(owner, session, expected, next, databaseStart, settle) {
    return this.db.transaction().execute(async (tx) => {
      await sql`set local synchronous_commit=on`.execute(tx);
      await sql`set local lock_timeout='500ms'`.execute(tx);
      if (!(await this.#ownsTerm(tx, owner, databaseStart))) return false;
      const {
        rows: [position],
      } =
        expected === null
          ? await sql`
          insert into session_observation_positions(source_id,partition,tenant_id,session_id,source_offset,ordinal)
          values(${owner.sourceId},${owner.partition},${session.tenantId}::uuid,${session.sessionId}::uuid,${next.offset}::bigint,${next.ordinal})
          on conflict do nothing returning ordinal
        `.execute(tx)
          : await sql`
          update session_observation_positions set source_offset=${next.offset}::bigint,ordinal=${next.ordinal}
          where source_id=${owner.sourceId} and partition=${owner.partition}
            and tenant_id=${session.tenantId}::uuid and session_id=${session.sessionId}::uuid
            and (source_offset,ordinal)=(${expected.offset}::bigint,${expected.ordinal})
            and (source_offset,ordinal)<(${next.offset}::bigint,${next.ordinal})
          returning ordinal
        `.execute(tx);
      if (!position) return false;
      await settle?.(tx);
      return true;
    });
  }
}
