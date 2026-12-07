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

  async advance(owner, session, expected, next, databaseStart, settle) {
    return this.db.transaction().execute(async (tx) => {
      await sql`set local synchronous_commit=on`.execute(tx);
      await sql`set local lock_timeout='500ms'`.execute(tx);
      const {
        rows: [authority],
      } = await sql`
        select term from session_observer_partitions
        where source_id=${owner.sourceId} and partition=${owner.partition}
          and owner_id=${owner.ownerId}::uuid and term=${owner.term}::bigint
          and valid_until>clock_timestamp()
          and (extract(epoch from pg_postmaster_start_time()) * 1000000)::bigint::text=${databaseStart}
        for share
      `.execute(tx);
      if (!authority) return false;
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
