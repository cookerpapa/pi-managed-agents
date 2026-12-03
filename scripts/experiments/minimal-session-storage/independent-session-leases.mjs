import { installForkSql } from "./fork-sql.mjs";
import { lockMailboxHeads, openMailboxTurns } from "./mailbox-claims.mjs";
import { installPhysicalTurnProjection } from "./ready-projection-sql.mjs";
// Ownership adapter for the #52 segmented Run queue. Public Worker identities,
// renewable leases and the on-disk epoch are the same ones the serving coordinator uses.
import { homedir } from "node:os";
import { join } from "node:path";
import { SegmentWarmHistory } from "./segment-warm-history.mjs";
import { SteerHint } from "./steer-hint.mjs";
import { connectSegmentWorker } from "./segment-wake.mjs";
import { randomUUID } from "node:crypto";
import { setTimeout as delay } from "node:timers/promises";
import { readFile } from "node:fs/promises";
import { sql } from "kysely";
import { SessionLeaseCoordinator } from "@pi-cloud/runtime-core/session-lease-coordinator";
import {
  InactiveSessionLeaseError,
  PostgresSessionLeaseObserver,
} from "../../../packages/pi-session-postgres/src/postgres-session-lease-observer.ts";
import { kafkaProducerLane } from "@pi-cloud/runtime-core/kafka-accepted-fact";

export function createUnsettledTurnIndex(db, concurrently = false) {
  return db.query(`create index ${concurrently ? "concurrently " : ""}turns_unsettled_by_session
    on turns(tenant_id,session_id,mailbox_position)
    where state not in ('completed','failed','timed_out','cancelled')
       or (output_seal_id is not null and output_sealed_at is null)`);
}

export async function installIndependentSessionLeases(db) {
  for (const file of [
    "subagent-deliveries.sql",
    "independent-session-leases.sql",
    "turn-snapshots.sql",
    "turn-history-layout.sql",
  ])
    await db.query(await readFile(new URL(file, import.meta.url), "utf8"));
  await installWriterHistory(db);
  await installDisplayHistory(db);
  await installDisplayReadLayout(db);
  await installCatalogHistory(db);
  await db.query(await readFile(new URL("session-inputs.sql", import.meta.url), "utf8"));
  await installSerialInbox(db);
  await createUnsettledTurnIndex(db);
  await installCacheLocality(db);
  await installTurnQueue(db);
  await installMailboxClaims(db);
  await installCompactMail(db);
  await installRetainedProjection(db);
  await retireCompactAggregate(db);
  await installWebHistory(db);
  await installSettledHistoryBoundary(db);
  await retireTurnHistoryHead(db);
  await db.query("alter table turns drop column native_work_handoff");
  await installSealSettlement(db);
  await installSessionMailBoundaries(db);
  await installRetiredFlowFence(db);
}

// The controller already locks a quiescent Session when it changes its writable Flow.
// All epochs issued up to this cut have closed. Keep that fact with the logical
// Session, including when a Fork is the last owner of the old message rows.
export async function installRetiredFlowFence(db) {
  await db.query(`alter table sessions add column if not exists retired_flow_fence bigint not null default 0 check(retired_flow_fence>=0);
    create or replace function preserve_retired_flow_fence() returns trigger language plpgsql set search_path from current as $$
    declare issued bigint;
    begin
      select lease_epoch into issued from public.pi_sessions where tenant_id=old.tenant_id and id=old.id::text for update;
      if exists(select from public.session_leases where tenant_id=old.tenant_id and pi_session_id=old.id::text and released_at is null) then
        raise exception 'Cannot retire a Flow with an open writer' using errcode='PZ004';
      end if;
      new.retired_flow_fence:=greatest(old.retired_flow_fence,new.retired_flow_fence,coalesce(issued,0));
      return new;
    end $$;
    create or replace trigger preserve_retired_flow_fence before update of flow_id on sessions
      for each row when (old.flow_id is distinct from new.flow_id) execute function preserve_retired_flow_fence();`);
}

export async function installSessionMailBoundaries(db) {
  await db.query(await readFile(new URL("session-mail-boundaries.sql", import.meta.url), "utf8"));
}

export async function installSealSettlement(db) {
  await db.query(await readFile(new URL("seal-settlement.sql", import.meta.url), "utf8"));
}

/** A drained predecessor only exposes the last observed status of old commands.
 * Preserve that status without inventing native or Kafka positions for the import. */
export async function retireCompactAggregate(db) {
  const old = await db.query(
    "select from pg_attribute where attrelid='turns'::regclass and attname='root_compacts' and not attisdropped",
  );
  if (!old.rowCount) return;
  await db.query(`insert into messages(tenant_id,pi_session_id,run_id,conversation_id,compact_task_id,role,content)
    select m.tenant_id,m.pi_session_id,m.run_id,m.conversation_id,(m.content::jsonb->>'taskId')::bigint,
      fact.role,jsonb_build_object('seq',t.root_compacts->'seq','record',fact.record)::text
    from messages m join turns t on t.tenant_id=m.tenant_id and t.id=m.run_id and t.session_id=m.pi_session_id
    cross join lateral(select t.root_compacts->'tasks'->(m.content::jsonb->>'taskId') as task) j
    cross join lateral(values ('pma.compact-task',j.task),
      ('pma.compact-submission',t.root_compacts->'submissions'->(j.task#>>'{state,outcome,result,submissionId}'))) as fact(role,record)
    where m.compact_request_id is not null and jsonb_typeof(fact.record)='object'`);
  await db.query(`do $$ begin
    if exists(select from messages m where m.compact_request_id is not null and not exists(
      select from messages z where z.tenant_id=m.tenant_id and z.pi_session_id=m.pi_session_id
        and z.run_id=m.run_id and z.compact_task_id=(m.content::jsonb->>'taskId')::bigint and z.role='pma.compact-task'))
    then raise exception 'Missing task for an adopted compaction during migration'; end if;
  end $$`);
  await dropTurnReadView(db);
  await db.query("alter table turns drop column root_compacts");
}

export function createFrozenTextIndex(db, concurrently = false) {
  return db.query(
    `create index ${concurrently ? "concurrently " : ""}if not exists frozen_text_by_flow on messages(tenant_id,pi_session_id,source_offset) where role='pma.interrupted-text'`,
  );
}
export async function retireTurnHistoryHead(db) {
  await db.query(await readFile(new URL("native-object-history.sql", import.meta.url), "utf8"));
  // Older candidates did not retain the original task writes. Preserve the
  // issued IDs once, at the drained cutover. New Turn seals never update this floor.
  await db.query(`update flows f set native_id_floor=p.n from (
    select tenant_id,session_id,max((history_head->>'nextId')::bigint) n from turns
    where history_head is not null group by tenant_id,session_id) p
    where f.tenant_id=p.tenant_id and f.flow_id=p.session_id and f.native_id_floor<p.n`);
  await dropTurnReadView(db);
  await db.query("alter table turns drop column history_head");
  await db.query("drop function if exists segment_display_native_seq(uuid,uuid,jsonb)");
  await db.query(
    "drop function if exists prefix_presented_message(uuid,uuid,uuid,bigint,text,uuid,text,int,bigint,bigint)",
  );
}
export function dropTurnReadView(db) {
  return db.query(
    `do $$ begin execute format('drop view if exists %I.runs', current_schema()); end $$`,
  );
}
export async function installSettledHistoryBoundary(db) {
  await db.query(await readFile(new URL("settled-history-boundary.sql", import.meta.url), "utf8"));
  for (const file of ["fork-ranges.sql", "fork-pin.sql", "fork-maintenance.sql"])
    await installForkSql(db, file, true);
}
export async function installWebHistory(db) {
  await installForkSql(db, "fork-ranges.sql", true);
  await createFrozenTextIndex(db);
  await db.query(await readFile(new URL("history-input-display.sql", import.meta.url), "utf8"));
  await db.query(await readFile(new URL("web-history.sql", import.meta.url), "utf8"));
}

export async function installSerialInbox(db) {
  await db.query(await readFile(new URL("serial-compact-inbox.sql", import.meta.url), "utf8"));
}

export async function installRetainedProjection(db) {
  const ddl = await readFile(new URL("retained-projection.sql", import.meta.url), "utf8");
  await db.query(ddl);
  await installPhysicalTurnProjection(db);
  await db.query(
    `do $$ begin execute format('drop table if exists %I.accepted_fact_projection_offsets',current_schema()); end $$`,
  );
}

export async function installDisplayHistory(db) {
  await db.query(await readFile(new URL("display-history.sql", import.meta.url), "utf8"));
}
export async function installDisplayReadLayout(db) {
  await db.query(await readFile(new URL("retire-turn-display.sql", import.meta.url), "utf8"));
}

export async function installWriterHistory(db) {
  await db.query(await readFile(new URL("writer-seals.sql", import.meta.url), "utf8"));
}

// Physical Flows can change on a prune. Fence the original logical Session,
// including across its prior Flows, using only effective boundaries.
export async function installSessionFenceIndex(db) {
  await db.query(`create unique index if not exists logical_session_output on messages
    (source_topic,source_partition,tenant_id,source_session_id,source_generation desc)
    where source_writer_id is not null;
    create index if not exists logical_session_seal on messages
    (source_topic,source_partition,tenant_id,((content::jsonb)->>'sessionId'),source_offset desc)
    where sealed_writer_id is not null`);
}

export async function installCatalogHistory(db) {
  await db.query(await readFile(new URL("catalog-history.sql", import.meta.url), "utf8"));
  await installSessionFenceIndex(db);
  await installPhysicalTurnProjection(db);
}

export async function installCompactMail(db) {
  await db.query(await readFile(new URL("compact-mail.sql", import.meta.url), "utf8"));
}
export async function installMailboxClaims(db) {
  await db.query(await readFile(new URL("mailbox-claims.sql", import.meta.url), "utf8"));
}

export async function installLocalityWakes(db) {
  await db.query(await readFile(new URL("locality-wakes.sql", import.meta.url), "utf8"));
}

export async function installCacheLocality(db) {
  await installLocalityWakes(db);
  await db.query(await readFile(new URL("cache-seal.sql", import.meta.url), "utf8"));
}

export async function installTurnQueue(db) {
  await db.query(await readFile(new URL("turn-ready.sql", import.meta.url), "utf8"));
}

export class SegmentWorker {
  #coordinator;
  #observer;
  #active = new Map();
  #control;
  #directoryInterests = new Map();
  #hintRepair;
  #fullRepairDue = false;
  #pending = 0;
  #closed = false;
  #stop = new AbortController();
  #serving = false;
  #timer;
  #renewing;
  constructor({ database, workerId, bootId, capacity, leaseDurationMs, historyCache }) {
    if (!Number.isSafeInteger(capacity) || capacity < 1) throw Error("Invalid Worker capacity");
    this.db = database;
    const diskRoot =
      process.env.PI_CLOUD_WORKER_HISTORY_CACHE_ROOT ??
      join(
        process.env.XDG_CACHE_HOME ?? join(homedir(), ".cache"),
        "pi-managed-agents",
        "worker-history",
      );
    this.warmHistory = new SegmentWarmHistory({
      diskDirectory: process.env.PI_CLOUD_WORKER_HISTORY_CACHE_DIR || join(diskRoot, workerId),
      ...historyCache,
      advertise: (...args) => this.#control?.advertise(...args),
    });
    this.workerId = workerId;
    this.bootId = bootId;
    this.capacity = capacity;
    this.#coordinator = new SessionLeaseCoordinator({ database, workerId, leaseDurationMs });
    this.#observer = new PostgresSessionLeaseObserver({ database });
  }
  async claimNext(hint) {
    return (await this.claimBatch(1, hint))[0];
  }
  async claimBatch(limit, hint) {
    if (!Number.isSafeInteger(limit) || limit < 1) throw Error("Invalid claim limit");
    const reserved = Math.min(limit, this.capacity - this.#pending - this.#active.size);
    if (this.#closed || reserved <= 0) return [];
    this.#pending += reserved;
    try {
      const jobs = await this.db.transaction().execute(async (tx) => {
        await sql`set local synchronous_commit=on`.execute(tx);
        const selectJobs = (count, target, skip, ids) => {
          let eligible = sql`r.ready_at<=statement_timestamp()`;
          if (target) {
            const [tenant, session, turn, , flow] = target;
            eligible = sql`r.ready_at is not null and r.tenant_id=${tenant}::uuid and s.id=${session}::uuid and r.id=${turn}::uuid and r.session_id=${flow}::uuid`;
          }
          return sql`select r.id,r.tenant_id,r.session_id as flow_id,s.id as logical_id,
          s.parent_session_id,s.agent_name,s.family_id,s.owner_user_id,
          coalesce((select b.display_through from messages b where b.tenant_id=r.tenant_id and b.pi_session_id=r.session_id
            and b.sealed_writer_id is not null and b.display_through is not null order by b.display_through desc limit 1),0) as display_base,coalesce(segment_fault_cutoff(r.tenant_id,r.id),0)>0 as recovering,r.mailbox_position,r.operation_kind,r.idempotency_key,r.stop_on_resume,r.started_at,r.initial_input,r.model_snapshot,r.environment_snapshot,
          prev.workspace_grant as previous_workspace,
          segment_cache_version(prev.tenant_id,prev.id,prev.state::text,prev.output_seal_id,prev.output_seal_offset) as previous_cache_version,(select m.id from user_or_agent_messages m where m.turn_id=r.id and m.mode<>'compact' and m.state <> 'withdrawn' order by m.native_id nulls last,m.starts_turn desc,m.position limit 1) as first_message,
          coalesce((select true from user_or_agent_messages m where m.turn_id=r.id and m.mode<>'compact' limit 1),false) as has_inputs
          from turns r join sessions s on s.tenant_id=r.tenant_id and s.flow_id=r.session_id
          left join turns prev on prev.tenant_id=r.tenant_id and prev.session_id=r.session_id and prev.mailbox_position=r.mailbox_position-1
          where ${eligible} ${ids ? sql`and r.id=any(${ids}::uuid[])` : sql``} ${skip ? sql`and r.id <>${skip}::uuid` : sql``} and r.state='queued' and r.lease_id is null and r.output_seal_id is null
            and not exists(select from session_leases l where l.tenant_id=s.tenant_id and l.pi_session_id=s.id::text and l.released_at is null)
            and not exists(select from turns p where p.tenant_id=r.tenant_id and p.session_id=r.session_id and p.mailbox_position<r.mailbox_position and
              (p.state not in ('completed','failed','timed_out','cancelled') or (p.output_seal_id is not null and p.output_sealed_at is null)))
          order by r.ready_at,r.id limit ${count} for update of r,s skip locked`.execute(tx);
        };
        const candidates = hint ? (await selectJobs(1, hint)).rows : [];
        const heads = hint && !candidates.length ? await lockMailboxHeads(tx, 1, hint) : [];
        const preferredHead = heads[0];
        let free = reserved - candidates.length - heads.length;
        if (free > 0) {
          candidates.push(...(await selectJobs(free, undefined, candidates[0]?.id)).rows);
          free = reserved - candidates.length - heads.length;
        }
        if (free > 0)
          heads.push(...(await lockMailboxHeads(tx, free, undefined, preferredHead?.id)));
        if (!candidates.length && !heads.length) return [];
        const worker = await tx
          .selectFrom("workers")
          .select(["state", "boot_id", "supervisor_id", "max_concurrent_sessions"])
          .where("id", "=", this.workerId)
          .forUpdate()
          .executeTakeFirst();
        if (
          worker?.state !== "ready" ||
          worker.boot_id !== this.bootId ||
          worker.max_concurrent_sessions !== this.capacity
        )
          throw Error("Worker registration changed");
        // PG also bounds admission across uncertain claim replies and clients
        // racing on the same boot. Local pending claims avoid unnecessary polls.
        const {
          rows: [{ used }],
        } =
          await sql`select count(*)::int used from session_leases where worker_id=${this.workerId}::uuid and released_at is null`.execute(
            tx,
          );
        const available = Math.max(0, this.capacity - used);
        const selected = candidates.slice(0, Math.max(0, available - (preferredHead ? 1 : 0)));
        const newIds = await openMailboxTurns(tx, heads.slice(0, available - selected.length));
        if (newIds.length) {
          const opened = (await selectJobs(newIds.length, undefined, undefined, newIds)).rows;
          if (opened.length !== newIds.length)
            throw Error("New mailbox Turn lost claim eligibility");
          selected.push(...opened);
        }
        if (!selected.length) return [];
        const leases = await this.#coordinator.grantPhysicalSessionBatch(
          tx,
          selected.map((job) => ({
            tenantId: job.tenant_id,
            sessionId: job.logical_id,
          })),
        );
        const turns = selected.map((job) => job.id),
          tenants = selected.map((job) => job.tenant_id);
        // The Turn guard trigger reads the newly granted physical leases in this statement.
        const attached = await sql`update turns r set
          state=case when stop_on_resume then 'cancel_requested' else 'running' end,
          lease_id=g.writer,fencing_token=g.epoch,started_at=coalesce(started_at,clock_timestamp())
          from unnest(${turns}::uuid[],${tenants}::uuid[],${leases.map((l) => l.lease_id)}::uuid[],
              ${leases.map((l) => l.fencing_token)}::bigint[]) as g(turn_id,tenant,writer,epoch)
          where r.id=g.turn_id and r.tenant_id=g.tenant and r.state='queued' and r.lease_id is null
          and exists(select from supervisor_connections c where c.worker_id=${this.workerId}::uuid
            and c.boot_id=${this.bootId}::uuid and c.supervisor_id=${worker.supervisor_id}
            and c.state='active' and c.expires_at>clock_timestamp())
          returning r.id,r.workspace_grant`.execute(tx);
        if (attached.rows.length !== selected.length)
          throw Error("Worker management connection is unavailable");
        const grants = new Map(attached.rows.map((r) => [r.id, r.workspace_grant]));
        return selected.map((job, i) => ({
          ...job,
          workspace_grant: grants.get(job.id),
          turnId: job.id,
          scope: {
            tenantId: job.tenant_id,
            sessionId: job.logical_id,
            piSessionId: job.logical_id,
            runId: job.id,
            turnId: job.id,
            writerId: leases[i].lease_id,
            fencingToken: Number(leases[i].fencing_token),
          },
        }));
      });
      if (!jobs.length || this.#closed) return [];
      const claimed = jobs.map((job) => {
        const s = job.scope,
          identity = {
            tenantId: s.tenantId,
            piSessionId: s.piSessionId,
            writerId: s.writerId,
            leaseId: s.writerId,
            fencingToken: s.fencingToken,
          };
        const guard = this.#observer.open(identity);
        const release = async () => {
          this.#active.delete(identity.leaseId);
          await guard.close();
        };
        const steerHint = new SteerHint();
        const stop = new AbortController();
        if (job.stop_on_resume) stop.abort();
        const active = {
          identity,
          guard,
          steerHint,
          stop,
          compactPending: false,
          compactListener: undefined,
        };
        this.#active.set(identity.leaseId, active);
        return {
          ...job,
          turnId: job.id,
          authority: guard,
          warmHistory: this.warmHistory,
          steerHint,
          watchCompact(listener) {
            active.compactListener = listener;
            if (active.compactPending) {
              active.compactPending = false;
              listener();
            }
            return () => {
              active.compactListener = undefined;
            };
          },
          stopSignal: stop.signal,
          release,
        };
      });
      try {
        // Open every handle before the observer performs its coalesced PG refresh.
        const checks = await Promise.allSettled(
          claimed.map(async (job) => {
            await job.authority.assertCurrent();
            job.authority.start();
          }),
        );
        const ready = [];
        for (const [i, check] of checks.entries()) {
          const job = claimed[i];
          if (check.status === "fulfilled") ready.push(job);
          else if (!this.#closed && check.reason instanceof InactiveSessionLeaseError)
            await job.release();
          else throw check.reason;
        }
        this.#schedule();
        await this.#syncSteers(
          ready.map((j) => this.#active.get(j.scope.writerId)).filter(Boolean),
          true,
        ).catch(() => console.warn("segment.steer_bootstrap_deferred"));
        return ready;
      } catch (error) {
        await Promise.all(claimed.map((job) => job.release()));
        throw error;
      }
    } finally {
      this.#pending -= reserved;
    }
  }
  #compact(writer) {
    const active = this.#active.get(writer);
    if (!active || this.#closed) return;
    if (active.compactListener) active.compactListener();
    else active.compactPending = true;
  }
  #notice(writer, revision) {
    const active = this.#active.get(writer);
    if (!active || this.#closed) return;
    active.steerHint.mark();
    this.#control?.ackSteer(writer, revision);
  }
  // A fresh/reconnected owner checks even previously acknowledged steers. The
  // heartbeat repairs only missing receipts in one query for this Worker boot.
  async #syncSteers(active, full) {
    if (!active.length || this.#closed) return;
    const tickets = new Map(active.map((a) => [a.identity.leaseId, a.steerHint.ticket]));
    const outstanding = full ? sql`` : sql`and m.steer_seen_epoch is null`;
    const owners = [...tickets.keys()];
    const { rows } =
      await sql`(select distinct on(r.lease_id) r.lease_id,m.steer_notice,'steer' as kind
      from turns r join sessions s on s.tenant_id=r.tenant_id and s.flow_id=r.session_id
      join user_or_agent_messages m on m.session_id=s.id and m.tenant_id=r.tenant_id and m.turn_id is null
      where r.lease_id=any(${owners}::uuid[]) and r.state='running' and r.output_seal_id is null
        and m.state='pending' and m.mode='steer' and m.steer_notice is not null ${outstanding}
      order by r.lease_id,m.steer_notice desc) union all select r.lease_id,null::bigint,'compact' from turns r
      where r.lease_id=any(${owners}::uuid[]) and r.state='running' and r.output_seal_id is null
        and exists(select from user_or_agent_messages m where m.turn_id=r.id and m.mode='compact' and m.state='pending')
      union all select lease_id,null::bigint,'stop' from turns
      where lease_id=any(${owners}::uuid[]) and state='cancel_requested' and output_seal_id is null`.execute(
        this.db,
      );
    for (const { lease_id, steer_notice, kind } of rows) {
      if (kind === "compact") {
        this.#compact(lease_id);
        continue;
      }
      tickets.delete(lease_id);
      if (steer_notice === null) this.#active.get(lease_id)?.stop.abort();
      else this.#notice(lease_id, steer_notice);
    }
    if (full)
      for (const [writer, ticket] of tickets) this.#active.get(writer)?.steerHint.clear(ticket);
  }
  #repairHints(full) {
    if (this.#closed || !this.#active.size) return;
    this.#fullRepairDue ||= full;
    if (this.#hintRepair) return;
    const scanAll = this.#fullRepairDue;
    this.#fullRepairDue = false;
    this.#hintRepair = this.#syncSteers([...this.#active.values()], scanAll)
      .catch(() => console.warn("segment.steer_reconciliation_deferred"))
      .finally(() => {
        this.#hintRepair = undefined;
        if (this.#fullRepairDue) this.#repairHints(true);
      });
  }
  #schedule() {
    if (this.#closed || this.#timer || !this.#active.size) return;
    this.#timer = setTimeout(() => {
      this.#timer = undefined;
      this.#renewing = this.renew()
        .catch(() => {})
        .finally(() => {
          this.#renewing = undefined;
          this.#schedule();
        });
    }, this.#coordinator.heartbeatIntervalMs);
    this.#timer.unref?.();
  }
  watchDirectories(scopes, notify) {
    for (const key of scopes) {
      if (!this.#directoryInterests.has(key)) {
        this.#directoryInterests.set(key, new Set());
        this.#control?.watchDirectory(key, true);
      }
      this.#directoryInterests.get(key).add(notify);
    }
    return () => {
      for (const key of scopes) {
        const listeners = this.#directoryInterests.get(key);
        listeners?.delete(notify);
        if (listeners && !listeners.size) {
          this.#directoryInterests.delete(key);
          this.#control?.watchDirectory(key, false);
        }
      }
    };
  }
  async serve({ scheduler, signal, execute, onError }) {
    if (this.#serving) throw Error("Worker already serving");
    const until = AbortSignal.any([signal, this.#stop.signal]);
    if (until.aborted) return;
    const finished = Promise.withResolvers();
    const stop = () => finished.resolve();
    const client = connectSegmentWorker({
      scheduler,
      id: this.workerId + "/" + this.bootId,
      slots: this.capacity,
      onSteer: (writer, revision) => this.#notice(writer, revision),
      onCompact: (writer) => this.#compact(writer),
      onStop: (writer) => this.#active.get(writer)?.stop.abort(),
      onDirectory: (frame) => {
        if (frame === "reset") {
          for (const listeners of this.#directoryInterests.values()) for (const f of listeners) f();
        } else {
          const [tenant, kind, id, directory, revision] = frame.split("/");
          for (const f of this.#directoryInterests.get([tenant, kind, id].join("/")) ?? [])
            f(directory, revision, [tenant, kind, id].join("/"));
        }
      },
      onRegistered: () => {
        for (const key of this.#directoryInterests.keys()) this.#control?.watchDirectory(key, true);
        this.warmHistory.advertiseAll();
        for (const active of this.#active.values()) active.steerHint.mark();
        this.#repairHints(true);
      },
      claim: (limit, hint) => this.claimBatch(limit, hint),
      execute: async (job) => {
        try {
          await execute(job);
        } catch (error) {
          if (!onError) throw error;
          await onError(error);
        } finally {
          await job.release();
        }
      },
      fail: (error) => finished.reject(error),
    });
    this.#control = client;
    this.#serving = true;
    until.addEventListener("abort", stop, { once: true });
    try {
      await finished.promise;
    } finally {
      until.removeEventListener("abort", stop);
      await client.close();
      this.#control = undefined;
      this.#serving = false;
    }
  }
  async renew() {
    const families = [...this.#active.values()].map((v) => v.identity);
    if (!families.length || this.#closed) return;
    const identity = await this.#coordinator.heartbeatIdentity();
    if (identity.bootId !== this.bootId) throw Error("Stale Worker boot");
    const heartbeat = {
      protocolVersion: 1,
      type: "supervisor.heartbeat",
      messageId: randomUUID(),
      sentAt: new Date().toISOString(),
      payload: {
        ...identity,
        acceptingAssignments: true,
        maxConcurrentSessions: this.capacity,
        families,
      },
    };
    const at = performance.now(),
      ack = await this.#coordinator.renewFromHeartbeat(heartbeat);
    this.#observer.observeRenewals(heartbeat, ack, at);
    this.#repairHints(false);
    return ack;
  }
  async close() {
    this.#closed = true;
    const diskClosed = this.warmHistory.close();
    this.#stop.abort();
    clearTimeout(this.#timer);
    await this.#renewing;
    await this.#hintRepair;
    await this.#observer.close();
    await diskClosed;
    this.#active.clear();
  }
}

// Only the owner of the ordered Session partition invokes projectBoundary.
// On expiry PG records one immutable seal intent. Publication may be retried
// after process loss; the lease remains allocated until the seal is consumed.
export class SegmentLeaseProjection {
  constructor(db, topic, partitions) {
    this.db = db;
    this.topic = topic;
    this.partitions = partitions;
  }
  async expired(limit = 32) {
    if (!Number.isSafeInteger(limit) || limit < 1 || limit > 128) throw Error("Invalid seal batch");
    return this.db.transaction().execute(async (tx) => {
      await sql`set local synchronous_commit=on`.execute(tx);
      const { rows } =
        await sql`select r.id,r.tenant_id,s.id as session,r.lease_id,r.fencing_token,r.output_seal_id,r.recovery_requested_at,segment_display_seq(r.tenant_id,r.id,r.projection_tools) as output_display_seq
        from session_leases l join turns r on r.tenant_id=l.tenant_id and r.lease_id=l.lease_id join sessions s on s.id::text=l.pi_session_id and s.tenant_id=r.tenant_id and s.flow_id=r.session_id
        where r.state in ('running','cancel_requested') and l.released_at is null and l.valid_until<=clock_timestamp() and (r.seal_offer_after is null or r.seal_offer_after<=clock_timestamp())
          and not exists(select from messages b where b.run_id=r.id and b.sealed_writer_id=r.lease_id)
        order by l.valid_until,r.id limit ${limit} for update of r,l skip locked`.execute(tx);
      const seals = [];
      for (const r of rows) {
        const id = r.output_seal_id ?? randomUUID();
        const {
          rows: [intent],
        } = await sql`update turns set output_seal_id=${id}::uuid,
          recovery_requested_at=coalesce(recovery_requested_at,clock_timestamp()),seal_offer_after=clock_timestamp()+interval '1 second'
          where id=${r.id}::uuid returning recovery_requested_at`.execute(tx);
        if (!r.output_seal_id)
          await sql`update session_leases set writer_failed_at=clock_timestamp(),tool_bindings_closed_at=clock_timestamp() where lease_id=${r.lease_id}::uuid`.execute(
            tx,
          );
        seals.push({
          kind: "execution_seal",
          factId: id,
          agentId: "root",
          recover: true,
          baseSequence: Number(r.output_display_seq),
          occurredAt: intent.recovery_requested_at.toISOString(),
          scope: {
            tenantId: r.tenant_id,
            sessionId: r.session,
            piSessionId: r.session,
            runId: r.id,
            turnId: r.id,
            writerId: r.lease_id,
            fencingToken: Number(r.fencing_token),
          },
        });
      }
      return seals;
    });
  }
  async publishExpired(publish, limit = 32) {
    const pending = await this.expired(limit);
    for (const seal of pending)
      await publish(kafkaProducerLane(seal.scope.sessionId, this.partitions), seal);
    return pending.length;
  }
  async reconcile({ publish, signal, intervalMs = 1000, onError }) {
    if (!Number.isSafeInteger(intervalMs) || intervalMs < 1)
      throw Error("Invalid lease reconciliation interval");
    while (!signal.aborted) {
      try {
        if ((await this.publishExpired(publish)) === 32) continue;
      } catch (e) {
        if (!onError) throw e;
        onError(e);
      }
      try {
        await delay(intervalMs, undefined, { signal });
      } catch (e) {
        if (!signal.aborted) throw e;
      }
    }
  }
  async projectBoundary(
    { fact, topic, partition, offset },
    projectHistory,
    observedThrough = 0,
    nativeCutoff = 0,
  ) {
    const { scope: s } = fact;
    if (
      topic !== this.topic ||
      partition !== kafkaProducerLane(s.piSessionId, this.partitions) ||
      offset < 0n ||
      s.sessionId !== s.piSessionId ||
      s.turnId !== s.runId
    )
      throw Error("Invalid Session boundary position");
    const recover = fact.kind === "execution_seal" && fact.recover === true;
    if (!recover && fact.kind !== "work_finished") throw Error("Unexpected Session boundary");
    return this.db.transaction().execute(async (tx) => {
      await sql`set local synchronous_commit=off`.execute(tx);
      const {
        rows: [r],
      } =
        await sql`with target as materialized (select * from sessions where tenant_id=${s.tenantId}::uuid and id=${s.sessionId}::uuid for no key update)
        select r.state,r.operation_kind,r.idempotency_key,r.stop_on_resume,r.stop_request,r.output_seal_id,r.session_id as flow_id,l.writer_failed_at,
          r.projection_tools='{}'::jsonb as tools_settled
        from turns r join target s on s.tenant_id=r.tenant_id and s.flow_id=r.session_id join session_leases l on l.tenant_id=s.tenant_id and l.pi_session_id=s.id::text and l.lease_id=r.lease_id
        where r.tenant_id=${s.tenantId}::uuid and s.id=${s.sessionId}::uuid and r.id=${s.runId}::uuid and r.lease_id=${s.writerId}::uuid
          and r.fencing_token=${s.fencingToken} and l.fencing_token=r.fencing_token and l.released_at is null and r.state in ('running','cancel_requested')
        for update of r,l`.execute(tx);
      // The PG expiry intent already revokes new tool effects. Retirement of
      // the writer itself is ordered by this partition's first valid boundary.
      if (!r || (recover && (r.output_seal_id !== fact.factId || !r.writer_failed_at)))
        return false;
      // The control lease may remain open until the next range sweep. Recheck
      // after taking its lock so concurrent, previously dispatched SQL observes
      // the winner under READ COMMITTED.
      if (
        (
          await sql`select from messages where run_id=${s.runId}::uuid and sealed_writer_id=${s.writerId}::uuid`.execute(
            tx,
          )
        ).rows.length
      )
        return false;
      const through = Math.max(fact.baseSequence ?? 0, observedThrough) + (recover ? 0 : 1);
      const stopped = r.state === "cancel_requested" || r.stop_on_resume || r.stop_request !== null;
      const terminal = recover
        ? undefined
        : stopped && fact.terminal.type !== "turn.cancelled"
          ? { type: "turn.cancelled", payload: { reason: "user_request", forced: false } }
          : fact.terminal;
      const outcome = recover
        ? "worker_lost"
        : {
            "turn.completed": "completed",
            "turn.failed": "failed",
            "turn.cancelled": "cancelled",
          }[terminal.type];
      if (!outcome) throw Error("Invalid terminal outcome");
      if (!recover && !r.tools_settled) throw Error("Terminal still has an outstanding tool");
      const head = await projectHistory(tx, r, terminal, outcome, through);
      if (
        !recover &&
        fact.nativeSequence > 0 &&
        (head?.version !== fact.factId || head.seq !== fact.nativeSequence)
      ) {
        throw Error("Terminal native state is not projected");
      }
      const seal = {
        sealId: fact.factId,
        sessionId: s.sessionId,
        fencingToken: s.fencingToken,
        outcome,
        nativeSequence: recover ? nativeCutoff : fact.nativeSequence,
        ...(fact.kind === "work_finished" ? { nativeTerminal: fact.terminal.type } : {}),
        occurredAt: fact.occurredAt,
      };
      await sql`insert into messages(tenant_id,pi_session_id,run_id,role,content,sealed_writer_id,
        source_topic,source_partition,source_offset,display_through)
        values(${s.tenantId}::uuid,${r.flow_id}::uuid,${s.runId}::uuid,'pma.writer-seal',
          ${JSON.stringify(seal)},${s.writerId}::uuid,${topic},${partition},${String(offset)}::bigint,${through}::bigint)`.execute(
        tx,
      );
      return true;
    });
  }
}
