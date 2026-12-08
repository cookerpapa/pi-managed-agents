import { isControlStop, projectWriterSeal } from "./flow-seal.mjs";
import { setTimeout as delay } from "node:timers/promises";
import { reopenIndependentProjection } from "./native-recovery.mjs";
import { WriterText, readWriterText } from "./writer-text.mjs";
import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { sql } from "kysely";

import { KafkaLogConsumer } from "@pi-cloud/event-log";

import { kafkaProducerLane } from "@pi-cloud/runtime-core/kafka-accepted-fact";
import { operationsFor, decodeWorkspaceFact } from "./workspace-operations.mjs";
import { ForkStorage } from "./fork-storage.mjs";
import { recoveryConnectionError } from "./ready-projection.mjs";
import { normalRootProjection } from "./normal-root-projection.mjs";

import { historyScope } from "./open-segment-native.mjs";
// Compare on the same primary/WAL history; keep microseconds out of JS Number.
const postmasterStart = "(extract(epoch from pg_postmaster_start_time()) * 1000000)::bigint::text";
export function hasInputEvidence(fact) {
  return (
    fact.kind === "durable_commit" &&
    fact.commit.writes.some(
      (w) =>
        (w.type === "submission" &&
          w.value.type === "input" &&
          w.value.status === "placed" &&
          w.value.entry !== undefined &&
          !!w.value.requestId) ||
        (w.type === "document.create" && w.record.kind === "pi-cloud.compact-request"),
    )
  );
}

export class SessionHistoryProjector {
  #owners = new Map();
  #closedFences = new Map();
  #assignments = new Map();
  #prepared = new WeakMap();
  #pullingSealBounds;
  #retiringDrafts = new Set();
  async closeDrafts() {
    for (const t of this.#assignments.values()) if (t.drafts) this.#retireDrafts(t);
    await Promise.allSettled([...this.#retiringDrafts]);
    await this.draftLog?.close();
  }
  #retireDrafts(term) {
    const p = term.drafts.close().finally(() => this.#retiringDrafts.delete(p));
    this.#retiringDrafts.add(p);
    p.catch(() => {});
    term.drafts = undefined;
  }
  constructor({ pool, topic, partitions = 1, captureToolDelivery = false }) {
    this.store = new ForkStorage(pool);
    this.topic = topic;
    this.partitions = partitions;
    this.captureToolDelivery = captureToolDelivery;
    this.projection = normalRootProjection(pool, topic, undefined, undefined, undefined, {
      partitions,
      namedExecutor: false,
      independentSessions: true,
    });
  }
  partitionAssignment(partition) {
    return this.#assignments.get(partition)?.controller.signal;
  }
  activeWriter(tenant, session, turn) {
    const owner = this.#owners.get(tenant + "/" + session);
    return owner?.turn === turn ? owner : undefined;
  }
  async replayOffsets(bounds) {
    const view = this.projection.view;
    const terms = bounds.map(({ partition, low }) => {
      const term = {
        controller: new AbortController(),
        assignment: randomUUID(),
        replayFrom: low,
        throughSealOffset: null,
      };
      this.#assignments.set(partition, term);
      return term;
    });
    if (this.draftLog) await this.draftLog.verify();
    const { rows } = await this.store.pool.query(
      `select p as partition,${postmasterStart} as database_start,retained_projection_next($1,p) as next_offset
       from unnest($2::int[]) bounds(p)`,
      [this.topic, bounds.map((b) => b.partition)],
    );
    assert(
      terms.every((term) => !term.controller.signal.aborted),
      "Assignment changed during bootstrap",
    );
    const heads = new Map(rows.map((r) => [r.partition, r]));
    const starts = new Map();
    for (const [index, bound] of bounds.entries()) {
      const row = heads.get(bound.partition);
      const next = row && BigInt(row.next_offset);
      // A draft-only incarnation can precede another Session's latest PG row.
      // Shared drafts have their own coverage. Quiet native commits still require source replay.
      const first = bound.low; // Also reconstruct quiet native progress from the original source.
      const term = terms[index];
      if (this.draftLog && row && next <= bound.high) {
        const current = () =>
          this.#assignments.get(bound.partition) === term && !term.controller.signal.aborted;
        try {
          const drafts = await this.draftLog.open({
            partition: bound.partition,
            current,
            commit: (...args) => this.consumer.commitSideOutput(...args),
            onError: () => {
              if (current()) this.consumer.reloadRecoveryState();
            },
            sourceLow: first,
            canWrite: () => this.consumer.ownsPartition(bound.partition),
            confirmRetirement: () => this.confirmDraftRetirement(row.database_start, current),
          });
          if (!current()) {
            await drafts.close();
            throw Error("Draft assignment changed during restore");
          }
          term.drafts = drafts;
          if (drafts.restoredThrough !== null && drafts.restoredThrough >= bound.high)
            throw Error("Shared draft position exceeds retained source");
          if (
            first > 0n &&
            (drafts.restoredThrough === null || drafts.restoredThrough < first - 1n)
          ) {
            // A missing broker prefix can contain the first (draft-only) output.
            // Its absence cannot be certified from a control lease or a later seal.
            const windows = await this.store.pool.query(
              "select from sessions where public.pi_cloud_session_hash(id::text)%$1=$2 limit 1",
              [this.partitions, bound.partition],
            );
            if (windows.rowCount)
              throw Error("Shared draft coverage ends before the retained Session log");
          }
          if (first > 0n) {
            const missing = drafts
              .seedWriters()
              .filter((w) => w.first < first)
              .map(({ identity: [tenant, session, flow, , , epoch] }) => ({
                tenant,
                session,
                flow,
                epoch,
              }));
            if (missing.length) {
              const { rowCount } = await this.store.pool.query(
                `select from jsonb_to_recordset($1::jsonb) x(tenant uuid,session uuid,flow uuid,epoch bigint)
                join sessions s on s.tenant_id=x.tenant and s.id=x.session and s.flow_id=x.flow
                where flow_prune_floor(s.tenant_id,s.id,s.flow_id)<x.epoch
                  and not exists(select from messages b where b.tenant_id=x.tenant and b.flow_id=x.flow and b.role='pma.writer-seal' and b.source_generation=x.epoch) limit 1`,
                [JSON.stringify(missing)],
              );
              if (rowCount) throw Error("Required native writer prefix before Kafka floor");
            }
          }
          const gap = drafts.duplicateRange;
          // Every delivered record in this precise interval was an ineffectual
          // duplicate of an existing seal. The synchronous control cursor must
          // already cover its left endpoint before settlement can bridge it.
          if (gap && BigInt(gap.after) + 1n < first && BigInt(gap.through) >= first - 1n)
            term.certifiedFrom = BigInt(gap.after) + 1n;
          term.draftCut =
            drafts.restoredThrough !== null && drafts.restoredThrough >= first
              ? drafts.restoredThrough
              : null;
          if (drafts.restoredThrough !== null && term.draftCut === null)
            await drafts.reconcile([], () => {
              throw Error("Unexpected draft source request");
            });
        } catch (e) {
          if (term.drafts) this.#retireDrafts(term);
          if (recoveryConnectionError(e) || (typeof e.code === "number" && e.code < 0)) throw e;
          starts.set(bound.partition, e);
          continue;
        }
      }
      if (!row || next > bound.high) {
        starts.set(
          bound.partition,
          new Error("Required writer history is outside retained partition bounds"),
        );
      } else {
        this.#assignments.get(bound.partition).databaseStart = row.database_start;
        // Records below the broker floor are outside the retention contract. A known
        // missing prefix of an active writer is still rejected above.
        view.next.set(bound.partition, next < bound.low ? bound.low : next);
        starts.set(bound.partition, first);
      }
    }
    return starts;
  }
  // One primary read per concurrent management sweep, independent of record rate.
  sealBounds() {
    return (this.#pullingSealBounds ??= this.#readSealBounds().finally(() => {
      this.#pullingSealBounds = undefined;
    }));
  }
  async #readSealBounds() {
    const terms = [...this.#assignments];
    let databaseStart;
    try {
      const {
        rows: [row],
      } = await this.store.pool.query("select " + postmasterStart + " as started");
      databaseStart = row.started;
    } catch (error) {
      this.consumer?.reloadRecoveryState();
      throw error;
    }
    const partitions = [];
    for (const [partition, term] of terms) {
      if (
        this.#assignments.get(partition) !== term ||
        !this.consumer?.initialReplayComplete(
          partition,
          term.throughObservationOffset ?? term.throughControlOffset ?? undefined,
        )
      )
        continue;
      if (databaseStart !== term.databaseStart) {
        this.consumer.reloadRecoveryState();
        return { topic: this.topic, databaseStart, partitions: [] };
      }
      partitions.push({
        partition,
        assignment: term.assignment,
        replayFrom: String(term.replayFrom),
        ...(term.certifiedFrom !== undefined ? { certifiedFrom: String(term.certifiedFrom) } : {}),
        throughSealOffset: term.throughSealOffset?.toString() ?? null,
        throughControlOffset: term.throughControlOffset?.toString() ?? null,
        ...(this.captureToolDelivery && {
          throughObservationOffset:
            (term.throughObservationOffset ?? term.throughControlOffset)?.toString() ?? null,
        }),
        ...(term.drafts
          ? {
              draftThrough: term.drafts.durableThrough?.toString() ?? null,
              durableDraftChunks: term.drafts.durableChunks,
              restoredDraftThrough: term.drafts.restoredThrough?.toString() ?? null,
              restoredDraftBlocks: term.drafts.restoredBlocks,
              adoptedDraftBlocks: term.drafts.adoptedBlocks,
              draftRebuiltFromSource: term.drafts.repaired,
            }
          : {}),
      });
    }
    return {
      topic: this.topic,
      databaseStart,
      ...(this.captureToolDelivery && { sourceId: this.sourceIdentity }),
      partitions,
    };
  }
  // An async history commit may still be lost on primary restart. Observe its
  // WAL durability before dropping the broker's previous recoverable text.
  async confirmDraftRetirement(databaseStart, current) {
    const {
      rows: [anchor],
    } = await this.store.pool.query(
      "select " + postmasterStart + " as started,pg_current_wal_insert_lsn()::text as lsn",
    );
    if (anchor.started !== databaseStart) throw Error("Database changed before draft retirement");
    while (current()) {
      const {
        rows: [proof],
      } = await this.store.pool.query(
        "select " +
          postmasterStart +
          " as started,pg_current_wal_flush_lsn()>=$1::pg_lsn as durable",
        [anchor.lsn],
      );
      if (proof.started !== databaseStart) throw Error("Database changed during draft retirement");
      if (proof.durable) return;
      await delay(50);
    }
    throw Error("Draft assignment revoked during retirement");
  }
  reader({ brokers, clientId, groupId, onError, readPartitionOwners }) {
    this.brokers = brokers;
    this.store.pool.on("error", () => this.consumer?.reloadRecoveryState());
    const failed = (error, current) => {
      if (current() && recoveryConnectionError(error)) this.consumer.reloadRecoveryState();
      onError?.(error);
      throw error;
    };
    return (this.consumer = new KafkaLogConsumer({
      brokers,
      topic: this.topic,
      clientId,
      groupId,
      readPartitionOwners,
      groupRecovery: true,
      cooperative: true,
      ...(process.env.PI_CLOUD_NATIVE_PARTITION_QUEUES === "1"
        ? { nativeQueuePartitions: this.partitions }
        : {}),
      independentSessionLog: true,
      commitMessages: false,
      batchRead: true,
      prepareReady: (records, current) =>
        this.prepareReady(records, current).catch((error) => failed(error, current)),
      onRevoked: (partitions) => this.reset(partitions),
      replayOffsets: (bounds) => this.replayOffsets(bounds),
      decode: (bytes) => {
        try {
          return decodeWorkspaceFact(bytes).fact;
        } catch (error) {
          onError?.(error);
          throw error;
        }
      },
      handler: async (record, current) => {
        try {
          const term = this.#assignments.get(record.partition),
            drafts = term?.drafts,
            edits = drafts ? [] : undefined,
            beforeObservation = term?.throughObservationOffset;
          const result = await this.consume(record, current, edits);
          if (drafts && current()) {
            if (record.offset === term.draftCut) {
              const owners = [...this.#owners.values()].filter(
                (o) => kafkaProducerLane(o.session, this.partitions) === record.partition,
              );
              await drafts.reconcile(owners, (o) =>
                o.text.freeze((first, last, accept) =>
                  readWriterText(
                    this.brokers,
                    this.topic,
                    record.partition,
                    {
                      tenantId: o.tenant,
                      sessionId: o.session,
                      writerId: o.writer,
                      turnId: o.turn,
                      fencingToken: o.epoch,
                    },
                    first,
                    last,
                    current,
                    decodeWorkspaceFact,
                    accept,
                  ),
                ),
              );
              term.draftCut = null;
            }
            if (current()) await drafts.record(record.offset, edits, edits.duplicateOf);
          }
          if (current() && term?.throughObservationOffset !== beforeObservation)
            this.onObservationEvidence?.(
              record.partition,
              record.fact.scope,
              term.throughObservationOffset,
            );
          return result;
        } catch (error) {
          return failed(error, current);
        }
      },
    }));
  }
  async prepareReady(records, current) {
    const { view } = this.projection;
    const staged = [];
    for (const record of records) {
      const { fact, topic, offset, partition } = record,
        s = fact.scope;
      const owner = this.#owners.get(s.tenantId + "/" + s.sessionId);
      if (
        staged.length === view.width ||
        !current() ||
        fact.kind !== "durable_commit" ||
        topic !== this.topic ||
        partition !== records[0].partition ||
        partition !== kafkaProducerLane(s.sessionId, this.partitions) ||
        offset < view.next.get(partition) ||
        s.sessionId !== s.piSessionId ||
        !owner?.nativeSequence ||
        s.fencingToken !== owner.epoch ||
        view.sessions.get(s.turnId)?.writer !== s.writerId ||
        fact.tools.length ||
        fact.cancellations?.length ||
        operationsFor(fact).length ||
        fact.inputQueueSessions?.length ||
        fact.display.some((d) => Object.keys(s).some((k) => d.scope[k] !== s[k]))
      )
        break;
      const mapped = this.#mapFact(fact, owner);
      staged.push({
        ...record,
        fact: mapped,
        partitionKey: s.sessionId,
        stampedAt: owner.stampedAt,
        rootPresentation: true,
        workspaceBatch: true,
        nativeDispatches: [],
        stagePresentation: (state, before) => {
          const result = this.projection.presentationResult(mapped, state, before, true);
          return () => this.#prepared.set(record, result);
        },
      });
    }
    if (staged.length < 2) return 1;
    const n = await this.projection.prepareNativeHistory(staged, current);
    if (current())
      for (const record of records.slice(0, n)) {
        if (!this.#prepared.has(record)) this.#prepared.set(record, { admitted: false });
      }
    return n;
  }
  #mapFact(fact, owner) {
    const s = fact.scope;
    if (owner.flow_id === s.sessionId) return fact;
    const local = historyScope(s, owner.flow_id);
    return { ...fact, scope: local, display: fact.display.map((d) => ({ ...d, scope: local })) };
  }
  ownsAssignment(partition, id) {
    return this.#assignments.get(partition)?.assignment === id;
  }
  reset(partitions) {
    const moved = new Set(partitions ?? this.#assignments.keys());
    for (const p of moved) {
      const term = this.#assignments.get(p);
      term?.controller.abort();
      if (term?.drafts) this.#retireDrafts(term);
      this.#assignments.delete(p);
    }
    if (partitions) {
      const matches = (session) => moved.has(kafkaProducerLane(session, this.partitions));
      for (const [key, owner] of this.#owners) {
        if (!matches(owner.session)) continue;
        this.projection.nativeStore.projection.releaseSettled({
          turnId: owner.turn,
          writerId: owner.writer,
        });
        this.#owners.delete(key);
      }
      for (const [key, fence] of this.#closedFences)
        if (moved.has(fence.partition)) this.#closedFences.delete(key);
      for (const p of moved) {
        this.projection.view.effects.delete(p);
        this.projection.view.next.delete(p);
      }
      this.browser?.revokeSessions?.(matches);
      return;
    }
    this.#owners.clear();
    this.#closedFences.clear();
    this.#prepared = new WeakMap();
    this.browser?.reset();
    this.projection.nativeStore.projection.reset();
  }
  #closedFence(key, epoch, partition) {
    // Closed entries are only a bounded accelerator. History is the cold source.
    epoch = Math.max(epoch, this.#closedFences.get(key)?.epoch ?? 0);
    this.#closedFences.delete(key);
    this.#closedFences.set(key, { epoch, partition });
    if (this.#closedFences.size > 4096)
      this.#closedFences.delete(this.#closedFences.keys().next().value);
  }
  async #admitted(s, partition, offset, current) {
    const key = s.tenantId + "/" + s.sessionId,
      old = this.#owners.get(key);
    if (old) return old.epoch === s.fencingToken ? old : undefined;
    const closed = this.#closedFences.get(key);
    if (closed && s.fencingToken <= closed.epoch) {
      this.#closedFence(key, closed.epoch, partition);
      return;
    }
    // Pick the current Flow's durable boundary and any prune already projected
    // on its successor. The observer may not have switched the Flow yet.
    const {
      rows: [meta],
    } = await sql`select s.flow_id, latest.epoch, latest.closed,
        (select m.source_offset from messages m where m.tenant_id=s.tenant_id and m.flow_id=s.flow_id
          and m.source_session_id=s.id and m.source_generation=${s.fencingToken} and m.source_offset is not null
          order by m.source_offset limit 1) as stamped_at,
        flow_prune_floor(s.tenant_id,s.id,s.flow_id) as closed_floor,
        (select (z.content::jsonb->>'nativeSequence')::bigint from messages z
          where z.tenant_id=s.tenant_id and z.flow_id=s.flow_id and z.role='pma.writer-seal' and z.source_topic=${this.topic}
            and z.source_partition=${partition} and z.source_generation=${s.fencingToken - 1}
            and z.content::jsonb->>'outcome'='worker_lost' limit 1) as predecessor_cutoff,
        flow_seal_event_sequence(s.tenant_id,s.flow_id,${String(offset)}::bigint-1) as sealed_display
       from sessions s left join lateral (
         select * from (
          (select m.source_generation as epoch,m.source_offset,
             m.role in ('pma.writer-seal','pma.history-prune') as closed
           from messages m where m.tenant_id=s.tenant_id and m.flow_id=s.flow_id
             and m.source_topic=${this.topic} and m.source_partition=${partition} and m.role<>'pma.late-seal'
             and m.source_offset is not null
           order by m.source_offset desc,
             (m.role in ('pma.writer-seal','pma.history-prune')) desc limit 1)
          union all
          (select m.source_generation,m.source_offset,true
           from messages m where m.tenant_id=s.tenant_id and m.role='pma.history-prune'
             and m.content::jsonb->>'sessionId'=s.id::text
             and m.source_topic=${this.topic} and m.source_partition=${partition} and m.source_offset is not null
           order by m.source_offset desc limit 1)
         ) history order by epoch desc,closed desc,source_offset desc limit 1
       ) latest on true where s.tenant_id=${s.tenantId}::uuid and s.id=${s.sessionId}::uuid`.execute(
      this.store.db,
    );
    if (!meta || !current()) return;
    const epoch = Number(meta.epoch);
    const floor = Math.max(Number(meta.closed_floor), meta.closed ? epoch : 0);
    if (s.fencingToken <= floor) {
      this.#closedFence(key, floor, partition);
      return;
    }
    if (epoch > floor && s.fencingToken !== epoch) return;
    const owner = {
      ...meta,
      tenant: s.tenantId,
      session: s.sessionId,
      turn: s.turnId,
      writer: s.writerId,
      epoch: s.fencingToken,
      stampedAt: meta.stamped_at === null ? undefined : BigInt(meta.stamped_at),
      displayThrough: Number(meta.sealed_display),
      text: new WriterText(),
    };
    const term = this.#assignments.get(partition);
    if (term?.draftCut != null && offset <= term.draftCut)
      owner.text.seeds = term.drafts.seedFor(owner);
    this.#closedFences.delete(key);
    this.#owners.set(key, owner);
    return owner;
  }
  #noteEffectiveSeal(term, partition, offset, current) {
    if (
      term &&
      current() &&
      this.#assignments.get(partition) === term &&
      (term.throughSealOffset === null || offset > term.throughSealOffset)
    ) {
      term.throughSealOffset = offset;
      this.#noteControlEvidence(term, offset);
    }
  }
  #noteControlEvidence(term, offset) {
    if (term && (term.throughControlOffset == null || offset > term.throughControlOffset)) {
      term.throughControlOffset = offset;
      if (this.captureToolDelivery) this.#noteObservationEvidence(term, offset);
      this.onControlEvidence?.();
    }
  }
  #noteObservationEvidence(term, offset) {
    if (term && (term.throughObservationOffset == null || offset > term.throughObservationOffset))
      term.throughObservationOffset = offset;
  }
  async #observeClosedWriter({ fact, topic, partition, offset }) {
    const s = fact.scope;
    const observed = {
      sealId: fact.factId,
      writerId: s.writerId,
      fencingToken: s.fencingToken,
      sessionId: s.sessionId,
      kind: fact.kind,
      occurredAt: fact.occurredAt,
      reason: "writer_already_sealed",
      ...(fact.kind === "work_finished" ? { nativeTerminal: fact.terminal.type } : {}),
    };
    const stop = isControlStop(fact);
    const { rows } = await this.store.db.transaction().execute(async (tx) => {
      await sql`set local synchronous_commit=off`.execute(tx);
      const {
        rows: [boundary],
      } = await sql`select m.flow_id,m.source_offset,m.content::jsonb as seal,
          exists(select from sessions s where s.tenant_id=m.tenant_id and s.id=${s.sessionId}::uuid and s.flow_id=m.flow_id and flow_prune_floor(s.tenant_id,s.id,s.flow_id)<${s.fencingToken}::bigint) as live_window
        from messages m where m.role='pma.writer-seal' and tenant_id=${s.tenantId}::uuid
          and content::jsonb->>'sessionId'=${s.sessionId} and source_generation=${s.fencingToken}::bigint
          and source_topic=${topic} and source_partition=${partition} and source_offset<=${String(offset)}::bigint`.execute(
        tx,
      );
      if (
        !boundary ||
        boundary.seal.sealId === fact.factId ||
        BigInt(boundary.source_offset) >= offset
      )
        return { rows: boundary?.seal.sealId === fact.factId ? [boundary] : [] };
      if (stop && !boundary.live_window) return { rows: [] };
      const terminal = stop && boundary.seal.outcome === "worker_lost";
      const content = {
        ...observed,
        effectiveSealId: boundary.seal.sealId,
        ...(stop ? { nativeTerminal: fact.terminal.type } : {}),
        ...(terminal
          ? {
              outcome: "cancelled",
              eventSequence: Number(boundary.seal.eventSequence) + 1,
              nativeSequence: boundary.seal.nativeSequence,
              terminal: fact.terminal,
              draftOffset: String(boundary.source_offset),
              agentId: fact.agentId,
            }
          : {}),
      };
      await sql`insert into messages(tenant_id,flow_id,role,content,source_topic,source_partition,source_offset,source_generation)
        values(${s.tenantId}::uuid,${boundary.flow_id}::uuid,'pma.late-seal',${JSON.stringify(content)},
          ${topic},${partition},${String(offset)}::bigint,${s.fencingToken}::bigint)
        on conflict do nothing`.execute(tx);
      if (!terminal) return { rows: [] };
      return sql`select flow_id,source_offset,true as work_stop from messages where tenant_id=${s.tenantId}::uuid
        and flow_id=${boundary.flow_id}::uuid and role='pma.late-seal' and content::jsonb->>'sealId'=${fact.factId}
        and content::jsonb->>'outcome'='cancelled'`.execute(tx);
    });
    return rows[0];
  }
  // Call once per record in the assigned partition, with the group's existing
  // dispatch grant. Revocation must call reset before another assignment.
  async consume(record, current, draftEdits) {
    const { fact, topic, partition, offset } = record,
      s = fact.scope;
    if (
      !current() ||
      topic !== this.topic ||
      partition !== kafkaProducerLane(s.sessionId, this.partitions) ||
      s.sessionId !== s.piSessionId
    )
      throw Error("Invalid independent Session record");
    if (fact.kind === "history_prune") {
      const identity = this.sourceIdentity;
      if (!identity) throw Error("Missing Session log incarnation for prune");
      const {
        rows: [marker],
      } = await this.store.db.transaction().execute(async (tx) => {
        await sql`set local synchronous_commit=off`.execute(tx);
        await sql`insert into messages(tenant_id,flow_id,role,content,source_topic,source_partition,source_offset,source_generation)
          select tenant_id,new_flow,'pma.history-prune',jsonb_build_object('operationId',operation_id,'sessionId',session_id,'fencingToken',generation,'oldFlow',old_flow,'newFlow',new_flow,'keepThrough',anchor,'sourceId',${identity}::text)::text,
            ${topic},${partition},${String(offset)}::bigint,generation from history_prune_requests
          where operation_id=${fact.factId}::uuid and tenant_id=${s.tenantId}::uuid and session_id=${s.sessionId}::uuid
            and old_flow=${fact.oldFlow}::uuid and new_flow=${fact.newFlow}::uuid and generation=${s.fencingToken}::bigint and settled_at is null on conflict do nothing`.execute(
          tx,
        );
        return sql`select source_offset from messages where tenant_id=${s.tenantId}::uuid and role='pma.history-prune'
          and content::jsonb->>'operationId'=${fact.factId} and content::jsonb->>'sessionId'=${s.sessionId}
          and content::jsonb->>'oldFlow'=${fact.oldFlow} and content::jsonb->>'newFlow'=${fact.newFlow} and content::jsonb->>'sourceId'=${identity}
          and (content::jsonb->>'fencingToken')::bigint=${s.fencingToken} and source_topic=${topic} and source_partition=${partition}`.execute(
          tx,
        );
      });
      if (!current()) throw Error("Session partition revoked");
      if (marker) {
        const key = s.tenantId + "/" + s.sessionId;
        const owner = this.#owners.get(key);
        if (owner && owner.epoch <= s.fencingToken) {
          draftEdits?.push({ kind: "close", owner });
          this.projection.nativeStore.projection.releaseSettled(
            historyScope(
              {
                tenantId: owner.tenant,
                sessionId: owner.session,
                turnId: owner.turn,
                writerId: owner.writer,
                fencingToken: owner.epoch,
              },
              owner.flow_id,
            ),
          );
          this.#owners.delete(key);
        }
        this.#closedFence(key, s.fencingToken, partition);
        this.#noteControlEvidence(this.#assignments.get(partition), BigInt(marker.source_offset));
        if (draftEdits && offset > BigInt(marker.source_offset))
          draftEdits.duplicateOf = BigInt(marker.source_offset);
      }
      this.projection.nativeStore.controlProjected(record);
      return !!marker;
    }
    const boundary = fact.kind === "execution_seal" || fact.kind === "work_finished";
    const term = boundary && this.#assignments.get(partition);
    const owner = await this.#admitted(s, partition, offset, current);
    if (!current()) throw Error("Session partition revoked");
    if (!owner) {
      if (boundary) {
        const prior = await this.#observeClosedWriter(record);
        if (prior?.work_stop && BigInt(prior.source_offset) === offset) {
          this.#noteControlEvidence(term, offset);
        } else if (prior && BigInt(prior.source_offset) === offset) {
          this.#noteEffectiveSeal(term, partition, offset, current);
          draftEdits?.push({
            kind: "close",
            owner: {
              tenant: s.tenantId,
              session: s.sessionId,
              flow_id: prior.flow_id,
              turn: s.turnId,
              writer: s.writerId,
              epoch: s.fencingToken,
            },
          });
        } else if (prior && draftEdits) draftEdits.duplicateOf = BigInt(prior.source_offset);
      }
      if (!current()) return false;
      this.projection.nativeStore.controlProjected(record);
      return false;
    }
    const sourceRecord = record;
    record = { ...record, stampedAt: owner.stampedAt };
    if (this.captureToolDelivery) {
      if (!this.sourceIdentity) throw Error("Missing Session source incarnation for tool delivery");
      record.observationSource = this.sourceIdentity;
    }
    if (!owner.restored && fact.kind !== "execution_seal" && Number(owner.predecessor_cutoff) > 0) {
      const restored = await reopenIndependentProjection(
        this.store.db,
        historyScope(s, owner.flow_id),
        record,
        Number(owner.predecessor_cutoff),
      );
      if (!current()) return false;
      this.projection.view.sessions.set(s.turnId, restored);
      owner.restored = true;
    }
    const local = historyScope(s, owner.flow_id);
    if (boundary) {
      const fragments = await owner.text.freeze((first, last, accept) =>
        readWriterText(
          this.brokers,
          topic,
          partition,
          s,
          first,
          last,
          current,
          decodeWorkspaceFact,
          accept,
        ),
      );
      if (!current()) return false;
      let terminalEvent;
      const changed = await projectWriterSeal(
        { db: this.store.db, topic: this.topic, partitions: this.partitions },
        record,
        async (tx, r, terminal, state, through) => {
          let head;
          if (fact.kind === "work_finished") {
            await this.projection.nativeStore.projection.checkpointLiveIn(
              tx,
              local,
              current,
              fact.nativeSequence,
            );
            const maintenance =
              terminal.type === "turn.completed" &&
              terminal.payload.stopReason?.startsWith("compact_");
            head = await this.projection.nativeStore.terminalHistory(
              tx,
              { ...fact, scope: local },
              maintenance,
            );
          }
          if (
            fragments.length &&
            (fact.kind === "execution_seal" || state === "cancelled" || state === "failed")
          ) {
            const interrupted = {
              sealId: fact.factId,
              writerId: s.writerId,
              reason: state,
              blocks: fragments,
            };
            await sql`insert into messages(tenant_id,flow_id,role,content,source_topic,source_partition,source_offset,source_generation)
              values(${s.tenantId}::uuid,${r.flow_id}::uuid,'pma.interrupted-text',
                ${JSON.stringify(interrupted)},${topic},${partition},${String(offset)}::bigint,${s.fencingToken}::bigint)`.execute(
              tx,
            );
          }
          if (this.browser && fact.kind === "work_finished")
            terminalEvent = await this.browser.terminal(
              tx,
              { ...fact, terminal },
              r.flow_id,
              through,
            );
          if (!current()) throw Error("Session partition revoked");
          return head;
        },
        owner.displayThrough,
        owner.nativeSequence ?? Number(owner.predecessor_cutoff),
      );
      if (!current()) return false;
      if (!changed) {
        const prior = await this.#observeClosedWriter(record);
        if (prior?.work_stop && BigInt(prior.source_offset) === offset) {
          this.#noteControlEvidence(term, offset);
        } else if (prior && BigInt(prior.source_offset) === offset) {
          this.#noteEffectiveSeal(term, partition, offset, current);
          draftEdits?.push({ kind: "close", owner });
        } else if (prior && draftEdits) draftEdits.duplicateOf = BigInt(prior.source_offset);
        if (!current()) return false;
        this.projection.nativeStore.controlProjected(record);
        return false;
      }
      if (terminalEvent)
        await this.browser.accept(
          s.tenantId,
          terminalEvent,
          owner.flow_id,
          {
            topic,
            partition,
            offset: String(offset),
            ordinal: 0,
          },
          owner,
          current,
        );
      if (!current()) return false;
      this.#noteEffectiveSeal(term, partition, offset, current);
      draftEdits?.push({ kind: "close", owner });
      const key = s.tenantId + "/" + s.sessionId;
      this.#closedFence(key, s.fencingToken, partition);
      this.#owners.delete(key);
      this.projection.nativeStore.projection.releaseSettled(local);
      this.projection.nativeStore.controlProjected(record);
      return true;
    }
    if (fact.kind !== "durable_commit")
      throw Error("Unsupported native record in independent candidate");
    for (const item of [...fact.display, ...fact.tools])
      if (Object.keys(s).some((key) => item.scope[key] !== s[key]))
        throw Error("Cross-Session effect on an independent writer");
    const ops = operationsFor(fact);
    if (ops.some((op) => op.scope?.sessionId !== s.sessionId || op.scope.turnId !== s.turnId))
      throw Error("Cross-Session sandbox operation");
    const mapped = this.#mapFact(fact, owner);
    // Embedded tool and origin scopes stay on the original trusted Session.
    const covered = offset < (this.projection.view.next.get(partition) ?? 0n);
    const prepared = this.#prepared.get(sourceRecord);
    this.#prepared.delete(sourceRecord);
    const result =
      prepared ??
      (await this.projection.nativeStore.projection.project(
        mapped,
        record,
        current,
        s.sessionId,
        ops,
      ));
    if (!current()) return false;
    if (result.admitted || (!prepared && covered)) {
      owner.text.accept(
        mapped,
        offset,
        draftEdits ? (change) => draftEdits.push({ ...change, owner }) : undefined,
      );
      owner.nativeSequence = Math.max(owner.nativeSequence ?? 0, fact.commit.seq);
      if (hasInputEvidence(fact))
        this.#noteControlEvidence(this.#assignments.get(partition), offset);
      if (this.captureToolDelivery && (fact.tools.length || ops.length))
        this.#noteObservationEvidence(this.#assignments.get(partition), offset);
      for (const d of mapped.display) {
        owner.displayThrough = Math.max(
          owner.displayThrough,
          d.coveredThrough ?? 0,
          ...d.events.map((e) => e.event.seq),
        );
      }
    }
    if (!result.admitted) return false;
    if (this.browser) {
      await this.browser.observeCompact?.(s, fact.commit);
      if (!current()) return false;
      for (const [ordinal, event] of result.events.entries())
        await this.browser.accept(
          s.tenantId,
          event,
          owner.flow_id,
          {
            topic,
            partition,
            offset: String(offset),
            ordinal,
          },
          owner,
          current,
        );
      for (const cover of result.covers)
        this.browser.cover(s.tenantId, s.sessionId, cover.through, owner.flow_id, {
          topic,
          partition,
          offset: String(offset),
        });
    }

    return true;
  }
}
