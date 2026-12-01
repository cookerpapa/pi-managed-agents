import { readSessionCompaction } from "../../../packages/control-plane/src/session-compaction-read.ts";
import { isSessionCommandTool } from "@pi-cloud/protocol";
import { reopenRootProjection } from "./root-projection-handoff.mjs";
import { WriterText, readWriterText } from "./writer-text.mjs";
import { serveSegmentDelegations } from "./segment-delegation-service.mjs";
// Compose the segmented candidate with the ordinary native projection and the
// existing named return dispatcher. Kafka still orders every writer boundary.
import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { sql } from "kysely";

import { NamedSubagentClient } from "../../../packages/control-plane/src/named-subagent-client.ts";
import {
  AcceptedFamilyCheckpoint,
  resumeFamilyCheckpoint,
  saveSealedFamily,
} from "@pi-cloud/pi-session-postgres/durable";
import {
  KafkaLogConsumer,
  KafkaToolCatalogConsumer,
  KafkaToolReplyPublisher,
} from "@pi-cloud/event-log";
import { ToolHostClient } from "../../../packages/control-plane/src/tool-host-client.ts";
import { ControlToolDispatcher } from "../../../packages/control-plane/src/control-tool-dispatcher.ts";
import { ToolCatalogAuthority } from "../../../packages/control-plane/src/tool-catalog-authority.ts";

import { kafkaProducerLane } from "@pi-cloud/runtime-core/kafka-accepted-fact";
import {
  operationsFor,
  decodeWorkspaceFact,
  isMcpReference,
  isOrdinaryHostReference,
} from "./workspace-operations.mjs";
import { ForkStorage } from "./fork-storage.mjs";
import { installSegmentInputApi } from "./segment-input-api.mjs";
import { SegmentInputs } from "./segment-inputs.mjs";
import { serveSegmentScheduler } from "./segment-wake.mjs";
import { SegmentLeaseProjection, SegmentWorker } from "./independent-session-leases.mjs";
import { recoveryConnectionError } from "./ready-projection.mjs";
import { normalRootProjection } from "./normal-root-projection.mjs";
import { settledFamilyBase } from "./settled-family-base.mjs";

import { historyScope } from "./open-segment-native.mjs";
// Compare on the same primary/WAL history; keep microseconds out of JS Number.
const postmasterStart = "(extract(epoch from pg_postmaster_start_time()) * 1000000)::bigint::text";
const matches = (s, r) =>
  r.writer === s.writerId &&
  r.epoch === s.fencingToken &&
  r.run === s.runId &&
  r.session === s.sessionId &&
  r.tenant === s.tenantId;

export class IndependentSessionRuntime {
  #owners = new Map();
  #closedFences = new Map();
  #assignments = new Map();
  #prepared = new WeakMap();
  #pullingSealBounds;
  constructor({ pool, topic, partitions = 1, selectSandbox, resolveSandbox, bashLog = false }) {
    this.store = new ForkStorage(pool);
    this.inputs = this.store.inputs = new SegmentInputs(this.store.db);
    this.topic = topic;
    this.partitions = partitions;
    this.bashLog = bashLog;
    this.leases = new SegmentLeaseProjection(this.store.db, topic, partitions);
    const selectForTurn = async (scope, lane) => {
      const owner = this.#owners.get(scope.tenantId + "/" + scope.sessionId);
      if (!owner || !matches(scope, owner))
        throw Error("No admitted Turn workspace for tool routing");
      if (!owner.workspace_grant) {
        const {
          rows: [target],
        } = await this.store.pool.query(
          "select workspace_grant from turns where tenant_id=$1 and id=$2 and session_id=$3",
          [scope.tenantId, scope.runId, owner.flow_id],
        );
        if (!target?.workspace_grant) throw Error("No frozen execution target for this Turn");
        owner.workspace_grant = target.workspace_grant;
      }
      return selectSandbox(scope, lane, owner.workspace_grant);
    };
    this.projection = normalRootProjection(pool, topic, selectForTurn, resolveSandbox, undefined, {
      partitions,
      bashLog,
      namedExecutor: false,
      independentSessions: true,
    });
  }
  partitionAssignment(partition) {
    return this.#assignments.get(partition)?.controller.signal;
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
    const { rows } = await this.store.pool.query(
      `select p as partition,${postmasterStart} as database_start,retained_projection_next($1,p) as next_offset,
         (select min(m.source_first_offset) from messages m
          where m.source_topic=$1 and m.source_partition=p and m.source_writer_id is not null
            and m.source_first_offset < bounds.lo
            and not exists(select from messages b where b.run_id=m.run_id and b.sealed_writer_id=m.source_writer_id)) as opening
       from unnest($2::int[], $3::bigint[]) bounds(p,lo)`,
      [this.topic, bounds.map((b) => b.partition), bounds.map((b) => String(b.low))],
    );
    assert(
      terms.every((term) => !term.controller.signal.aborted),
      "Assignment changed during bootstrap",
    );
    const heads = new Map(rows.map((r) => [r.partition, r]));
    const starts = new Map();
    for (const bound of bounds) {
      const row = heads.get(bound.partition);
      const next = row && BigInt(row.next_offset);
      // A draft-only incarnation can precede another Session's latest PG row.
      // Until a verified changelog is installed, rebuild volatile state from the retained source.
      const first = bound.low;
      if (!row || next > bound.high || row.opening !== null) {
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
        !this.consumer?.initialReplayComplete(partition, term.throughSealOffset ?? undefined)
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
        throughSealOffset: term.throughSealOffset?.toString() ?? null,
      });
    }
    return { topic: this.topic, databaseStart, partitions };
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
      ...(process.env.PI_CLOUD_TRIAL_NATIVE_PARTITION_QUEUES === "1"
        ? { nativeQueuePartitions: this.partitions }
        : {}),
      independentSessionLog: true,
      orderedEffects: true,
      batchRead: true,
      effectPrefixLimit: this.projection.view.width,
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
      handler: async (record, current, grant) => {
        try {
          return await this.consume(record, current, grant);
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
        s.turnId !== s.runId ||
        !owner?.witness ||
        !matches(s, owner) ||
        view.sessions.get(s.runId)?.writer !== s.writerId ||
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
        firstSourceOffset: owner.firstOffset,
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
  installInputApi(app, authorize) {
    installSegmentInputApi(app, this.inputs, authorize);
  }
  serveScheduler(options) {
    return serveSegmentScheduler(this.store.pool, {
      ...options,
      onDatabaseLost: () => this.consumer?.reloadRecoveryState(),
    });
  }
  worker(registration) {
    return new SegmentWorker({ database: this.store.db, ...registration });
  }
  async connectToolHost({ url, token, brokers, replicas = 3, versioned = false }) {
    if (this.hostTools) throw Error("MCP dispatcher already connected");
    const instanceId = randomUUID(),
      authority = new ToolCatalogAuthority(this.store.db);
    const catalog = new KafkaToolCatalogConsumer({
      brokers,
      replicas,
      instanceId,
      minimumGenerations: () => authority.minimumGenerations(true),
    });
    let currentRoute;
    const resolveVersion = async (releaseId, generation) => {
      const latest = catalog.view.snapshot;
      if (
        currentRoute &&
        currentRoute.generation === generation &&
        currentRoute.releaseId === releaseId &&
        latest?.generation === generation
      )
        return currentRoute.endpoint;
      const endpoint = await authority.versionEndpoint(generation, releaseId);
      if (endpoint && latest?.generation === generation && latest.releaseId === releaseId)
        currentRoute = { releaseId, generation, endpoint };
      return endpoint;
    };
    const client = new ToolHostClient({
      baseUrl: url,
      scopedMcpAtHost: true,
      token,
      catalog: (name) => catalog.view.publicationFor(name),
      ...(versioned
        ? {
            resolveVersion,
            revokedVersion: async (generation, releaseId, name) =>
              (await authority.admitOrdinary(generation, releaseId, name)) === "disabled",
            currentEndpoint: async () => {
              const p = catalog.view.snapshot;
              return p && resolveVersion(p.releaseId, p.generation);
            },
          }
        : {}),
    });
    const replies = new KafkaToolReplyPublisher(brokers, "segment-mcp-" + instanceId);
    const dispatcher = new ControlToolDispatcher({
      database: this.store.db,
      partitions: this.partitions,
      admittedHostTools: true,
      ownsPartition: (p) => this.consumer?.ownsPartition(p) === true,
      execute: (command, current, signal) => client.execute(command, current, signal),
      publish: (topic, reply) => replies.publish(topic, reply),
    });
    const close = async () => {
      this.hostTools = undefined;
      try {
        await dispatcher.close();
      } finally {
        await Promise.all([client.close(), replies.close(), catalog.close()]);
      }
    };
    try {
      await catalog.start();
      await replies.start();
      this.hostTools = dispatcher;
      return { close, catalog: catalog.view };
    } catch (error) {
      await close();
      throw error;
    }
  }
  connectDelegations(url, token) {
    if (this.subagents) throw Error("Subagent admission endpoint already configured");
    const releases = new ToolCatalogAuthority(this.store.db);
    this.subagents = new NamedSubagentClient(url, token, (g, r) => releases.commandEndpoint(g, r));
    return this.subagents;
  }
  serveDelegations(options) {
    return serveSegmentDelegations(this, options);
  }
  reset(partitions) {
    const moved = new Set(partitions ?? this.#assignments.keys());
    for (const p of moved) {
      this.#assignments.get(p)?.controller.abort();
      this.#assignments.delete(p);
    }
    if (partitions) {
      const matches = (session) => moved.has(kafkaProducerLane(session, this.partitions));
      for (const [key, owner] of this.#owners) {
        if (!matches(owner.session)) continue;
        this.projection.nativeStore.projection.releaseSettled({
          runId: owner.run,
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
      this.hostTools?.revokePartitions(moved);
      this.browser?.revokeSessions?.(matches);
      return;
    }
    this.hostTools?.reset();
    this.subagents?.reset();
    this.#owners.clear();
    this.#closedFences.clear();
    this.#prepared = new WeakMap();
    this.browser?.reset();
    this.projection.nativeStore.projection.reset();
  }
  #closedFence(key, epoch, partition) {
    // Closed entries are only a bounded accelerator. History is the cold source.
    this.#closedFences.delete(key);
    this.#closedFences.set(key, { epoch, partition });
    if (this.#closedFences.size > 4096)
      this.#closedFences.delete(this.#closedFences.keys().next().value);
  }
  async #admitted(s, partition, offset, current) {
    const key = s.tenantId + "/" + s.sessionId,
      old = this.#owners.get(key);
    if (old) return matches(s, old) ? old : undefined;
    const closed = this.#closedFences.get(key);
    if (closed && s.fencingToken <= closed.epoch) {
      this.#closedFence(key, closed.epoch, partition);
      return;
    }
    // The trusted publication carries the PG-issued epoch. Consult actual
    // history across Flows, never a candidate-supplied writer/Turn as the fence.
    const {
      rows: [boundary],
    } = await sql`select * from (
      (select run_id,pi_session_id as flow_id,source_generation as epoch,source_writer_id as writer,
          source_first_offset as first_offset,source_offset,false as closed
        from messages where tenant_id=${s.tenantId}::uuid and source_session_id=${s.sessionId}::uuid
          and source_topic=${this.topic} and source_partition=${partition} and source_writer_id is not null
        order by source_generation desc,source_offset desc limit 1)
      union all
      (select run_id,pi_session_id,(content::jsonb->>'fencingToken')::bigint,sealed_writer_id,null::bigint,source_offset,true
        from messages where tenant_id=${s.tenantId}::uuid and content::jsonb->>'sessionId'=${s.sessionId}
          and source_topic=${this.topic} and source_partition=${partition} and sealed_writer_id is not null
        order by source_offset desc limit 1)
      ) history order by epoch desc,closed desc,source_offset desc limit 1`.execute(this.store.db);
    if (!current()) return;
    if (boundary) {
      const epoch = Number(boundary.epoch);
      if (boundary.closed) this.#closedFence(key, epoch, partition);
      if (s.fencingToken < epoch || (boundary.closed && s.fencingToken === epoch)) return;
      if (
        !boundary.closed &&
        (s.fencingToken !== epoch || s.runId !== boundary.run_id || s.writerId !== boundary.writer)
      )
        return;
    }
    // Resolve the logical Session's immutable Turn-to-Flow association. A
    // reclaimed/retired Flow cannot be reopened by an old retained publication.
    const origin =
      boundary && !boundary.closed
        ? sql`select ${boundary.flow_id}::uuid as flow_id`
        : sql`select t.session_id as flow_id from turns t join sessions s on s.tenant_id=t.tenant_id and s.flow_id=t.session_id
           where t.tenant_id=${s.tenantId}::uuid and t.id=${s.runId}::uuid and s.id=${s.sessionId}::uuid`;
    const {
      rows: [meta],
    } =
      await sql`select origin.flow_id,segment_fault_cutoff(${s.tenantId}::uuid,${s.runId}::uuid) as predecessor_cutoff,
       coalesce((select max(b.display_through) from messages b where b.run_id=${s.runId}::uuid and b.tenant_id=${s.tenantId}::uuid and b.sealed_writer_id is not null),0) as sealed_display
       from (${origin}) origin`.execute(this.store.db);
    if (!meta || !current()) return;
    const owner = {
      ...meta,
      tenant: s.tenantId,
      session: s.sessionId,
      run: s.runId,
      writer: s.writerId,
      epoch: s.fencingToken,
      stampedAt: boundary && !boundary.closed ? BigInt(boundary.source_offset) : undefined,
      firstOffset: boundary && !boundary.closed ? BigInt(boundary.first_offset) : offset,
      displayThrough: Number(meta.sealed_display),
      text: new WriterText(),
    };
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
    )
      term.throughSealOffset = offset;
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
    const { rows } = await sql`with effective as materialized (
      select tenant_id,pi_session_id,run_id,source_offset,content::jsonb->>'sealId' as seal_id
      from messages where run_id=${s.runId}::uuid and sealed_writer_id=${s.writerId}::uuid and tenant_id=${s.tenantId}::uuid
        and source_topic=${topic} and source_partition=${partition}
        and content::jsonb->>'sessionId'=${s.sessionId} and content::jsonb->>'fencingToken'=${String(s.fencingToken)}
    ), late as (insert into messages(tenant_id,pi_session_id,run_id,role,content,source_topic,source_partition,source_offset)
      select b.tenant_id,b.pi_session_id,b.run_id,'pma.late-seal',
        (cast(${JSON.stringify(observed)} as jsonb) || jsonb_build_object('effectiveSealId', b.seal_id))::text,
        ${topic},${partition},${String(offset)}::bigint
      from effective b where b.source_offset<${String(offset)}::bigint and b.seal_id<>${fact.factId}
      on conflict do nothing)
      select from effective where source_offset=${String(offset)}::bigint and seal_id=${fact.factId}`.execute(
      this.store.db,
    );
    return rows.length === 1;
  }
  async #base(owner, local, record) {
    if (Number(owner.predecessor_cutoff) > 0)
      return resumeFamilyCheckpoint(this.store.db, local, record);
    const seq = record.fact.commit.seq;
    return (
      (seq > 1 && (await settledFamilyBase(this.store.pool, local, seq))) ||
      new AcceptedFamilyCheckpoint()
    );
  }
  // Call once per record in the assigned partition, with the group's existing
  // dispatch grant. Revocation must call reset before another assignment.
  async consume(record, current, grant) {
    const { fact, topic, partition, offset } = record,
      s = fact.scope;
    if (
      !current() ||
      topic !== this.topic ||
      partition !== kafkaProducerLane(s.sessionId, this.partitions) ||
      s.sessionId !== s.piSessionId ||
      s.turnId !== s.runId
    )
      throw Error("Invalid independent Session record");
    const boundary = fact.kind === "execution_seal" || fact.kind === "work_finished";
    const term = boundary && this.#assignments.get(partition);
    const owner = await this.#admitted(s, partition, offset, current);
    if (!current()) throw Error("Session partition revoked");
    if (!owner) {
      if (boundary && (await this.#observeClosedWriter(record)))
        this.#noteEffectiveSeal(term, partition, offset, current);
      if (!current()) return false;
      this.projection.nativeStore.controlProjected(record);
      return false;
    }
    if (offset < owner.firstOffset) return false;
    const sourceRecord = record;
    record = { ...record, firstSourceOffset: owner.firstOffset, stampedAt: owner.stampedAt };
    if (!owner.restored && fact.kind !== "execution_seal" && Number(owner.predecessor_cutoff) > 0) {
      const restored = await reopenRootProjection(
        this.store.pool,
        historyScope(s, owner.flow_id),
        record,
        Number(owner.predecessor_cutoff),
        false,
        false,
        this.bashLog,
        s.sessionId,
        true,
      );
      if (!current()) return false;
      this.projection.view.sessions.set(s.runId, restored);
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
      const changed = await this.leases.projectBoundary(
        record,
        async (tx, r, terminal, state, through) => {
          let head;
          if (fact.kind === "execution_seal") {
            let state = owner.witness?.snapshot();
            if (!state && Number(owner.predecessor_cutoff) > 0) {
              // The successor died before its first native commit. saveSealedFamily
              // requires the previous seal and identical contents in this transaction.
              state = (await resumeFamilyCheckpoint(tx, local, record, true)).snapshot();
            }
            if (state?.seq) {
              await saveSealedFamily(tx, local, record, fact.factId, state, {
                bashIntentLog: !!this.bashLog,
                firstSourceOffset: owner.firstOffset,
              });
            }
          } else {
            await this.projection.nativeStore.projection.checkpointLiveIn(
              tx,
              local,
              current,
              fact.nativeSequence,
            );
            const maintenance = r.operation_kind === "compact";
            if (maintenance && state === "completed") {
              const receipt = await readSessionCompaction(
                tx,
                s.tenantId,
                s.sessionId,
                r.idempotency_key,
              );
              if (
                receipt?.turnId !== s.turnId ||
                !["applied", "no_op", "stale"].includes(receipt.state) ||
                fact.terminal.payload.stopReason !== "compact_" + receipt.state
              )
                throw Error("Maintenance Turn lacks its settled compact command");
            }
            head = await this.projection.nativeStore.terminalHistory(
              tx,
              { ...fact, scope: local },
              maintenance,
            );
            if (this.bashLog) {
              const pending =
                await sql`select from pending_bash_intents where run_id=${s.runId}::uuid limit 1`.execute(
                  tx,
                );
              if (pending.rows.length)
                throw Error("Terminal still has an outstanding Bash operation");
            }
            await sql`delete from workspace_route_spans where run_id=${s.runId}::uuid`.execute(tx);
          }
          if (
            fragments.length &&
            (fact.kind === "execution_seal" || state === "cancelled" || state === "failed")
          ) {
            const interrupted = {
              sealId: fact.factId,
              writerId: s.writerId,
              reason: fact.kind === "execution_seal" ? "worker_lost" : state,
              blocks: fragments,
            };
            await sql`insert into messages(tenant_id,pi_session_id,run_id,role,content,source_topic,source_partition,source_offset,display_through)
              values(${s.tenantId}::uuid,${r.flow_id}::uuid,${s.runId}::uuid,'pma.interrupted-text',
                ${JSON.stringify(interrupted)},${topic},${partition},${String(offset)}::bigint,${owner.displayThrough}::bigint)`.execute(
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
        owner.witness?.seq ?? Number(owner.predecessor_cutoff),
      );
      if (!current()) return false;
      if (!changed) {
        if (await this.#observeClosedWriter(record))
          this.#noteEffectiveSeal(term, partition, offset, current);
        if (!current()) return false;
        this.projection.nativeStore.controlProjected(record);
        return false;
      }
      if (terminalEvent)
        this.browser.accept(s.tenantId, terminalEvent, owner.flow_id, {
          topic,
          partition,
          offset: String(offset),
          ordinal: 0,
        });
      await this.hostTools?.consume(record, current);
      if (!current()) return false;
      this.#noteEffectiveSeal(term, partition, offset, current);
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
    owner.witness ??= await this.#base(owner, local, record);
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
      owner.text.accept(mapped, offset);
      owner.witness.observe(mapped, false);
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
      await this.browser.placements?.(s, owner.flow_id, fact.commit);
      if (!current()) return false;
      for (const [ordinal, event] of result.events.entries())
        this.browser.accept(s.tenantId, event, owner.flow_id, {
          topic,
          partition,
          offset: String(offset),
          ordinal,
        });
      for (const cover of result.covers)
        this.browser.cover(s.tenantId, s.sessionId, cover.through, owner.flow_id);
    }
    let permit;
    const admit = () => (permit ??= grant());
    await this.projection.dispatch({ ...record, fact: mapped }, current, admit);
    const hosted = fact.tools.filter((ref) => isMcpReference(ref) || isOrdinaryHostReference(ref));
    if (hosted.length && !this.hostTools) throw Error("Tool host is not connected");
    if (hosted.length || this.hostTools?.hasPending)
      await this.hostTools.consume({ ...record, fact: { ...fact, tools: hosted } }, current, admit);
    for (const ref of fact.tools) {
      if (!isSessionCommandTool(ref.toolName)) continue;
      if (!this.subagents) throw Error("Independent subagent admission endpoint is unavailable");
      let through, origin;
      if (!ref.recovery && ref.toolName === "subagent") {
        const point = ref.delegationPoint;
        if (!point) throw Error("Missing accepted delegation request point");
        through = point.through;
        const task = fact.commit.writes.find((w) => w.type === "task" && w.value.id === ref.taskId);
        const assistantEntry = task?.value.input?.assistant;
        if (!Number.isSafeInteger(assistantEntry) || !Number.isSafeInteger(point.requestEntry))
          throw Error("Missing founding delegation coordinates");
        origin = { assistantEntry, requestEntry: point.requestEntry };
      }
      if (current() && (await admit()) && current())
        this.subagents.offer(
          fact,
          ref,
          through,
          origin,
          this.#assignments.get(partition)?.controller.signal,
        );
    }
    return true;
  }
}

export { openSegmentNative } from "./open-segment-native.mjs";
