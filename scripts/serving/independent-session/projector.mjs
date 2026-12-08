import { encodeFlowPosition } from "@pi-cloud/runtime-core/flow-history-position";
import { readSessionWorkStatus } from "../../../packages/control-plane/src/session-work-status.ts";
import { KafkaDraftLog } from "../../experiments/minimal-session-storage/kafka-draft-log.mjs";
import { serveSegmentScheduler } from "../../experiments/minimal-session-storage/segment-wake.mjs";
import { WatchedSessionView } from "../../../packages/control-plane/src/input-queue-view.ts";
import { readSessionCompactionView } from "../../../packages/control-plane/src/session-compaction-read.ts";
import { newerCompactObservation } from "@pi-cloud/protocol";
import {
  projectorAddress,
  projectorClientId,
} from "../../../packages/runtime-core/src/projector-address.ts";
import { ExecutionLogTopic } from "../../../packages/runtime-core/src/execution-log-topic.ts";
import { randomUUID, createHash, timingSafeEqual } from "node:crypto";
import { sql } from "kysely";
import { createDatabase } from "@pi-cloud/database";
import { parsePiCloudEvent } from "@pi-cloud/protocol";
import { kafkaProducerLane } from "@pi-cloud/runtime-core/kafka-accepted-fact";
import { SessionEventStream } from "@pi-cloud/runtime-core/session-event-stream";
import { SessionLiveView } from "../../../packages/runtime-core/src/session-live-view.ts";
import { SessionLiveService } from "../../../packages/control-plane/src/session-live-service.ts";
import { SupervisorControlRuntime } from "../../../packages/control-plane/src/supervisor-control-runtime.ts";
import { ToolProgressIngress } from "../../../packages/control-plane/src/tool-progress-ingress.ts";
import {
  SupervisorBootProvisioner,
  SupervisorProvisioningGateway,
  PostgresSupervisorCredentialAuthorizer,
} from "../../../packages/control-plane/src/supervisor-boot-provisioner.ts";
import {
  HttpSupervisorManagementClient,
  RoutedHttpSupervisorOwnerBoundary,
  RoutedHttpSandboxAssignmentInventory,
} from "../../../packages/control-plane/src/http-supervisor-management.ts";
import { SessionHistoryProjector } from "../../experiments/minimal-session-storage/independent-session-runtime.mjs";
import { installation, openStore, integer, secret, required } from "./config.mjs";
import { readObserverCutover } from "./observation-mode.mjs";
import { projectionNotices } from "./projection-notices.mjs";

export async function startIndependentProjector() {
  const config = await installation(),
    pool = await openStore(config, { historyProjection: true });
  const wakePool = await openStore(config);
  const db = createDatabase({ connectionString: config.url });
  const browserReads = createDatabase({ connectionString: config.read, maxConnections: 3 });
  const observation = await readObserverCutover(db, config);
  const rt = new SessionHistoryProjector({
    pool,
    topic: config.topic,
    partitions: config.partitions,
    captureToolDelivery: true,
  });
  const notices = projectionNotices(wakePool);
  rt.onObservationEvidence = notices.note;
  const logTopic = new ExecutionLogTopic(
    {
      ...config,
      independentSessionLog: true,
      clientId: "pma-segment-init-" + randomUUID(),
      replicas: integer("PI_CLOUD_KAFKA_REPLICAS", 3),
    },
    7 * 24 * 60 * 60 * 1000,
  );
  const instanceId = randomUUID(),
    token = await secret("PI_CLOUD_SUPERVISOR_MANAGEMENT_TOKEN"),
    stop = new AbortController();
  const clients = new Map();
  const resolver = async ({ supervisorId }) => {
    const {
      rows: [host],
    } =
      await sql`select management_base_url from supervisor_hosts where supervisor_id=${supervisorId}`.execute(
        db,
      );
    if (!host) throw Error("Unknown management host");
    if (!clients.has(host.management_base_url))
      clients.set(
        host.management_base_url,
        new HttpSupervisorManagementClient({
          baseUrl: host.management_base_url,
          managementToken: token,
          allowInsecureHttp: true,
        }),
      );
    return clients.get(host.management_base_url);
  };
  const control = new SupervisorControlRuntime({
    database: db,
    maintenanceDatabase: db,
    maintenance: { independentSessionExpiry: true },
    instanceId,
    authorizer: new PostgresSupervisorCredentialAuthorizer({ database: db }),
    ownerBoundary: new RoutedHttpSupervisorOwnerBoundary(resolver),
    inventory: (id) => new RoutedHttpSandboxAssignmentInventory(resolver, id),
  });
  new SupervisorProvisioningGateway({
    provisioner: new SupervisorBootProvisioner({
      database: db,
      allowedSupervisorIdPrefix: required("PI_CLOUD_SUPERVISOR_ID_PREFIX"),
      managementBaseUrlTemplates: required("PI_CLOUD_SUPERVISOR_MANAGEMENT_URL_TEMPLATES").split(
        ",",
      ),
      maximumCapacity: integer("PI_CLOUD_SEGMENT_CAPACITY", 8),
      enrollmentToken: await secret("PI_CLOUD_SUPERVISOR_ENROLLMENT_TOKEN"),
    }),
  }).install(control.server);
  const nodeHost = process.env.POD_IP ?? "127.0.0.1";
  const advertised = new URL(
    process.env.PI_CLOUD_PROJECTOR_ADVERTISED_URL ??
      `http://${nodeHost.includes(":") ? `[${nodeHost}]` : nodeHost}:${integer("PORT", 3000)}`,
  ).href;
  const groupId = config.topic + "-projector";
  const reader = rt.reader({
    brokers: config.brokers,
    clientId: projectorClientId(advertised),
    groupId,
    readPartitionOwners: () => logTopic.partitionOwners(groupId),
  });
  const waiting = new Map();
  const live = new SessionLiveView((_tenant, session) => {
    const partition = kafkaProducerLane(session, config.partitions);
    let pending = waiting.get(partition);
    if (!pending) {
      pending = reader.waitForPartition(partition).finally(() => waiting.delete(partition));
      waiting.set(partition, pending);
    }
    return pending;
  });
  live.waitForCursor = async (tenant, session, cursor) => {
    const parts = cursor.split("/"),
      partition = kafkaProducerLane(session, config.partitions);
    if (
      parts.length === 8 &&
      parts[0] === tenant &&
      parts[1] === session &&
      parts[3] === config.topic &&
      parts[4] === String(partition) &&
      /^[0-9]{1,19}$/.test(parts[5])
    )
      await reader.waitForPartition(partition, 10000, BigInt(parts[5]));
  };
  const partitionOwner = async (partition) => {
    if (reader.ownsPartition(partition)) return;
    const target = projectorAddress(await reader.ownerClientId(partition));
    if (!target || target === advertised) throw Error("Session partition assignment is settling");
    return target;
  };
  live.owner = (_tenant, session) => partitionOwner(kafkaProducerLane(session, config.partitions));
  const compacts = new WatchedSessionView({
    read: async (tenant, session) => {
      const { historyFlow, command } = await readSessionCompactionView(
        browserReads,
        tenant,
        session,
      );
      return command ? { sessionId: session, historyFlow, command } : null;
    },
    watched: (tenant, session) => live.eventHub.hasSubscribers(tenant, session),
    publish: (tenant, view) => live.eventHub.publishCompact(tenant, view.command, view.historyFlow),
    unavailable: (tenant, session) => live.eventHub.resyncSession(tenant, session),
    newer: (old, next) =>
      old.historyFlow !== next.historyFlow || newerCompactObservation(old.command, next.command),
  });
  const compactChanged = (tenant, session) => {
    const assignment = rt.partitionAssignment(kafkaProducerLane(session, config.partitions));
    if (assignment) compacts.notify(tenant, session, () => !assignment.aborted);
  };
  // Look up the adopted opening once per active writer. No control table or
  // lease is consulted; replay uses the source position, not the current head.
  const displayOpenings = new WeakMap();
  async function openingAt(tenant, flow, at) {
    const {
      rows: [opening],
    } =
      await sql`select coalesce((message_history_metadata(m.content)->>'inputId'),m.compact_request_id::text) as id from messages m
       where m.tenant_id=${tenant}::uuid and m.flow_id=${flow}::uuid and (message_history_metadata(m.content)->'inputDisplay') ? 'initial'
         and m.source_topic=${at.topic} and m.source_partition=${at.partition} and m.source_offset<=${at.offset}::bigint
         and m.source_offset>coalesce((select max(b.source_offset) from messages b where b.tenant_id=m.tenant_id and b.flow_id=m.flow_id
           and b.source_offset<${at.offset}::bigint and (b.role='pma.writer-seal' or b.role='pma.late-seal')
           and b.content::jsonb->>'outcome' in ('completed','cancelled','failed','timed_out')),-1)
       order by m.commit_seq desc,m.ordinal desc limit 1`.execute(browserReads);
    return opening?.id ?? null;
  }
  rt.browser = {
    async accept(t, event, flow, at, owner, current) {
      let opening = displayOpenings.get(owner);
      if (!opening) {
        opening = await openingAt(t, flow, at);
        if (!current()) return;
        if (opening) displayOpenings.set(owner, opening);
      }
      live.accept(t, { ...event, turnId: opening ?? null }, flow, at);
    },
    cover: (t, s, n, flow, at) => live.cover(t, s, n, flow, at),
    reset: () => {
      compacts.reset();
      live.reset();
    },
    revokeSessions: (matches) => live.revokeSessions(matches),
    observeCompact(scope, commit) {
      if (!live.eventHub.hasSubscribers(scope.tenantId, scope.sessionId)) return;
      if (
        commit.writes.some(
          (w) =>
            (w.type === "task" &&
              w.value.kind === "pi.compaction" &&
              w.value.input?.reason === "manual") ||
            (w.type === "submission" && w.value.requestId?.startsWith("compaction:")),
        )
      )
        compactChanged(scope.tenantId, scope.sessionId);
    },
    async observedPlacement(tenant, session, id) {
      if (!live.eventHub.hasSubscribers(tenant, session)) return;
      try {
        const { rows } =
          await sql`select h.input_id as opening_id,(message_history_metadata(m.content)->'inputDisplay')->>'source' as source,m.flow_id,m.source_topic,m.source_partition,m.source_offset,m.ordinal,m.entry_id,m.commit_seq,(message_history_metadata(m.content)->>'inputId') as id,(message_history_metadata(m.content)->'inputDisplay') ? 'initial' as initial,coalesce((message_history_metadata(m.content)->'inputDisplay')->>'text',m.content::jsonb#>>'{model,0,content}') as body,coalesce((message_history_metadata(m.content)->'inputDisplay')->'uploads','[]'::jsonb) as uploads,(message_history_metadata(m.content)->'inputDisplay')->'scheduledOrigin' as origin
          from user_or_agent_messages u join sessions s on s.id=u.session_id and s.tenant_id=u.tenant_id
          join messages m on m.tenant_id=u.tenant_id and m.flow_id=s.flow_id and (message_history_metadata(m.content)->>'inputId')=u.id::text
          cross join lateral history_opening(m.tenant_id,m.flow_id,m.commit_seq,m.ordinal) h
          where u.tenant_id=${tenant}::uuid and u.session_id=${session}::uuid and u.id=${id}::uuid and u.state='placed'
            and (message_history_metadata(m.content)->'inputDisplay')->>'source' in ('user','schedule','agent')`.execute(
            rt.store.db,
          );
        for (const r of rows)
          live.eventHub.publishPlacement(
            tenant,
            {
              type: "input.placed",
              sessionId: session,
              turnId: r.opening_id,
              position: { historyFlow: r.flow_id, offset: String(r.source_offset) },
              ...(r.source === "agent" ? { source: "agent" } : {}),
              historyCursor: encodeFlowPosition({
                version: 4,
                session,
                window: r.flow_id,
                source: r.flow_id,
                topic: r.source_topic,
                partition: r.source_partition,
                offset: String(r.source_offset),
                slot: r.ordinal,
              }),
              inputId: r.id,
              entryId: Number(r.entry_id),
              sequence: Number(r.commit_seq),
              initial: r.initial,
              text: r.body,
              ...(r.origin ? { scheduledOrigin: r.origin } : {}),
              uploads: r.uploads,
            },
            r.flow_id,
          );
      } catch {
        live.eventHub.resyncSession(tenant, session);
      }
    },
    terminal(_tx, fact, _flow, through) {
      const s = fact.scope;
      const event = parsePiCloudEvent({
        schemaVersion: 1,
        eventId: fact.factId,
        sessionId: s.sessionId,
        turnId: s.turnId,
        agentId: fact.agentId,
        seq: through,
        occurredAt: fact.occurredAt,
        ...fact.terminal,
      });
      return event;
    },
  };
  new SessionLiveService({
    stream: new SessionEventStream(live, live.eventHub),
    token,
  }).install(control.server);
  new ToolProgressIngress(token, partitionOwner, ({ tenantId, partition, progress }) => {
    if (partition !== kafkaProducerLane(progress.sessionId, config.partitions)) return;
    const writer = rt.activeWriter(tenantId, progress.sessionId, progress.turnId);
    const opening = writer && displayOpenings.get(writer);
    if (opening) live.eventHub.publishProgress(tenantId, { ...progress, turnId: opening });
  }).install(control.server);
  let scheduler;
  const close = async () => {
    stop.abort();
    await scheduler?.close();
    await reader.close();
    await notices.close();
    await rt.closeDrafts();
    const { commits, recordsInTransactions, maxRecords, syncTransactions, asyncTransactions } =
      rt.projection.view.stats;
    console.info(
      JSON.stringify({
        event: "session.projection.summary",
        commits,
        recordsInTransactions,
        maxRecords,
        syncTransactions,
        asyncTransactions,
        pinOnlyWrites: rt.projection.view.stats.pinOnlyWrites,
        zeroWritePrefixes: rt.projection.view.stats.zeroWritePrefixes,
        sharedDrafts: rt.draftLog?.stats,
      }),
    );
    await control.close();
    await logTopic.close();
    await compacts.close();
    live.close();
    await Promise.all([...clients.values()].map((c) => c.close?.()));
    await Promise.all([
      db.destroy(),
      browserReads.destroy(),
      rt.store.db.destroy(),
      wakePool.end(),
    ]);
  };
  try {
    await logTopic.start();
    rt.draftLog = await KafkaDraftLog.start(logTopic, {
      ...config,
      replicas: integer("PI_CLOUD_KAFKA_REPLICAS", 3),
    });
    rt.sourceIdentity = rt.draftLog.sourceId;
    if (observation.sourceId !== rt.sourceIdentity)
      throw Error("Session observation cutover source changed");
    await reader.start();
    await reader.waitForAssignedReplay();
    scheduler = await serveSegmentScheduler(wakePool, {
      onDatabaseLost: () => reader.reloadRecoveryState(),
      onCompactView: compactChanged,
      onWork: async (tenant, session) => {
        const assignment = rt.partitionAssignment(kafkaProducerLane(session, config.partitions));
        if (!assignment || !live.eventHub.hasSubscribers(tenant, session)) return;
        try {
          const work = await readSessionWorkStatus(browserReads, tenant, session);
          if (work && !assignment.aborted) live.eventHub.publishWork(tenant, work);
        } catch {
          live.eventHub.resyncSession(tenant, session);
        }
      },
      onPlaced: (t, s, id) => rt.browser.observedPlacement(t, s, id),
      onStopped: async (tenant, session, work, id, offset) => {
        const partition = kafkaProducerLane(session, config.partitions);
        const assignment = rt.partitionAssignment(partition);
        if (!assignment || !live.eventHub.hasSubscribers(tenant, session)) return;
        try {
          const {
            rows: [r],
          } =
            await sql`select b.flow_id,b.content::jsonb as seal,b.source_topic,b.source_partition,b.source_offset
            from messages b where b.tenant_id=${tenant}::uuid and b.source_topic=${config.topic}
              and b.source_partition=${partition} and b.source_offset=${offset}::bigint and b.content::jsonb->>'sealId'=${id}
              and b.content::jsonb->>'sessionId'=${session} and b.role in ('pma.writer-seal','pma.late-seal')`.execute(
              browserReads,
            );
          if (!r || assignment.aborted) return;
          const opening = await openingAt(tenant, r.flow_id, {
            topic: r.source_topic,
            partition: r.source_partition,
            offset: r.source_offset,
          });
          if (assignment.aborted) return;
          live.accept(
            tenant,
            {
              ...parsePiCloudEvent({
                schemaVersion: 1,
                eventId: id,
                sessionId: session,
                turnId: work,
                agentId: "root",
                seq: Number(r.seal.eventSequence),
                occurredAt: r.seal.occurredAt,
                ...r.seal.terminal,
              }),
              turnId: opening,
            },
            r.flow_id,
            {
              topic: r.source_topic,
              partition: r.source_partition,
              offset: String(r.source_offset),
              ordinal: 0,
            },
          );
        } catch {
          live.eventHub.resyncSession(tenant, session);
        }
      },
      connectionString: config.write,
      host: process.env.HOST ?? "127.0.0.1",
      port: integer("PI_CLOUD_SEGMENT_WAKE_PORT", 4301),
      token,
    });
    const managementHash = (value) => createHash("sha256").update(value).digest();
    const expected = managementHash("Bearer " + token);
    control.server.get("/internal/session/seal-bounds", async (req, res) => {
      res.header("cache-control", "no-store");
      if (!timingSafeEqual(expected, managementHash(req.headers.authorization ?? "")))
        return res.code(401).send();
      try {
        return await rt.sealBounds();
      } catch {
        return res.code(503).send();
      }
    });
    control.server.get("/health/ready", async (_req, res) => {
      try {
        reader.checkHealth();
        if (stop.signal.aborted) throw Error();
        return { ready: true };
      } catch {
        return res.code(503).send({ ready: false });
      }
    });
    await control.listen(integer("PORT", 4300), process.env.HOST ?? "127.0.0.1");
    return { close };
  } catch (e) {
    await close();
    throw e;
  }
}
