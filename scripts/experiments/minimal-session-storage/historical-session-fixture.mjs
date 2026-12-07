// Loopback experiments on the older schema. These fixtures are outside the
// independent serving roles and their matched source closures.
import { randomUUID } from "node:crypto";
import {
  KafkaLogConsumer,
  KafkaToolCatalogConsumer,
  KafkaToolReplyPublisher,
} from "@pi-cloud/event-log";
import { durableControlIntent, isSessionCommandTool, sessionTurnScope } from "@pi-cloud/protocol";
import { NamedSubagentClient } from "../../../packages/control-plane/src/named-subagent-client.ts";
import { ToolHostClient } from "../../../packages/control-plane/src/tool-host-client.ts";
import { ToolCatalogAuthority } from "../../../packages/control-plane/src/tool-catalog-authority.ts";
import { ControlToolDispatcher } from "../../../packages/control-plane/src/control-tool-dispatcher.ts";
import { observeSessionSeals } from "./seal-observer.mjs";
import { createSegmentCommandService } from "./segment-delegation-service.mjs";
import { installNamedSubagentEndpoint } from "../../../packages/control-plane/src/named-subagent-endpoint.ts";
import { applySessionCommand } from "./segment-session-commands.mjs";
import { sql } from "kysely";
import { offerHistoricalWorkspace } from "./historical-workspace-admission.ts";
import { installSegmentInputApi } from "./segment-input-api.mjs";
import { SegmentInputs } from "./segment-inputs.mjs";
import { serveSegmentScheduler } from "./segment-wake.mjs";
import { SessionLeaseExpiry, SegmentWorker } from "./independent-session-leases.mjs";
import { SessionHistoryProjector } from "./independent-session-runtime.mjs";
import { operationsFor, isMcpReference, isOrdinaryHostReference } from "./workspace-operations.mjs";

export class FixtureSessionProjector extends SessionHistoryProjector {
  reader(options) {
    return super.reader({
      ...options,
      makeConsumer: (config) =>
        new KafkaLogConsumer({
          ...config,
          commitMessages: true,
          orderedEffects: true,
          effectPrefixLimit: this.projection.view.width,
        }),
      consume: (record, current, edits, grant) => this.consume(record, current, grant, edits),
    });
  }
  reset(partitions) {
    if (partitions) this.hostTools?.revokePartitions(new Set(partitions));
    else {
      this.hostTools?.reset();
      this.subagents?.reset();
    }
    super.reset(partitions);
  }
  async consume(record, current, grant, draftEdits) {
    const { fact, partition, offset } = record;
    const covered = offset < (this.projection.view.next.get(partition) ?? 0n);
    const admitted = await super.consume(record, current, draftEdits);
    if (!admitted || !current()) return false;
    if (fact.kind !== "durable_commit") {
      await this.hostTools?.consume(record, current);
      return current();
    }
    let permit;
    const admit = () => (permit ??= grant());
    const operations = operationsFor(fact);
    if (
      !covered &&
      operations.length &&
      this.projection.view.canDeliver(record) &&
      (await admit())
    ) {
      const source = { topic: record.topic, partition, offset: String(record.offset) };
      for (const op of operations) {
        if (!current()) return false;
        if (!this.workspaceHost) throw Error("Workspace Tool host is not connected");
        await this.workspaceHost({
          source,
          operation: { ...op, scope: sessionTurnScope(op.scope) },
        });
      }
    }
    const skillMutations = new Set(
      fact.tools.filter((ref) => {
        if (ref.toolName !== "skill" || !isOrdinaryHostReference(ref)) return false;
        const { arguments: args } = durableControlIntent(fact.commit, ref);
        return args.action === "install" || args.action === "uninstall";
      }),
    );
    const hosted = fact.tools.filter(
      (ref) => !skillMutations.has(ref) && (isMcpReference(ref) || isOrdinaryHostReference(ref)),
    );
    if (hosted.length && !this.hostTools) throw Error("Tool host is not connected");
    if (hosted.length || this.hostTools?.hasPending)
      await this.hostTools.consume({ ...record, fact: { ...fact, tools: hosted } }, current, admit);
    for (const ref of fact.tools) {
      if (!isSessionCommandTool(ref.toolName) && !skillMutations.has(ref)) continue;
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
        origin = {
          assistantEntry,
          requestEntry: point.requestEntry,
          ...(point.directoryDigest && { directoryDigest: point.directoryDigest }),
        };
      }
      if (current() && (await admit()) && current())
        this.subagents.offer(fact, ref, through, origin, this.partitionAssignment(partition));
    }
    return true;
  }
  async connectToolHost({
    url,
    dispatchToken,
    token,
    brokers,
    replicas = 3,
    versioned = false,
    database = this.store.db,
  }) {
    if (this.hostTools) throw Error("MCP dispatcher already connected");
    const instanceId = randomUUID(),
      authority = new ToolCatalogAuthority(database);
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
      database,
      partitions: this.partitions,
      admittedHostTools: true,
      ownsPartition: (p) => this.consumer?.ownsPartition(p) === true,
      execute: (command, current, signal) => client.execute(command, current, signal),
      publish: (topic, reply) => replies.publish(topic, reply),
    });
    const close = async () => {
      this.hostTools = undefined;
      this.workspaceHost = undefined;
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
      this.workspaceHost = async (grant) => {
        try {
          await offerHistoricalWorkspace(url, dispatchToken, grant);
        } catch {
          console.warn("session.workspace_tool.delivery_unconfirmed");
        }
      };
      return { close, catalog: catalog.view };
    } catch (error) {
      await close();
      throw error;
    }
  }
  connectDelegations(url, token, database = this.store.db) {
    if (this.subagents) throw Error("Subagent admission endpoint already configured");
    const releases = new ToolCatalogAuthority(database);
    this.subagents = new NamedSubagentClient(
      url,
      token,
      (g, r) => releases.commandEndpoint(g, r),
      true,
    );
    return this.subagents;
  }
}

// Composition for single-process integration fixtures; the serving Projector
// has only the history role. Production scheduling runs in the command service.
export class IndependentSessionRuntime extends FixtureSessionProjector {
  constructor(options) {
    super(options);
    this.inputs = this.store.inputs = new SegmentInputs(this.store.db, options.publishStopFact);
    this.leases = new SessionLeaseExpiry(this.store.db, this.topic, this.partitions);
    this.onControlEvidence = () => this.sealObserver?.hint();
  }
  installInputApi(app, authorize) {
    installSegmentInputApi(app, this.inputs, authorize);
  }
  startSealObserver(options = {}) {
    if (this.sealObserver) throw Error("Session seals already have a local observer");
    this.sealObserver = observeSessionSeals({
      db: this.store.db,
      pull: () => this.sealBounds(),
      current: (b) =>
        this.ownsAssignment(b.partition, b.assignment) &&
        this.consumer?.initialReplayComplete(
          b.partition,
          BigInt(b.throughControlOffset ?? b.throughSealOffset),
        ),
      onError: (error, partition) =>
        console.warn("session.seal_observer.retry", {
          partition,
          reason: error.code === "PZS01" ? "unproven_retained_prefix" : (error.code ?? error.name),
        }),
      ...options,
    });
    return this.sealObserver;
  }
  async serveScheduler({ sealControl, ...options }) {
    const scheduler = await serveSegmentScheduler(this.store.pool, {
      ...options,
      onDatabaseLost: () => this.consumer?.reloadRecoveryState(),
    });
    const observer = this.sealObserver ? undefined : this.startSealObserver(sealControl);
    return {
      ...scheduler,
      close: async () => {
        await observer?.close();
        if (observer) this.sealObserver = undefined;
        await scheduler.close();
      },
    };
  }
  worker(registration) {
    return new SegmentWorker({ database: this.store.db, ...registration });
  }
  serveDelegations(options) {
    const service = createSegmentCommandService(this.store, options);
    installNamedSubagentEndpoint(
      service.api,
      options.token,
      () => true,
      async (offer) => {
        await this.store.db.transaction().execute(async (tx) => {
          await sql`set local synchronous_commit=on`.execute(tx);
          await applySessionCommand(
            tx,
            {
              store: this.store,
              inputs: this.inputs,
              topic: this.topic,
              manifest: service.manifest,
            },
            offer,
          );
        });
        service.dispatcher.wake();
      },
      true,
    );
    return service.listen(options);
  }
}
export { openSegmentNative } from "./open-segment-native.mjs";
