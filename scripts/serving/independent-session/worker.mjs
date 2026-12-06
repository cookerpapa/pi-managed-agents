import { WorkerDrain } from "./worker-drain.mjs";
import { CompactRequestDocument } from "../../../packages/sandbox-supervisor/src/durable/manual-compaction.ts";
import { connectSessionCompaction } from "../../experiments/minimal-session-storage/segment-compact-worker.mjs";
import { SessionDirectories } from "./directories.mjs";
import { randomUUID, randomBytes, createHash } from "node:crypto";
import { resolve } from "node:path";
import { FamilyModelPermits } from "../../../packages/supervisor-host/src/family-model-permits.ts";
import { MODEL_RETRY_COUNT } from "../../../packages/sandbox-supervisor/src/durable/model-wait-policy.ts";
import { BACKGROUND_CONTEXT as ctx } from "@earendil-works/chord/context";
import { ToolCatalogReader } from "@pi-cloud/runtime-core/tool-catalog-reader";
import {
  configuredImageAttachments,
  decodeSessionImages,
  encodeSessionImages,
} from "@pi-cloud/session-attachments";
import {
  segmentWorkerTools,
  segmentControlReferences,
} from "../../experiments/minimal-session-storage/segment-worker-tools.mjs";
import {
  KafkaToolReplyMailbox,
  KafkaToolCatalogConsumer,
  KafkaWorkerProducer,
} from "@pi-cloud/event-log";
import {
  createExecutionReference,
  modelSamplingHeaders,
  modelTransportKey,
  MODEL_PURPOSE_HEADER,
  parseSupervisorToControlMessage,
} from "@pi-cloud/protocol";
import { kafkaProducerLane } from "@pi-cloud/runtime-core/kafka-accepted-fact";
import { TenantModelGateway } from "../../../packages/supervisor-host/src/model-gateway.ts";
import { CloudModelRegistry } from "../../../packages/sandbox-supervisor/src/durable/model-registry.ts";
import { DurableAgentSession } from "../../../packages/sandbox-supervisor/src/durable/agent-session.ts";
import { recoverWorkspaceToolFailure } from "../../../packages/sandbox-supervisor/src/durable/workspace-tool-failure.ts";
import { attributedModelFetch } from "../../../packages/sandbox-supervisor/src/durable/model-accounting.ts";
import {
  nativeProviderContext,
  replayProviderHostedTranscripts,
} from "../../../packages/sandbox-supervisor/src/provider-hosted-transcript.ts";
import {
  mergeProviderHostedTools,
  mergeProviderServiceTier,
} from "../../../packages/sandbox-supervisor/src/provider-hosted-tools.ts";
import { SupervisorBootLedger } from "../../../packages/supervisor-host/src/boot-ledger.ts";
import { SupervisorManagementServer } from "../../../packages/supervisor-host/src/management-server.ts";
import { SupervisorProvisioningClient } from "../../../packages/supervisor-host/src/provisioning-client.ts";
import { ReconnectingSupervisorWebSocketClient } from "../../../packages/sandbox-supervisor/src/reconnecting-supervisor-websocket-client.ts";
import { defaultSessionClaimBatch } from "../../experiments/minimal-session-storage/segment-wake.mjs";
import { SegmentWorker } from "../../experiments/minimal-session-storage/independent-session-leases.mjs";
import { SegmentHistoryReader } from "../../experiments/minimal-session-storage/segment-history-reader.mjs";
import { SegmentMailReader } from "../../experiments/minimal-session-storage/segment-mail-reader.mjs";
import { openSegmentNative } from "../../experiments/minimal-session-storage/open-segment-native.mjs";
import { connectSessionInputs } from "../../experiments/minimal-session-storage/segment-input-worker.mjs";
import { FamilyPresentation } from "../../experiments/minimal-session-storage/family-presentation.mjs";
import { encodeWorkspaceFact } from "../../experiments/minimal-session-storage/workspace-operations.mjs";
import { turnBinding } from "../../experiments/minimal-session-storage/turn-binding.mjs";
import { installation, openStore, secret, integer, required } from "./config.mjs";

export async function startIndependentWorker() {
  const config = await installation(),
    pool = await openStore(config),
    store = new SegmentHistoryReader(pool, true);
  const identity = {
    supervisorId: required("PI_CLOUD_SUPERVISOR_ID"),
    sandboxId: randomUUID(),
    bootId: randomUUID(),
  };
  const capacity = integer("PI_CLOUD_SEGMENT_CAPACITY", 8),
    stop = new AbortController(),
    stopClaims = new AbortController(),
    active = new Map();
  const permits = new FamilyModelPermits({
    maximum: integer("PI_CLOUD_SEGMENT_MODEL_CAPACITY", capacity),
    perFamily: 1,
  });
  const failed = Promise.withResolvers();
  void failed.promise.catch(() => {});
  const runtimeUrl = required("PI_CLOUD_SESSION_RUNTIME_URL"),
    managementUrl = required("PI_CLOUD_SEGMENT_MANAGEMENT_URL");
  const ledger = new SupervisorBootLedger({
    rootDirectory: required("PI_CLOUD_SEGMENT_BOOT_DIR"),
    supervisorId: identity.supervisorId,
  });
  const membership = await secret("PI_CLOUD_SUPERVISOR_MANAGEMENT_TOKEN");
  await ledger.beginBoot(identity);
  const worker = new SegmentWorker({
    gateFaultedMachines: true,
    database: store.db,
    workerId: identity.sandboxId,
    bootId: identity.bootId,
    capacity,
    leaseDurationMs: integer("PI_CLOUD_SEGMENT_LEASE_MS", 30000, 1000, 3600000),
    historyCache: { diskDirectory: resolve(required("PI_CLOUD_SEGMENT_BOOT_DIR"), "history") },
  });
  const publishLog = new KafkaWorkerProducer({
    independentSessionLog: true,
    brokers: config.brokers,
    topic: config.topic,
    clientId: "pma-worker-" + identity.bootId,
  });
  const port = integer("PI_CLOUD_MODEL_GATEWAY_PORT", 4102);
  const modelGateway = new TenantModelGateway({
    independentTurns: true,
    host: "127.0.0.1",
    port,
    advertisedBaseUrl: "http://127.0.0.1:" + port,
    providerGatewayBaseUrl: required("PI_CLOUD_PROVIDER_GATEWAY_URL"),
    providerGatewayApiKey: await secret("PI_CLOUD_PROVIDER_GATEWAY_API_KEY"),
    assertExecutionCurrent: (ref) => {
      const job = active.get(ref);
      if (!job) throw Error("No active Session model grant");
      job.authority.assertActive();
    },
  });
  const mailbox = new KafkaToolReplyMailbox({
    brokers: config.brokers,
    bootId: identity.bootId,
    replicas: 3,
  });
  const versions = new ToolCatalogReader(store.db);
  const catalog = new KafkaToolCatalogConsumer({
    brokers: config.brokers,
    replicas: 3,
    instanceId: identity.bootId,
    minimumGenerations: () => versions.minimumGenerations(true),
  });
  const images = await configuredImageAttachments(store.db);
  const inputs = new SegmentMailReader(store.db);
  const directories = new SessionDirectories(store.pool, worker);
  const drain = new WorkerDrain({
    abortGraceMs: integer("PI_CLOUD_WORKER_ABORT_GRACE_MS", 30000, 100, 3600000),
    drainMs: integer("PI_CLOUD_WORKER_DRAIN_MS", 60000, 100, 3600000),
    quarantine() {
      worker.quarantine();
      ready = false;
      stopClaims.abort();
      console.warn("session.worker.draining");
    },
    terminate() {
      console.error("session.worker.retired_after_stalled_abort");
      process.exit(1);
    },
  });
  async function execute(job) {
    const scope = job.scope,
      executionReference = createExecutionReference(
        scope.writerId,
        scope.turnId,
        scope.fencingToken,
      );
    const command = {
      payload: {
        ...scope,
        executionReference,
        piSession: { id: scope.sessionId, conversationId: 1 },
        model: job.model_snapshot,
      },
    };
    const userStop = new AbortController();
    const cancel = () =>
      userStop.abort({ kind: "pi-cloud.turn-cancellation", reason: "user_request" });
    if (job.stopSignal.aborted) cancel();
    else job.stopSignal.addEventListener("abort", cancel, { once: true });
    const workspaceStop = new AbortController();
    const localStop = AbortSignal.any([userStop.signal, workspaceStop.signal]);
    const signal = AbortSignal.any([stop.signal, job.authority.signal, localStop]);
    const lane = kafkaProducerLane(scope.sessionId, config.partitions),
      presentation = new FamilyPresentation();
    const emit = async (fact) => {
      stop.signal.throwIfAborted();
      job.authority.assertActive();
      await publishLog.append(lane, {
        factId: fact.factId,
        sessionId: scope.sessionId,
        value: encodeWorkspaceFact({ ...fact, scope }),
      });
    };
    const modelTasks = new Map();
    function trackModelTasks(commit) {
      for (const w of commit.writes)
        if (w.type === "task" && ["pi.generation", "pi.compaction"].includes(w.value.kind)) {
          if (w.value.state.status === "terminal") modelTasks.delete(w.value.id);
          else modelTasks.set(w.value.id, commit.seq);
        }
    }
    let runtime,
      tools,
      scoped,
      pump,
      compacts,
      lease,
      sequence = 0;
    active.set(executionReference, job);
    try {
      lease = modelGateway.issue(command, signal);
      const modelConfig = { ...lease.runtime, apiKey: lease.runtime.capability, transport: "sse" };
      const registry = new CloudModelRegistry(),
        model = registry.configure(modelConfig),
        binding = turnBinding(job, registry.models);
      presentation.sequences.set(scope.sessionId, Number(job.display_base));
      presentation.bind(1, scope);
      const opened = await openSegmentNative(
        store,
        job,
        config.topic,
        async (commit) => {
          const display = presentation.prepare(commit);
          const effects = runtime?.preparePublication(commit);
          const selection = tools?.selectionChange();
          const workspace = tools?.workspacePublication(commit, effects);
          await emit({
            kind: "durable_commit",
            factId: randomUUID(),
            occurredAt: new Date().toISOString(),
            commit: await encodeSessionImages(
              images?.codec,
              { tenantId: scope.tenantId, turnId: scope.turnId },
              commit,
              job.authority.signal,
            ),
            origins: workspace?.origins ?? [],
            ...(workspace?.workspaceOperations.length
              ? { workspaceOperations: workspace.workspaceOperations }
              : {}),
            ...(selection ? { catalogSelection: selection.selection } : {}),
            tools: await segmentControlReferences(commit, effects, scope, {
              mailbox,
              replyTopic: mailbox.topic,
            }),
            cancellations: [],
            display: display.display,
          });
          selection?.confirmed();
          workspace?.confirmed();
          effects?.confirmed();
          display.confirmed();
          sequence = commit.seq;
          trackModelTasks(commit);
        },
        {
          modelApi: binding.model.api,
          decodeImages: (value) =>
            decodeSessionImages(
              images?.codec,
              { tenantId: scope.tenantId, turnId: scope.turnId },
              value,
              job.authority.signal,
            ),
          onRestoreCommit(commit) {
            trackModelTasks(commit);
            presentation.restore({ commit });
          },
        },
      );
      if (opened.resumed) sequence = opened.sealedSequence;
      const initial = job.first_message ?? job.id;
      const attached =
        opened.resumed && (await opened.storage.submissionByRequest(1, initial, ctx));
      const finish = async (terminal) => {
        if (job.stopSignal.aborted) return;
        const fact = {
          kind: "work_finished",
          scope,
          agentId: "root",
          factId: randomUUID(),
          occurredAt: new Date().toISOString(),
          nativeSequence: sequence,
          baseSequence: presentation.sequences.get(scope.sessionId) ?? 0,
          terminal,
        };
        await emit(fact);
        opened.rememberCompletion?.(fact);
      };
      const workspaceTerminal = (error) => ({
        type: "turn.failed",
        payload: { code: error.code, message: error.message, retryable: false },
      });
      if (attached?.entry !== undefined) {
        const failure = await recoverWorkspaceToolFailure(opened.storage, 1, attached.entry, true);
        if (failure) {
          await finish(workspaceTerminal(failure));
          return;
        }
      }
      scoped = await directories.open(job);
      tools = await segmentWorkerTools({
        scoped,
        job,
        delegationPoint: (lane, call) => runtime.delegationPoint(lane, call),
        opened,
        catalog: catalog.view,
        versions,
        mailbox,
        codec: images?.codec,
      });
      runtime = await DurableAgentSession.open(opened.storage, {
        independentSession: true,
        isInterruptedWorkspaceTool: opened.isInterruptedWorkspaceTool,
        models: registry.models,
        remoteTools: tools.definitions.current(),
        remoteToolUpdates: tools.definitions,
        settings: {
          stream: { timeoutMs: 0, maxRetries: 0 },
          retry: { maxRetries: MODEL_RETRY_COUNT },
        },
      });
      const previousCommand =
        job.operation_kind === "compact" &&
        opened.resumed &&
        (await runtime.harness.snapshot(CompactRequestDocument, 1, initial, ctx));
      const root = await runtime.bind(
        {
          ...binding,
          get skillCatalog() {
            return tools.skillCatalog();
          },
          recoveredSkillRequest: async (lane, task, call) => {
            const point = await opened.pendingProposalPoint?.(lane, task, call, "skill");
            if (!point) throw Error("Missing original Skill request history");
            return point.requestEntry;
          },
          turnId: job.id,
          initialRequestId: initial,
          conversationId: 1,
          tools: [],
          trackFreshDelegationOrigin: true,
          remoteTools: tools.offered,
          recoveryTools: () =>
            tools.definitions
              .current()
              .filter((t) => t.recoveryOnly)
              .map((t) => t.name),
          assertCurrent: () => job.authority.assertCurrent(),
          onWorkspaceFailure: (failure) => workspaceStop.abort(failure),
          prepareRemote: tools.prepare,
          toolHostVersion: tools.version,
          beforeYield: async (_answer, generation) => {
            if (localStop.aborted) return;
            await pump.onYield(generation);
            if (await tools.refresh())
              await runtime.refreshRemoteTools(tools.definitions.current());
          },
          afterToolRound: async (task, context) => {
            if (localStop.aborted) return;
            if (await compacts.postTools(task)) return;
            await pump.postTools(task, context);
            if (await tools.refresh())
              await runtime.refreshRemoteTools(tools.definitions.current());
          },
          openModel: async (request, native) => {
            if (!native) throw Error("Missing native model task");
            await job.authority.assertCurrent();
            signal.throwIfAborted();
            const task = await runtime.harness.getTask(native.taskId, ctx),
              attempt = task?.state.checkpoint?.attempt ?? 1;
            const purpose = native.purpose,
              stepSequence = modelTasks.get(native.taskId);
            if (!stepSequence) throw Error("Sampling task checkpoint is unavailable");
            const digest = createHash("sha256")
              .update(
                JSON.stringify([
                  job.id,
                  job.model_snapshot,
                  job.workspace_grant,
                  native.taskId,
                  stepSequence,
                  purpose,
                ]),
              )
              .digest("hex");
            const cacheKey = await modelTransportKey({
              tenantId: scope.tenantId,
              sessionId: scope.sessionId,
              conversationId: 1,
              credentialBindingId: job.model_snapshot.credentialBindingId,
              credentialBindingVersion: job.model_snapshot.credentialBindingVersion,
              purpose,
            });
            const source = nativeProviderContext(await scoped.modelContext(request.input), model);
            const release = await permits.acquire(scope.tenantId + ":" + job.family_id, signal);
            try {
              job.authority.assertActive();
              signal.throwIfAborted();
            } catch (e) {
              release();
              throw e;
            }
            return {
              model,
              input: source,
              eventIdleTimeoutMs: modelConfig.eventIdleTimeoutMs,
              options: {
                ...request.options,
                apiKey: modelConfig.apiKey,
                sessionId: cacheKey,
                transport: "sse",
                signal: AbortSignal.any([
                  signal,
                  ...(request.options.signal ? [request.options.signal] : []),
                ]),
                fetch: attributedModelFetch(command, {
                  independentTurn: true,
                  taskId: native.taskId,
                  provider: model.provider,
                  model: model.id,
                  purpose,
                }),
                headers: {
                  ...request.options.headers,
                  ...modelSamplingHeaders({
                    stepSequence,
                    stepSha256: digest,
                    samplingAttempt: attempt,
                  }),
                  [MODEL_PURPOSE_HEADER]: purpose,
                },
                onPayload: (payload) =>
                  mergeProviderServiceTier(
                    mergeProviderHostedTools(
                      replayProviderHostedTranscripts(payload, request.input, model),
                      purpose === "agent" ? (modelConfig.hostedTools ?? []) : [],
                    ),
                    modelConfig.serviceTier,
                  ),
              },
              release,
            };
          },
        },
        attached ? "reattach" : previousCommand ? "reattach-compact" : "initialize",
      );
      compacts = connectSessionCompaction(job, inputs, runtime, root, opened.storage);
      let compactState;
      pump = connectSessionInputs({
        job,
        inputs,
        conversation: root,
        stopSignal: localStop,
        atIdle: async (receipt) => {
          if (localStop.aborted) return true;
          if (receipt?.status === "unanswered" && receipt.reason !== "aborted") return false;
          compactState = await compacts.finishAtIdle();
          return compactState !== undefined;
        },
        harness: runtime.harness,
        storage: opened.storage,
      });
      if (!attached && job.has_inputs) await pump.start();
      if (opened.resumed) runtime.harness.resume();
      const receipt = await pump.finish();
      if (workspaceStop.signal.aborted) {
        await finish(workspaceTerminal(workspaceStop.signal.reason));
        return;
      }
      const ok =
        compactState !== undefined || job.operation_kind === "compact"
          ? ["applied", "no_op", "stale"].includes(compactState)
          : receipt?.status === "done";
      const terminal = ok
        ? {
            type: "turn.completed",
            payload: {
              stopReason: job.operation_kind === "compact" ? "compact_" + compactState : "stop",
            },
          }
        : {
            type: "turn.failed",
            payload: {
              code: "model_request_failed",
              message: "The model request did not complete",
              retryable: true,
            },
          };
      await finish(terminal);
    } finally {
      job.stopSignal.removeEventListener("abort", cancel);
      pump?.close();
      lease?.release();
      await compacts?.close();
      active.delete(executionReference);
      try {
        await runtime?.close();
      } finally {
        tools?.close();
        scoped?.close();
      }
    }
  }
  let ws,
    loop,
    ready = false;
  const management = new SupervisorManagementServer({
    host: process.env.HOST ?? "127.0.0.1",
    port: Number(new URL(managementUrl).port),
    managementToken: membership,
    identity,
    bootLedger: ledger,
    readiness: () => ready,
    stopCurrentBoot: async () => {
      ready = false;
      stopClaims.abort();
      stop.abort();
      await loop;
      await worker.close();
    },
    assignmentInventory: {
      listAssignments: async () => [],
      terminateAndConfirmAbsent: async () => {
        throw Error("No sandbox assignments in this role");
      },
      confirmAbsent: async () => {
        throw Error("No sandbox assignments in this role");
      },
    },
  });
  async function close() {
    ready = false;
    stopClaims.abort();
    await loop?.catch(() => {});
    stop.abort();
    await worker.close();
    await ws?.stop();
    permits.close();
    await modelGateway.close();
    await Promise.all([publishLog.close(), mailbox.shutdown(), catalog.close()]);
    await management.close();
    await store.db.destroy();
  }
  try {
    await management.listen();
    await modelGateway.start();
    await publishLog.start();
    await mailbox.start();
    await catalog.start();
    const bootSecret = randomBytes(32).toString("base64url"),
      credentialId = randomUUID();
    await new SupervisorProvisioningClient({
      baseUrl: runtimeUrl,
      enrollmentToken: await secret("PI_CLOUD_SUPERVISOR_ENROLLMENT_TOKEN"),
      allowInsecureHttp: true,
    }).provision({
      protocolVersion: 1,
      type: "supervisor.boot.provision",
      requestId: randomUUID(),
      ...identity,
      credentialId,
      credentialSha256: createHash("sha256").update(bootSecret).digest("hex"),
      maxConcurrentSessions: capacity,
      managementBaseUrl: managementUrl,
    });
    ws = new ReconnectingSupervisorWebSocketClient({
      url: new URL("/internal/v1/supervisor", runtimeUrl).href.replace(/^http/, "ws"),
      authorizationHeader: "Bearer " + credentialId + "." + bootSecret,
      registration: { ...identity, maxConcurrentSessions: capacity },
      runtime: {
        createHeartbeat: (ids, acceptingAssignments = false) =>
          parseSupervisorToControlMessage({
            protocolVersion: 1,
            type: "supervisor.heartbeat",
            messageId: randomUUID(),
            sentAt: new Date().toISOString(),
            payload: {
              ...ids,
              acceptingAssignments,
              maxConcurrentSessions: capacity,
              families: [],
            },
          }),
        applyHeartbeatAcknowledgement() {},
        revokeAllAssignments() {
          stop.abort();
          stopClaims.abort();
        },
      },
    });
    ws.setAcceptingAssignments(false);
    await ws.start();
    loop = worker.serve({
      scheduler: {
        url: required("PI_CLOUD_SEGMENT_WAKE_URL"),
        token: membership,
        batch: integer("PI_CLOUD_SEGMENT_CLAIM_BATCH", defaultSessionClaimBatch, 1, 32),
      },
      signal: stopClaims.signal,
      execute: async (job) => {
        const finished = drain.track(
          job.scope.writerId,
          AbortSignal.any([job.stopSignal, job.authority.signal]),
        );
        try {
          await execute(job);
        } finally {
          finished();
        }
      },
      onError: (e) => {
        ready = false;
        stop.abort();
        stopClaims.abort();
        failed.reject(e);
      },
    });
    loop.catch((e) => {
      ready = false;
      stop.abort();
      failed.reject(e);
    });
    ready = true;
    return { close, failed: failed.promise };
  } catch (e) {
    await close().catch((cleanup) =>
      console.error("Worker startup cleanup failed", cleanup.name, cleanup.code),
    );
    throw e;
  }
}
