import { resourceDispatchToken } from "@pi-cloud/sandbox-control/config";
import { GRANTED_WORKSPACE_TOOL_PATH } from "@pi-cloud/protocol";
import { executionWorkId } from "@pi-cloud/protocol";
import { installWorkspaceToolAdmission } from "./workspace-tool-admission.ts";
import { loadSessionCommandRoute } from "./session-command-publication.ts";
import { McpToolHostRuntime, McpInvocationRefused } from "./mcp/tool-host-runtime.ts";
import { McpCredentialVault } from "./mcp/credential-vault.ts";
import Fastify from "fastify";
import { randomUUID, timingSafeEqual, createHash } from "node:crypto";
import { pathToFileURL } from "node:url";
import { createDatabase } from "@pi-cloud/database";
import { KafkaToolCatalogPublisher } from "@pi-cloud/event-log";
import { operationalLog, startServiceObservability } from "@pi-cloud/observability";
import {
  MAX_TOOL_RESPONSE_BYTES,
  readSessionTurnScope,
  parseControlToolDispatch,
  parseToolResultPayload,
  type GrantedWorkspaceTool,
  type ToolCatalogPublication,
} from "@pi-cloud/protocol";
import type { AcceptedControlToolCommand } from "@pi-cloud/runtime-core/accepted-fact";
import type { ControlToolOutcome } from "./control-tool-dispatcher.ts";
import { configuredImageAttachments, encodeSessionImages } from "@pi-cloud/session-attachments";
import { EnvHttpProxyAgent, fetch as proxyFetch } from "undici";
import { loadToolHostConfig } from "./production-config.ts";
import { SkillMarketService } from "./skill-market-service.ts";
import { SessionScheduleService } from "./session-schedule-service.ts";
import { createOrdinaryToolRegistry } from "./ordinary-tools/registry.ts";
import { ImageGenerationClient } from "./ordinary-tools/image-generation-client.ts";
import type { ControlToolRegistry } from "./control-tool-registry.ts";
import { ToolCatalogAuthority } from "./tool-catalog-authority.ts";
import { ToolHostResourceClient } from "./tool-host-resource-client.ts";
import { ControlPlaneQuiescence } from "./control-plane-quiescence.ts";
import {
  TOOL_HOST_ACTIVATE_PATH,
  TOOL_HOST_DRAIN_PATH,
  TOOL_HOST_EXECUTE_PATH,
  TOOL_HOST_MANIFEST_PATH,
  ToolHostClient,
  toolHostRefusal,
} from "./tool-host-client.ts";

export type ObservedToolHost = {
  workspace(grant: GrantedWorkspaceTool): Promise<boolean>;
  execute(
    command: AcceptedControlToolCommand,
    signal: AbortSignal,
    submitted: () => void,
  ): Promise<ControlToolOutcome>;
};
type ObservationService = { close(): Promise<void>; failed?: Promise<unknown> };

class ToolInvocationRejected extends Error {
  constructor(
    readonly status: number,
    readonly code: string,
  ) {
    super(code);
  }
}

/** Trusted platform handlers only. No Pi Harness, Session Kafka consumer,
 * resource owner, native writer, or user extension is constructed here. */
export async function startToolHost(
  options: {
    mcpTurnAdmittedByProjector?: boolean;
    sessionCommandCatalog?: boolean;
    scopedDirectoryNotices?: boolean;
    independentWorkspaceGrants?: boolean;
    turnReadUrl?(url: string): string;
    ordinaryTools?: ControlToolRegistry;
    versionRoute?: (serverAddress: string) => string;
    graceMs?: number;
    startObservation?(host: ObservedToolHost): Promise<ObservationService>;
  } = {},
) {
  const config = await loadToolHostConfig();
  const dispatchToken = options.independentWorkspaceGrants
    ? await resourceDispatchToken(config.supervisorManagementToken, config.sandboxControlToken)
    : undefined;
  const executableId = process.env.PI_CLOUD_TOOL_RELEASE_ID;
  if (!executableId || !/^[a-zA-Z0-9_.:-]{1,256}$/.test(executableId))
    throw new Error("Tool host requires an immutable code revision");
  const cleanup: Array<() => unknown | Promise<unknown>> = [];
  const active = new Set<AbortSignal>();
  const instanceId = randomUUID();
  const quiescence = new ControlPlaneQuiescence(instanceId, () => ({
    active: active.size,
    unsettled: 0,
  }));
  let accepting = true;
  let selected: ToolCatalogPublication | undefined;
  let closing: Promise<void> | undefined;
  let retryTimer: NodeJS.Timeout | undefined;
  let mcp: McpToolHostRuntime | undefined;
  let observation: ObservationService | undefined;
  const app = Fastify({ logger: false, bodyLimit: MAX_TOOL_RESPONSE_BYTES });
  const close = () =>
    (closing ??= (async () => {
      clearInterval(retryTimer);
      try {
        await observation?.close();
      } finally {
        accepting = false;
        quiescence.close();
        // Fastify drains existing requests, including retained tool versions.
        await app.close();
        for (const stop of cleanup.reverse()) await stop();
      }
    })());
  try {
    const observability = await startServiceObservability({
      serviceName: "pi-cloud-tool-host",
      defaultMetricsPort: 9476,
    });
    cleanup.push(() => observability.close());
    const database = createDatabase({ connectionString: config.databaseUrl, maxConnections: 8 });
    cleanup.push(() => database.destroy());
    const turnReads = options.turnReadUrl
      ? createDatabase({
          connectionString: options.turnReadUrl(config.databaseUrl),
          maxConnections: 4,
        })
      : undefined;
    if (turnReads) cleanup.push(() => turnReads.destroy());
    const images = await configuredImageAttachments(database);
    if (images) cleanup.push(() => images.blobs.close());
    const egress = new EnvHttpProxyAgent();
    cleanup.push(() => egress.close());
    const data = new ToolHostResourceClient({
      baseUrl: process.env.PI_CLOUD_SESSION_EXECUTION_BASE_URL ?? "http://session-runtime:4300",
      token: config.sandboxControlToken,
      ...(dispatchToken ? { dispatchToken } : {}),
    });
    let catalog: ReturnType<typeof createOrdinaryToolRegistry>;
    const skills = new SkillMarketService({
      database,
      ...(turnReads ? { turnContexts: turnReads } : {}),
      ...(images ? { blobs: images.blobs } : {}),
      maximumDepth: config.subagentTreePolicy.maximumDepth,
      catalog: () => catalog.read().tools,
      fetch: ((url: Parameters<typeof fetch>[0], init?: Parameters<typeof fetch>[1]) =>
        proxyFetch(url as Parameters<typeof proxyFetch>[0], {
          ...(init as Parameters<typeof proxyFetch>[1]),
          dispatcher: egress,
        })) as unknown as typeof fetch,
    });
    await skills.initialize();
    const generation = config.imageGeneration
      ? new ImageGenerationClient(config.imageGeneration)
      : undefined;
    if (generation) cleanup.push(() => generation.close());
    const tools =
      options.ordinaryTools ??
      createOrdinaryToolRegistry({
        independentTurns: options.independentWorkspaceGrants === true,
        database,
        skills,
        schedules: options.sessionCommandCatalog
          ? false
          : new SessionScheduleService({
              database: turnReads ?? database,
              environmentImageRevision: config.environmentImageRevision,
            }),
        ...(config.enabledControlTools
          ? {
              enabled: options.sessionCommandCatalog
                ? config.enabledControlTools.filter((t) => t !== "schedule")
                : config.enabledControlTools,
            }
          : {}),
        ...(images ? { images } : {}),
        ...(generation ? { imageGeneration: generation } : {}),
        imageIo: (call, action, signal) => data.imageIo(call, action, signal),
        exportSkill: (call, path, signal) => data.exportPackage(call, path, signal),
        prepareSkill: (call, content, digest, signal) =>
          data.preparePackage(call, content, digest, signal),
        refreshServices: (call) => data.refreshServices(call),
      });
    catalog = tools;
    // Availability configuration is part of the selected implementation too.
    // Restarting the same binary with a withdrawn tool is an explicit new release.
    const releaseId = createHash("sha256")
      .update(`${executableId}\0${catalog.read().revision}`)
      .digest("hex");
    const versioned = !!(options.versionRoute || process.env.PI_CLOUD_TOOL_HOST_VERSION_URL);
    const graceMs =
      options.graceMs ?? Number(process.env.PI_CLOUD_TOOL_HOST_GRACE_MS ?? 7 * 24 * 60 * 60 * 1000);
    const route = () => ({
      endpoint:
        options.versionRoute?.(app.listeningOrigin) ?? process.env.PI_CLOUD_TOOL_HOST_VERSION_URL!,
      graceMs,
    });
    const authority = new ToolCatalogAuthority(database);
    const publisher = new KafkaToolCatalogPublisher({
      brokers: config.kafkaBrokers,
      replicas: config.kafkaReplicas,
      instanceId,
      authorize: (snapshot) => authority.current(snapshot),
    });
    cleanup.push(() => publisher.close());
    const replayable = () =>
      tools
        .read()
        .tools.filter((tool) => tools.replayable(tool.name))
        .map((tool) => tool.name)
        .sort();
    const publishScoped = async (snapshot: ToolCatalogPublication) => {
      await publisher.publish(snapshot);
      await authority.confirmPublished(snapshot);
    };
    mcp = new McpToolHostRuntime({
      ...(options.mcpTurnAdmittedByProjector ? { turnAdmittedByProjector: true } : {}),
      database,
      databaseUrl: config.databaseUrl,
      releaseId,
      ...(config.mcpCredentialKey
        ? { vault: new McpCredentialVault(config.mcpCredentialKey) }
        : {}),
      fetch: ((url: Parameters<typeof fetch>[0], init?: Parameters<typeof fetch>[1]) =>
        proxyFetch(url as Parameters<typeof proxyFetch>[0], {
          ...(init as Parameters<typeof proxyFetch>[1]),
          dispatcher: egress,
        })) as unknown as typeof fetch,
      publish: options.scopedDirectoryNotices
        ? (snapshot) => authority.confirmPublished(snapshot)
        : publishScoped,
      report: (event) => operationalLog({ service: "pi-cloud-tool-host", level: "warn", event }),
    });
    cleanup.push(() => mcp!.close());
    let publicationPending = false;
    const publish = async (snapshot: ToolCatalogPublication) => {
      publicationPending = true;
      const publishSelection = async () => {
        await mcp!.adoptRelease();
        await publishScoped(snapshot);
      };
      try {
        await publishSelection();
      } catch (error) {
        // A reactivated host may still own a publisher fenced by the intervening release.
        // Republishing the same selected immutable snapshot is idempotent.
        if (!versioned || !(await authority.current(snapshot))) throw error;
        await publishSelection();
      }
      selected = snapshot;
      publicationPending = false;
    };
    const grantCredential = dispatchToken ? Buffer.from(`Bearer ${dispatchToken}`) : undefined;
    const credentials = Buffer.from(`Bearer ${config.supervisorManagementToken}`);
    app.addHook("onRequest", async (request, reply) => {
      if (request.url.startsWith("/health/")) return;
      const supplied = Buffer.from(request.headers.authorization ?? "");
      const required =
        request.routeOptions.url === GRANTED_WORKSPACE_TOOL_PATH ? grantCredential : credentials;
      if (!required || supplied.length !== required.length || !timingSafeEqual(supplied, required))
        return reply.code(401).send({ error: "unauthorized" });
    });
    if (options.independentWorkspaceGrants && !options.startObservation)
      installWorkspaceToolAdmission(
        app,
        () => accepting,
        (grant) => data.offerWorkspace(grant),
      );
    app.get("/health/live", async () => ({ live: true }));
    app.get("/health/ready", async (_request, reply) => {
      const retention = versioned
        ? await authority.retention(releaseId, route().endpoint)
        : undefined;
      const ready =
        accepting &&
        quiescence.status().phase === "open" &&
        (retention ? !!(retention.current || retention.acceptUntil) : !!selected);
      return reply.code(ready ? 200 : 503).send({ ready, active: active.size });
    });
    app.get(TOOL_HOST_MANIFEST_PATH, async () => ({
      releaseId,
      executableId,
      catalog: catalog.read(),
      replayable: replayable(),
      active: active.size,
      accepting,
      selected: await authority.read(),
      ...(versioned ? { retention: await authority.retention(releaseId, route().endpoint) } : {}),
    }));
    app.get(TOOL_HOST_DRAIN_PATH, async () => quiescence.status());
    app.post<{ Body: { id: string; action: "prepare" | "cancel" } }>(
      TOOL_HOST_DRAIN_PATH,
      async (request, reply) => {
        if (!request.body?.id || !["prepare", "cancel"].includes(request.body.action))
          return reply.code(400).send({ error: "invalid_drain_request" });
        if (request.body.action === "cancel") quiescence.cancel(request.body.id);
        else quiescence.prepare(request.body.id);
        return quiescence.status();
      },
    );
    app.post<{
      Body: {
        expectedGeneration: number;
        releaseId: string;
        revision: string;
        sessionCommands?: { endpoint: string; releaseId: string };
      };
    }>(TOOL_HOST_ACTIVATE_PATH, async (request, reply) => {
      if (request.body.releaseId !== releaseId || request.body.revision !== catalog.read().revision)
        return reply.code(409).send({ error: "tool_release_mismatch" });
      try {
        const requested = request.body.sessionCommands;
        if (requested && (!options.sessionCommandCatalog || !versioned))
          return reply.code(409).send({ error: "command_catalog_not_enabled" });
        const commands = requested
          ? await loadSessionCommandRoute(requested.endpoint, requested.releaseId)
          : undefined;
        const snapshot = await authority.select({
          releaseId,
          catalog: catalog.read(),
          replayable: replayable(),
          expectedGeneration: request.body.expectedGeneration,
          ...(versioned ? { versioned: { ...route(), ...(commands ? { commands } : {}) } } : {}),
        });
        await publish(snapshot);
        accepting = true;
        return {
          generation: snapshot.generation,
          revision: catalog.read().revision,
          ...(versioned ? { publicationRevision: snapshot.catalog.revision } : {}),
        };
      } catch {
        return reply.code(409).send({ error: "tool_catalog_activation_unconfirmed" });
      }
    });
    if (versioned)
      app.post<{ Body: { name: string; disabled: boolean; expectedGeneration: number } }>(
        "/internal/v1/tools/availability",
        async (request, reply) => {
          const { name, disabled, expectedGeneration } = request.body ?? {};
          if (
            typeof name !== "string" ||
            !/^[a-z][a-z0-9_]{0,63}$/.test(name) ||
            typeof disabled !== "boolean" ||
            !Number.isSafeInteger(expectedGeneration)
          )
            return reply.code(400).send({ error: "invalid_tool_policy" });
          try {
            const next = await authority.select({
              releaseId,
              catalog: catalog.read(),
              replayable: replayable(),
              expectedGeneration,
              versioned: { ...route(), availability: { name, disabled } },
            });
            await publish(next);
            return { generation: next.generation, disabled };
          } catch {
            return reply.code(409).send({ error: "tool_policy_update_unconfirmed" });
          }
        },
      );
    const executeTool = async (
      call: AcceptedControlToolCommand,
      requestedRelease: string,
      signal: AbortSignal,
      submitted?: () => void,
    ) => {
      const retained = versioned && !!call?.implementation && !call.implementation.catalogScope;
      if (!accepting || (!retained && !selected) || quiescence.status().phase !== "open")
        throw new ToolInvocationRejected(503, "tool_host_draining");
      const platform = selected;
      const combinedMcpAdmission =
        options.mcpTurnAdmittedByProjector && !!call?.implementation?.catalogScope;
      if (
        requestedRelease !== releaseId ||
        (!retained && !combinedMcpAdmission && !(await authority.current(platform!)))
      )
        throw new ToolInvocationRejected(412, "tool_release_changed");
      try {
        const {
          arguments: args,
          kind,
          nativeCallId,
          nativeSequence,
          invocationEntryId: _entry,
          ...dispatch
        } = call;
        parseControlToolDispatch(dispatch);
        if (
          kind !== "control_tool" ||
          typeof nativeCallId !== "string" ||
          !nativeCallId ||
          !Number.isSafeInteger(nativeSequence) ||
          nativeSequence < 1 ||
          !args ||
          typeof args !== "object"
        )
          throw Error("Invalid ordinary Tool invocation");
      } catch {
        throw new ToolInvocationRejected(409, "tool_invocation_invalid");
      }
      if (
        call.implementation?.releaseId !== releaseId ||
        (!call.implementation.catalogScope &&
          ((!retained && call.implementation.generation !== selected!.generation) ||
            (call.implementation.replay === "safe") !== replayable().includes(call.toolName)))
      )
        throw new ToolInvocationRejected(412, "tool_implementation_changed");
      if (retained) {
        const decision = await authority.admitOrdinary(
          call.implementation.generation,
          releaseId,
          call.toolName,
        );
        if (decision === "disabled") throw new ToolInvocationRejected(423, "tool_disabled");
        if (decision !== "accepted") throw new ToolInvocationRejected(410, "tool_version_expired");
      }
      // Admission and the active count are synchronous with respect to drain.
      if (!accepting || quiescence.status().phase !== "open")
        throw new ToolInvocationRejected(503, "tool_host_draining");
      if (signal.aborted) throw new ToolInvocationRejected(409, "tool_caller_disconnected");
      const invocation = AbortSignal.any([signal]);
      active.add(invocation);
      try {
        const outcome = call.implementation.catalogScope
          ? await mcp!.execute(
              call,
              () => !invocation.aborted,
              invocation,
              combinedMcpAdmission ? platform : undefined,
              submitted,
            )
          : await tools.execute(call, () => !invocation.aborted, invocation, submitted);
        const result = parseToolResultPayload({
          toolName: call.replyMode === "hostcall" ? "subagent-control" : call.toolName,
          toolCallId: call.nativeCallId,
          isError: outcome.isError ?? false,
          result: outcome.result,
          ...("directoryHint" in outcome && outcome.directoryHint
            ? { directoryHint: outcome.directoryHint }
            : {}),
        });
        return await encodeSessionImages(
          images?.codec,
          options.independentWorkspaceGrants
            ? { tenantId: call.scope.tenantId, turnId: call.scope.turnId }
            : { tenantId: call.scope.tenantId, runId: executionWorkId(call.scope) },
          result,
        );
      } catch (error) {
        if (error instanceof McpInvocationRefused)
          throw new ToolInvocationRejected(409, "mcp_invocation_not_admitted");
        throw new ToolInvocationRejected(502, "tool_execution_unconfirmed");
      } finally {
        active.delete(invocation);
      }
    };
    app.post<{ Body: { releaseId: string; command: AcceptedControlToolCommand } }>(
      TOOL_HOST_EXECUTE_PATH,
      async (request, reply) => {
        let call = request.body?.command;
        if (options.independentWorkspaceGrants) {
          try {
            call = { ...call, scope: readSessionTurnScope(call?.scope) };
          } catch {
            return reply.code(400).send({ error: "invalid_turn_scope" });
          }
        }
        const controller = new AbortController();
        const abort = () => {
          if (!reply.raw.writableEnded) controller.abort(Error("Tool caller disconnected"));
        };
        if (request.raw.aborted || reply.raw.destroyed) abort();
        request.raw.once("aborted", abort);
        reply.raw.once("close", abort);
        try {
          const result = await executeTool(call, request.body?.releaseId, controller.signal);
          return { operationId: call.operationId, releaseId, result };
        } catch (error) {
          if (error instanceof ToolInvocationRejected)
            return reply.code(error.status).send({ error: error.code });
          throw error;
        } finally {
          request.raw.off("aborted", abort);
          reply.raw.off("close", abort);
        }
      },
    );
    await app.listen({
      host: config.host,
      port: Number(process.env.PI_CLOUD_TOOL_HOST_PORT ?? 4310),
    });
    const restore = async () => {
      let snapshot = await authority.read();
      if (
        !snapshot ||
        (versioned &&
          snapshot.releaseId === releaseId &&
          snapshot.generation !== selected?.generation)
      )
        snapshot = await authority.select({
          releaseId,
          catalog: catalog.read(),
          replayable: replayable(),
          expectedGeneration: snapshot?.generation ?? 0,
          ...(versioned ? { versioned: route() } : {}),
        });
      if (
        snapshot.releaseId === releaseId &&
        (versioned || snapshot.catalog.revision === catalog.read().revision) &&
        selected?.generation !== snapshot.generation
      )
        await publish(snapshot);
    };
    await restore();
    mcp.start();
    if (options.startObservation) {
      const retained = new ToolHostClient({
        baseUrl: app.listeningOrigin,
        token: config.supervisorManagementToken,
        catalog: () => selected,
        scopedMcpAtHost: true,
        resolveVersion: (release, generation) => authority.versionEndpoint(generation, release),
        revokedVersion: async (generation, release, name) =>
          (await authority.admitOrdinary(generation, release, name)) === "disabled",
      });
      cleanup.push(() => retained.close());
      observation = await options.startObservation({
        workspace: (grant) => data.offerWorkspace(grant),
        async execute(command, signal, submitted) {
          if (
            command.implementation &&
            !command.implementation.catalogScope &&
            command.implementation.releaseId !== releaseId
          )
            return retained.execute(command, () => !signal.aborted, signal, submitted);
          try {
            return { packed: await executeTool(command, releaseId, signal, submitted) };
          } catch (error) {
            if (error instanceof ToolInvocationRejected) return toolHostRefusal(error.status);
            throw error;
          }
        },
      });
    }
    let retrying = false;
    retryTimer = setInterval(() => {
      if (retrying || closing || (selected && !publicationPending)) return;
      retrying = true;
      void restore()
        .catch(() =>
          operationalLog({
            service: "pi-cloud-tool-host",
            level: "warn",
            event: "tool.catalog_publication_pending",
          }),
        )
        .finally(() => {
          retrying = false;
        });
    }, 2000);
    retryTimer.unref();
    const stop = () => {
      void close().catch(() => {
        process.exitCode = 1;
      });
    };
    observation?.failed?.catch(() => {
      process.exitCode = 1;
      stop();
    });
    process.once("SIGTERM", stop);
    process.once("SIGINT", stop);
    return { app, close };
  } catch (error) {
    await close().catch(() => {});
    throw error;
  }
}

if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href)
  await startToolHost();
