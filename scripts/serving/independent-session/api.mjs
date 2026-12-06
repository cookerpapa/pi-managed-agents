import { directoryAdminClient } from "../../../packages/control-plane/src/session-directory-admin.ts";
import { orderedPrunes } from "./ordered-prune.mjs";
import { Admin } from "@platformatic/kafka";
import { kafkaProducerLane } from "@pi-cloud/runtime-core/kafka-accepted-fact";
import { acceptSessionCompact, withdrawUnclaimedCompact } from "./compact-admission.mjs";
import { KafkaWorkerProducer } from "@pi-cloud/event-log";
import { randomUUID } from "node:crypto";
import { stopPublisher } from "../../experiments/minimal-session-storage/stop-publication.mjs";
import { openSessionApi } from "../../../packages/control-plane/src/session-api-main.ts";
import { createDatabase } from "@pi-cloud/database";
import { sql } from "kysely";
import { installation, openStore, schema, required, secret } from "./config.mjs";
import { segmentSchedules } from "./schedules.mjs";
import { readInputUploadsForUpdate } from "../../../packages/control-plane/src/workspace-upload-service.ts";
import { tenantRequestIdentity } from "../../../packages/control-plane/src/tenant-identity.ts";
import { segmentHistoryTransactions } from "../../../packages/control-plane/src/segment-history-transactions.ts";
import { ControlPlaneStoreError } from "../../../packages/control-plane/src/control-plane-store-error.ts";
import { ForkStorage } from "../../experiments/minimal-session-storage/fork-storage.mjs";
import { SegmentInputs } from "../../experiments/minimal-session-storage/segment-inputs.mjs";
import { installSegmentInputApi } from "../../experiments/minimal-session-storage/segment-input-api.mjs";
const pendingReads = new Set(["/v1/runs/:id"]);
const supportedWrites = new Set([
  "/v1/mcp/connections/:id",
  "/v1/mcp/connections/:id/refresh",
  "/v1/skills/:id/installation",
  "/v1/auth/register",
  "/v1/auth/login",
  "/v1/auth/logout",
  "/v1/projects",
  "/v1/workspaces/:id",
  "/v1/development-environments",
  "/v1/development-environments/:id/directory",
  "/v1/development-environments/:id/actions",
  "/v1/sessions/:id/uploads/:id",
  "/v1/sessions/:id/uploads/:id/from-attachment",
  "/v1/skills/imports",
  "/v1/resource-backends",
  "/v1/projects/:id/sessions",
  "/v1/sessions/:id/turns",
  "/v1/sessions/:id/stop",
  "/v1/sessions/:id/management-actions",
  "/v1/sessions/:id/queued-inputs/:id/actions",
  "/v1/sessions/:id/returned-inputs/acknowledgements",
  "/v1/sessions/:id/model",
  "/v1/conversations/:id/workspace",
  "/v1/conversations/:id/schedules/:id",
  "/v1/conversations/:id/compact",
  "/v1/conversations/:id/compact/:id/withdrawal",
  "/v1/conversations/:id/forks",
  "/v1/conversations/:id/prunes",
  "/v1/conversations/:id",
]);

export async function startIndependentSessionApi() {
  const failed = Promise.withResolvers();
  failed.promise.catch(() => {});
  const api = await openSessionApi(async () => {
    const config = await installation();
    const store = new ForkStorage(await openStore(config));
    const producer = new KafkaWorkerProducer({
      brokers: config.brokers,
      topic: config.topic,
      independentSessionLog: true,
      clientId: "pma-stop-api-" + randomUUID(),
      onFailure: (error) => failed.reject(error),
    });
    const bounds = new Admin({
      bootstrapBrokers: config.brokers,
      clientId: "pma-session-stop-position",
      autocreateTopics: false,
    });
    try {
      await producer.start();
      const reads = createDatabase({ connectionString: config.read, maxConnections: 5 });
      const inputs = (store.inputs = new SegmentInputs(
        store.db,
        stopPublisher(producer, config.partitions),
        async (session) => {
          const partitionIndex = kafkaProducerLane(session, config.partitions);
          const [result] = await bounds.listOffsets({
            topics: [{ name: config.topic, partitions: [{ partitionIndex, timestamp: -1n }] }],
          });
          const lane = result?.partitions[0];
          if (
            result?.name !== config.topic ||
            lane?.partitionIndex !== partitionIndex ||
            lane.offset < 0n
          )
            throw new ControlPlaneStoreError(
              "input_delivery_unavailable",
              "Session log position is unavailable",
            );
          return lane.offset;
        },
      ));
      return {
        close: async () => {
          await Promise.all([
            producer.close(),
            bounds.close(),
            reads.destroy(),
            store.db.destroy(),
          ]);
        },
        layout: {
          directoryAdmin: directoryAdminClient(
            required("PI_CLOUD_SUBAGENT_EXECUTOR_URL"),
            await secret("PI_CLOUD_SUPERVISOR_MANAGEMENT_TOKEN"),
          ),
          sessionCompactCommands: {
            accept: (...args) => acceptSessionCompact(store.db, ...args),
            withdraw: (...args) => withdrawUnclaimedCompact(store.db, ...args),
          },
          schedules: segmentSchedules(reads, inputs),
          conversationReadDatabase: reads,
          rootMessageHistory: true,
          flowRootHistory: true,
          registerSessionHistory: async (tx, tenant, id) => {
            const {
              rows: [old],
            } = await sql`select current_setting('search_path') as path`.execute(tx);
            await sql`select set_config('search_path',${schema + ",public"},true)`.execute(tx);
            await store.registerIn(tx, tenant, [id]);
            await sql`select set_config('search_path',${old.path},true)`.execute(tx);
          },
          messageHistoryMutations: {
            ...segmentHistoryTransactions(schema, true),
            sessionReadSchema: "pma_session_reads",
            orderedPrune: orderedPrunes(store.db, producer, config.partitions),
          },
          mountSessionInputs(server) {
            server.addHook("preHandler", async (req, res) => {
              const route = req.routeOptions.url?.replaceAll(/:[A-Za-z][A-Za-z0-9]*/g, ":id");
              if (!route) return;
              const read = ["GET", "HEAD", "OPTIONS"].includes(req.method);
              if (read ? pendingReads.has(route) : !supportedWrites.has(route))
                return res.code(501).send({
                  error: {
                    code: "unsupported_operation",
                    message: "This operation is outside the independent Session deployment.",
                  },
                });
            });
            installSegmentInputApi(server, inputs, async (req, session) => {
              const identity = tenantRequestIdentity(req);
              if (!identity || (req.method !== "GET" && identity.role === "viewer")) return;
              const canAddressChild =
                req.method === "GET" ||
                (req.method === "POST" &&
                  [
                    "/v1/sessions/:session/stop",
                    "/v1/sessions/:session/management-actions",
                  ].includes(req.routeOptions.url));
              const {
                rows: [s],
              } =
                await sql`select s.id from sessions s join public.sessions p on p.tenant_id=s.tenant_id and p.id=s.id
            where s.tenant_id=${identity.tenantId}::uuid and s.id=${session}::uuid and p.pruned_at is null and (s.parent_session_id is null or ${canAddressChild}::boolean)`.execute(
                  store.db,
                );
              if (!s) return;
              return {
                tenant: identity.tenantId,
                sender: identity.userId,
                resolveUploads: async (ids, tx, workspace) => {
                  if (!workspace)
                    throw new ControlPlaneStoreError(
                      "conflict",
                      "Session workspace is unavailable",
                    );
                  const uploads = await readInputUploadsForUpdate(tx, {
                    tenantId: identity.tenantId,
                    sessionId: session,
                    workspaceId: workspace.workspaceId,
                    workingDirectory: workspace.cwd,
                    ids,
                  });
                  if (uploads.some((f) => f.image))
                    throw new ControlPlaneStoreError(
                      "invalid_request",
                      "Image input preparation is unavailable in this installation",
                    );
                  return uploads;
                },
              };
            });
          },
        },
      };
    } catch (error) {
      await Promise.all([producer.close(), bounds.close(), store.db.destroy()]);
      throw error;
    }
  });
  return { ...api, failed: failed.promise };
}
