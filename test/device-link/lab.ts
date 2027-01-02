import { randomUUID as id } from "node:crypto";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { setTimeout as delay } from "node:timers/promises";
import { KafkaJS } from "@confluentinc/kafka-javascript";
import { createModels } from "@earendil-works/pi-ai/models";
import { fauxProvider } from "@earendil-works/pi-ai/providers/faux";
import { Pool } from "pg";
import type { AgentSettings } from "../../src/turn-record.ts";
import { provisionUser } from "../../src/authentication.ts";
import { boxliteProvider } from "../../src/boxlite.ts";
import { startFencePublisher } from "../../src/fence-publisher.ts";
import { migratePostgres, startSessionWorker, startWakeScheduler } from "../../src/index.ts";
import { runKafkaProjector } from "../../src/kafka-projector.ts";
import { connectKafkaWriter } from "../../src/kafka-writer.ts";
import { sandboxClient, startSandboxService } from "../../src/sandbox-service.ts";
import { SessionWakeNotifier } from "../../src/session-wake-notifier.ts";
import { TenantControl } from "../../src/tenant-control.ts";
import { WorkspaceStorage } from "../../src/workspace-storage.ts";

type Extensions = NonNullable<Parameters<typeof startSessionWorker>[0]["sessionExtensions"]>;

export async function openLab(base: string, live?: { agent: AgentSettings; models: ReturnType<typeof createModels> }, development=false) {
    const cleanup = new AsyncDisposableStack();
    const errors: unknown[] = [];
    const onError = (error: unknown) => { errors.push(error); };
    const db = "device_" + id().replaceAll("-", "");
    let retain = false;
    try {
        const admin = new Pool({ connectionString: base });
        cleanup.defer(() => admin.end());
        await admin.query("CREATE DATABASE " + db);
        cleanup.defer(async () => { if (!retain) await admin.query("DROP DATABASE " + db); });
        const url = new URL(base);
        url.pathname = "/" + db;
        const pool = new Pool({ connectionString: url.href });
        cleanup.defer(() => pool.end());
        if ((await pool.query("SELECT current_database() AS db")).rows[0].db !== db)
            throw Error("Expected the disposable device database");
        await migratePostgres(pool);
        const secret = id();
        const { userId } = await provisionUser(
            { pool, secret, origin: "https://trial.invalid" }, { username: "tester", password: id() },
        );
        const agent = live?.agent ?? { model: { provider: "lab", modelId: "faux-1" } };
        const wake = new SessionWakeNotifier(pool.options, onError);
        cleanup.defer(() => wake.close());
        const api = new TenantControl(pool, { agent }, wake);
        const tenantId: string = (await api.spaces(userId))[0].tenantId;
        const owner = { tenantId, userId };
        let { workspaceId }: { workspaceId: string } = await api.request(owner, "POST", ["workspaces"], { name: "Trial" });
        const grant = { ...owner, workspaceId, sessionId: id() };
        async function send(content: string, sessionId: string = grant.sessionId, personal = false) {
            await api.request(owner, "POST", ["sessions"], { content, sessionId,
                ...(personal ? {personal:true} : {workspaceId}), requestKey: id(), mode: "steer" });
            if (personal && sessionId === grant.sessionId) {
                workspaceId = (await pool.query("SELECT workspace_id FROM pma_platform.sessions WHERE session_id=$1",[sessionId])).rows[0].workspace_id;
                grant.workspaceId = workspaceId;
            }
        }

        const image = live ? undefined : process.env.PMA_TEST_BOXLITE_IMAGE;
        let files: {url:string;secret:string}|undefined;
        async function cloud(image?: string) {
            const root = await mkdtemp(join(process.env.PMA_TEST_VOLUME_PARENT ?? tmpdir(), "device-lab-"));
            cleanup.defer(async () => { if (!retain) await rm(root, { recursive: true }); });
            const storage = new WorkspaceStorage({ poolId: id(), root });
            await storage.initialize();
            const unavailable=async():Promise<never>=>{throw Error("Unexpected VM request");};
            const provider = image ? await boxliteProvider({ home: join(root, "runtime"), image, cpus: 1, memoryMib: 512 }) : {
                create:unavailable,find:unavailable,inspect:unavailable,destroy:unavailable,checkMount:unavailable,
                execute:unavailable,close:async()=>{},
            };
            const fileSecret=id();
            const service = await startSandboxService({ pool, provider, storage, secret, fileSecret, backend: "trial", onError });
            files={url:"http://127.0.0.1:"+service.port,secret:fileSecret};
            cleanup.defer(() => service.close());
            cleanup.defer(async () => {
                if (retain) return;
                retain = true;
                await api.request(owner, "POST", ["workspaces", workspaceId, "delete"], {});
                const deadline = Date.now() + 30_000;
                do {
                    await service.manager.sweep();
                    const active = await pool.query(`
                        SELECT FROM pma_platform.workspaces WHERE workspace_id=$1 AND storage_pool_id IS NOT NULL
                        UNION ALL SELECT FROM pma_platform.workspace_allocations WHERE workspace_id=$1`, [workspaceId]);
                    if (!active.rowCount) {
                        retain = false;
                        return;
                    }
                    await delay(100);
                } while (Date.now() < deadline);
                throw Error("Unconfirmed BoxLite cleanup, retaining " + db + " and " + root);
            });
            return image ? sandboxClient("http://127.0.0.1:" + service.port, secret):undefined;
        }
        const transport = image || development ? await cloud(image) : undefined;

        async function project(brokers: string) {
            const topic = "device-" + id();
            const admin = new KafkaJS.Kafka({ kafkaJS: { brokers: brokers.split(",") } }).admin();
            await admin.connect();
            cleanup.defer(() => admin.disconnect());
            const created = await admin.createTopics({ topics: [{ topic, numPartitions: 3, replicationFactor: 3,
                configEntries: [{ name: "min.insync.replicas", value: "2" }] }] });
            if (!created) throw Error("Disposable Kafka topic already exists");
            cleanup.defer(async () => { if (!retain) await admin.deleteTopics({ topics: [topic] }); });
            const writer = await connectKafkaWriter(brokers, topic);
            cleanup.defer(() => writer.disconnect());
            const cancel = new AbortController();
            const running = runKafkaProjector({ pool, brokers, topic, signal: cancel.signal, onError });
            cleanup.defer(async () => { cancel.abort(); await running; });
            const fences = startFencePublisher({ pool, kafka: writer, refreshMs: 100, onError });
            cleanup.defer(() => fences.close());
            return writer;
        }
        const brokers = process.env.PMA_TEST_KAFKA_BROKERS;
        const kafka = brokers ? await project(brokers) : undefined;
        const scheduler = await startWakeScheduler({ databaseUrl: url.href, secret, kafkaTopic: kafka?.topic, pollMs: 50, onError });
        cleanup.defer(() => scheduler.close());

        function worker(extensions: Extensions) {
            const models = live?.models ?? createModels();
            const faux = fauxProvider({ api: "lab-api", provider: "lab", tokensPerSecond: 999999 });
            if (!live) models.setProvider(faux.provider);
            const worker = startSessionWorker({
                pool, models, agent, secret, kafka, maxSessions: 1, leaseMs: 30_000, onError,
                schedulerUrl: "ws://127.0.0.1:" + scheduler.port + "/worker",
                sessionExtensions: extensions,
            });
            const stop = worker.stop;
            let stopped: Promise<boolean> | undefined;
            worker.stop = ms => stopped ??= stop(ms);
            cleanup.defer(async () => {
                try {
                    if (!await worker.stop(3000)) throw Error("Worker drain failed, retaining " + db);
                } catch (error) {
                    retain = true;
                    throw error;
                }
            });
            return { worker, faux };
        }
        return { pool, errors, grant, worker, send, files, transport, close: () => cleanup.disposeAsync() };
    } catch (error) {
        await cleanup.disposeAsync();
        throw error;
    }
}
