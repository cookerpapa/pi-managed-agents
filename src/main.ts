import { readFile } from "node:fs/promises";
import { createServer, type RequestListener } from "node:http";
import type { KafkaWriter } from "./kafka-writer.ts";

function required(name: string): string {
    const value = process.env[name];
    if (!value?.trim()) throw new Error("Required environment variable: " + name);
    return value;
}

function positiveInteger(name: string, fallback?: number): number {
    const value = Number(process.env[name] ?? fallback);
    if (!Number.isSafeInteger(value) || value < 1) throw new Error("Invalid setting: " + name);
    return value;
}

function onShutdown(stop: () => Promise<void>): void {
    let stopping = false;
    const shutdown = () => {
        if (stopping) return;
        stopping = true;
        void stop().catch((error) => {
            console.error(error);
            process.exitCode = 1;
        });
    };
    process.once("SIGINT", shutdown);
    process.once("SIGTERM", shutdown);
}

async function workspaceStorage() {
    const { WorkspaceStorage } = await import("./workspace-storage.ts");
    const kind = required("PMA_STORAGE_TYPE");
    if (kind !== "cephfs" && kind !== "directory") throw Error("Unknown storage type");
    const storage = new WorkspaceStorage({
        root: required("PMA_STORAGE_ROOT"), poolId: required("PMA_STORAGE_POOL_ID"),
        ceph: kind === "cephfs" ? { filesystem: required("PMA_CEPH_FS"), group: required("PMA_CEPH_GROUP") } : undefined,
    });
    return { storage, kind };
}

async function gatewaySecret() {
    const secret = (await readFile(required("PMA_DEVICE_SECRET_FILE"), "utf8")).trim();
    if (secret.length < 32) throw Error("Use an independent secret for device service RPC");
    return secret;
}

async function deviceNetwork() {
    if (!process.env.PMA_DEVICE_ROUTES) return;
    const routes = JSON.parse(process.env.PMA_DEVICE_ROUTES);
    if (!routes || Array.isArray(routes) || !Object.keys(routes).length) throw Error("Expected device routes");
    for (const [name,endpoint] of Object.entries(routes)) {
        if (typeof endpoint !== "string" || !/^[a-z0-9_-]{1,64}$/.test(name))
            throw Error("Invalid device route");
        const url = new URL(endpoint);
        if (url.origin !== endpoint || (url.protocol !== "https:" &&
            !(url.protocol === "http:" && ["127.0.0.1","[::1]"].includes(url.hostname))))
            throw Error("Use HTTPS or loopback for private device routes");
    }
    return { routes, secret: await gatewaySecret() };
}

const mode = process.argv[2] ?? "worker";
if (mode === "init-storage") {
    const { storage } = await workspaceStorage();
    await storage.initialize();
    process.exit(0);
}

const databaseUrl = required("PMA_DATABASE_URL");
const { Pool } = await import("pg");
const { migratePostgres, checkPostgres } = await import("./postgres.ts");
const sandboxSecret = async () => (await readFile(required("PMA_SANDBOX_SECRET_FILE"), "utf8")).trim();
const fileSecret = async () => {
    if (!process.env.PMA_FILES_SECRET_FILE) return;
    const secret = (await readFile(required("PMA_FILES_SECRET_FILE"), "utf8")).trim();
    if (secret.length < 32) throw new Error("Use a private file service secret of at least 32 characters");
    return secret;
};
const workerSecret = async () => (await readFile(required("PMA_WORKER_SECRET_FILE"), "utf8")).trim();
const liveSecret = async () => {
    if (!process.env.PMA_LIVE_SECRET_FILE) return;
    const secret = (await readFile(required("PMA_LIVE_SECRET_FILE"), "utf8")).trim();
    if (secret.length < 32) throw new Error("Use a private live stream secret of at least 32 characters");
    return secret;
};
const admissionConnections = mode === "devices" ? 3 : 0;
const database = { connectionString: databaseUrl, connectionTimeoutMillis: 3000 };
const pool = new Pool({
    ...database, max: 10 - admissionConnections,
    idleTimeoutMillis: mode === "projector" ? 0 : 10_000,
    ...(mode === "worker" ? { statement_timeout: 10_000 } : {}),
    ...(mode === "fences" ? { statement_timeout: 10_000, query_timeout: 12_000 } : {}),
});
pool.on("error", (error) => console.error(error.message));

if (mode === "migrate" || mode === "migrate-metering") {
    try {
        if (mode === "migrate") await migratePostgres(pool);
        else await (await import("./metering.ts")).installMetering(pool);
    } finally {
        await pool.end();
    }
    process.exit(0);
}
if (mode !== "metering" && mode !== "usage-report") await checkPostgres(pool);

let control: RequestListener | undefined;
if (process.env.PMA_LIVENESS_PORT) {
    createServer((request, response) => {
        if (!request.url?.startsWith("/worker")) response.writeHead(204).end();
        else if (control) control(request, response);
        else response.writeHead(404).end();
    })
        .listen(positiveInteger("PMA_LIVENESS_PORT", 8319), "127.0.0.1").unref();
}

if (mode === "accounts" || mode === "create-user" || mode === "create-organization") {
    const login=async()=>({
        pool,
        origin:required("PMA_PUBLIC_ORIGIN"),
        secret:(await readFile(required("PMA_AUTH_SECRET_FILE"),"utf8")).trim(),
    });
    if(mode==="accounts") {
        const { createAccountServer }=await import("./account-api.ts");
        const { openaiDefaults } = await import("./agent-settings.ts");
        const secret = await liveSecret();
        const files = await fileSecret();
        const network = await deviceNetwork();
        const api=createAccountServer({
            devices: network ? {...network,url:required("PMA_DEVICE_URL")} : undefined,
            previewOrigin: process.env.PMA_PREVIEW_ORIGIN,
            mcpEnabled: process.env.PMA_MCP_ENABLED==="true",
            files: files ? { url: required("PMA_FILES_URL"), secret: files } : undefined,
            ...await login(),allowRegistration:process.env.PMA_ALLOW_REGISTRATION==="true",
            live: secret ? {secret, schedulerUrl:required("PMA_SCHEDULER_URL")} : undefined,
            defaults:openaiDefaults(required("PMA_MODEL_ID"), process.env.PMA_MODEL_IDS),
        });
        api.previews?.listen(positiveInteger("PMA_PREVIEW_PORT",8323),process.env.PMA_PREVIEW_HOST??"127.0.0.1");
        api.server.listen(positiveInteger("PMA_API_PORT",8320),process.env.PMA_API_HOST??"127.0.0.1");
        onShutdown(async()=>{await api.close();await pool.end();});
    } else {
        try {
            let input="";
            process.stdin.setEncoding("utf8");
            for await (const chunk of process.stdin) {
                input+=chunk;
                if(input.length>4096)throw new Error("Invalid input");
            }
            const body=JSON.parse(input);
            if(mode==="create-user"){
                const { provisionUser }=await import("./authentication.ts");
                console.log(JSON.stringify(await provisionUser(await login(),body)));
            }else{
                const { createOrganization }=await import("./tenant-control.ts");
                console.log(JSON.stringify(await createOrganization(pool,body.ownerId,body.name)));
            }
        }catch{
            console.error("Provisioning failed. Check input, configuration and existing accounts.");
            process.exitCode=1;
        }finally{await pool.end();}
    }
} else if (mode === "sandbox") {
    const { storage, kind } = await workspaceStorage();
    const { startSandboxService }=await import("./sandbox-service.ts");
    const { sandboxPrice } = await import("./sandbox-metering.ts");
    const backend=required("PMA_SANDBOX_BACKEND");
    const runtime=required("PMA_SANDBOX_RUNTIME");
    if(runtime!=="boxlite" && runtime!=="cube")throw Error("Unknown sandbox runtime");
    if(runtime==="cube" && kind!=="cephfs")throw Error("Cube requires a shared CephFS mount");
    const denyCidrs = process.env.PMA_SANDBOX_DENY_CIDRS?.split(",").map((s) => s.trim());
    const provider =
        runtime === "boxlite"
            ? await (
                  await import("./boxlite.ts")
              ).boxliteProvider({
                  denyCidrs,
                  home: required("PMA_BOXLITE_HOME"),
                  image: required("PMA_BOXLITE_IMAGE"),
                  cpus: positiveInteger("PMA_BOXLITE_CPUS", 2),
                  memoryMib: positiveInteger("PMA_BOXLITE_MEMORY_MIB", 1024),
              })
            : await (
                  await import("./cube.ts")
              ).cubeProvider({
                  denyCidrs,
                  api: required("PMA_CUBE_API"),
                  envd: required("PMA_CUBE_ENVD_URL"),
                  template: required("PMA_CUBE_TEMPLATE"),
                  user: required("PMA_CUBE_USER"),
                  apiKey: (await readFile(required("PMA_CUBE_KEY_FILE"), "utf8")).trim(),
                  receipts: required("PMA_CUBE_RECEIPTS"),
              });
    const files = await fileSecret();
    const { mcpRemote, publicMcpFetch } = await import("./mcp-remote.ts");
    const service = await startSandboxService({
        price: sandboxPrice(process.env.PMA_SANDBOX_PRICE),
        mcp: process.env.PMA_MCP_KEY_FILE ? {
            key: await readFile(required("PMA_MCP_KEY_FILE")),
            remote: mcpRemote(publicMcpFetch(denyCidrs)),
        } : undefined,
        fileSecret: files,
        pool,
        storage,
        provider,
        backend,
        secret: await sandboxSecret(),
        host: process.env.PMA_SANDBOX_HOST ?? "127.0.0.1",
        port: positiveInteger("PMA_SANDBOX_PORT", 8321),
        peers: process.env.PMA_SANDBOX_PEERS ? JSON.parse(process.env.PMA_SANDBOX_PEERS) : undefined,
        onError: (message) => console.error(message),
    });
    console.log("Sandbox execution service listening on port "+service.port);
    onShutdown(async()=>{await service.close();await pool.end();});
} else if (mode === "metering" || mode === "usage-report" || mode === "sandbox-report") {
    const { runMetering, usageReport } = await import("./metering.ts");
    const { priceBook, UsageError } = await import("./model-usage.ts");
    const controller = new AbortController();
    onShutdown(async () => controller.abort());
    try {
        if (mode === "sandbox-report") {
            const { sandboxReport } = await import("./sandbox-metering.ts");
            console.log(JSON.stringify(await sandboxReport(pool, process.argv.slice(3))));
        } else if (mode === "usage-report") {
            console.log(JSON.stringify(await usageReport(pool, process.argv.slice(3))));
        } else {
            const topic = required("PMA_USAGE_TOPIC");
            if (topic === process.env.PMA_KAFKA_TOPIC) throw new UsageError("Usage needs a dedicated topic");
            const file = process.env.PMA_METER_PRICES_FILE;
            const book = priceBook(file ? JSON.parse(await readFile(file, "utf8")) : []);
            await runMetering({ pool, brokers: required("PMA_KAFKA_BROKERS"), topic, book, signal: controller.signal });
        }
    } catch (error) {
        const reason = error instanceof UsageError ? error.message : "Check the database, usage topic and settings";
        console.error(mode, "failed.", reason);
        process.exitCode = 1;
    } finally {
        await pool.end();
    }
} else if (mode === "history-gc") {
    const { historyBacklog, sweepHistory } = await import("./history-gc.ts");
    try {
        const started = performance.now();
        const plan = await historyBacklog(pool);
        const apply = process.argv[3] === "--apply";
        if (apply && !(await pool.query(`
            SELECT FROM pg_constraint WHERE conrelid='pma_platform.turns'::regclass AND convalidated
                AND conname='turns_lease_requires_running'
                AND pg_get_expr(conbin,conrelid,true) = $expr$state = 'running'::text OR lease_id IS NULL$expr$
        `)).rowCount) throw Error("Migrate and validate Turn leases before history collection");
        const budget = process.env.PMA_GC_BATCHES === undefined ? undefined : positiveInteger("PMA_GC_BATCHES");
        const result = await sweepHistory(pool, apply ? budget : 0, positiveInteger("PMA_GC_MAX_MS", 60_000));
        const remaining = apply ? await historyBacklog(pool) : plan;
        console.log(JSON.stringify({ plan, apply, ...result, remaining, elapsedMs: Math.round(performance.now() - started) }));
    } finally {
        await pool.end();
    }
} else if (mode === "retention") {
    const { KafkaJS } = await import("@confluentinc/kafka-javascript");
    const { retainSessionLog } = await import("./kafka-retention.ts");
    const topic = required("PMA_KAFKA_TOPIC");
    const brokers = required("PMA_KAFKA_BROKERS").split(",").map(b => b.trim());
    const admin = new KafkaJS.Kafka({ kafkaJS: { brokers } }).admin();
    const apply = process.argv[3] === "--apply";
    await admin.connect();
    try {
        console.log(JSON.stringify({ topic, apply, partitions: await retainSessionLog(pool, admin, topic, apply) }));
    } finally {
        await Promise.all([admin.disconnect(), pool.end()]);
    }
} else if (mode === "projector") {
    const controller = new AbortController();
    const { runKafkaProjector } = await import("./kafka-projector.ts");
    const running = runKafkaProjector({
        pool,
        brokers: required("PMA_KAFKA_BROKERS"),
        topic: required("PMA_KAFKA_TOPIC"),
        signal: controller.signal,
        onLockRetry: (partition, attempt) => console.warn("Projection lock timeout, retrying partition", partition, attempt),
        onError: (error) => console.error(error instanceof Error ? error.message : "Kafka projection failed"),
    });
    onShutdown(async () => {
        controller.abort();
        await running;
        await pool.end();
    });
    await running;
} else if (mode === "scheduler") {
    await pool.end();
    const { startWakeScheduler } = await import("./wake-scheduler.ts");
    const scheduler = await startWakeScheduler({
        databaseUrl,
        liveSecret: await liveSecret(),
        kafkaTopic: process.env.PMA_KAFKA_TOPIC,
        secret: await workerSecret(),
        host: process.env.PMA_SCHEDULER_HOST ?? "127.0.0.1",
        port: positiveInteger("PMA_SCHEDULER_PORT", 8318),
        onError: (error) => console.error(error),
    });
    console.log("Worker wake scheduler listening on port " + scheduler.port);
    onShutdown(() => scheduler.close());
} else if (mode === "fences") {
    const { startFencePublisher } = await import("./fence-publisher.ts");
    const { connectKafkaWriter } = await import("./kafka-writer.ts");
    const kafka = await connectKafkaWriter(required("PMA_KAFKA_BROKERS"), required("PMA_KAFKA_TOPIC"), (error) => {
        console.error(error.message);
        process.exitCode = 1;
        process.kill(process.pid, "SIGTERM");
    });
    const publisher = startFencePublisher({
        pool, kafka, onError: (error) => console.error(error),
        onTimeout: () => process.exit(1),
    });
    onShutdown(async () => {
        const deadline = setTimeout(() => process.exit(1), 32_000);
        await publisher.close();
        await kafka.disconnect();
        await pool.end();
        clearTimeout(deadline);
    });
} else if (mode === "devices") {
    const { startDeviceGateway } = await import("./device-gateway.ts");
    const files = await fileSecret();
    const admissionPool = new Pool({ ...database, max: admissionConnections, application_name: "pma-device-admission" });
    admissionPool.on("error", (error) => console.error(error.message));
    const gateway = await startDeviceGateway({
        admissionPool,
        files: files ? { url: required("PMA_FILES_URL"), secret: files } : undefined,
        pool, secret:await gatewaySecret(), gateway:required("PMA_DEVICE_GATEWAY"), routes:(await deviceNetwork())?.routes,
        host:process.env.PMA_DEVICE_HOST, port:positiveInteger("PMA_DEVICE_PORT",8326),
        onError:()=>console.error("Device connection or delivery interrupted"),
    });
    let stopping = false;
    gateway.server.once("close",()=>{ if (!stopping) process.exit(1); });
    onShutdown(async () => {
        stopping = true;
        await gateway.close();
        await Promise.all([admissionPool.end(), pool.end()]);
    });
} else if (mode === "worker") {
    const baseUrl = required("PMA_PROXY_BASE_URL");
    const apiKey = (await readFile(required("PMA_PROXY_API_KEY_FILE"), "utf8")).trim();
    const { createModels } = await import("@earendil-works/pi-ai/models");
    const { openaiProvider } = await import("@earendil-works/pi-ai/providers/openai");
    const { startSessionWorker } = await import("./session-worker.ts");
    const { workerControl } = await import("./worker-control.ts");
    const modelId = required("PMA_MODEL_ID");
    const upstream = openaiProvider();
    const selected = upstream.getModels().find((model) => model.id === modelId);
    if (!selected) throw new Error("The Worker model is absent from the pinned Pi catalog");
    const catalog = upstream.getModels().map((model) => ({ ...model, baseUrl }));
    const models = createModels();
    models.setProvider({
        ...upstream,
        baseUrl,
        getModels: () => catalog,
        getAllModels: () => catalog,
        auth: { apiKey: {
            name: "Local proxy key",
            async resolve() { return { auth: { apiKey }, source: "proxy key file" }; },
        } },
    });
    let kafka: KafkaWriter | undefined;
    if (process.env.PMA_KAFKA_BROKERS || process.env.PMA_KAFKA_TOPIC) {
        const { connectKafkaWriter } = await import("./kafka-writer.ts");
        kafka = await connectKafkaWriter(required("PMA_KAFKA_BROKERS"), required("PMA_KAFKA_TOPIC"), (error) => {
            console.error(error.message);
            process.exitCode = 1;
            process.kill(process.pid, "SIGTERM");
        });
    }
    const memoryLimit = process.env.PMA_WORKER_MEMORY_MIB
        ? positiveInteger("PMA_WORKER_MEMORY_MIB", 1) * 1024 * 1024 : undefined;
    const endpoint = process.env.PMA_SANDBOX_URL;
    const token = endpoint ? await sandboxSecret() : undefined;
    const sandbox =
        endpoint && token ? (await import("./sandbox-service.ts")).sandboxClient(endpoint, token) : undefined;
    const skills =
        endpoint && token && sandbox
            ? {
                  submit: sandbox.submit,
                  catalog: (await import("./catalog-client.ts")).skillCatalog(endpoint, token),
              }
            : undefined;
    const { sandboxTools }=await import("./sandbox-tools.ts");
    const network = await deviceNetwork();
    const { deviceTools } = await import("./device-tools.ts");
    const { previewExtension }=await import("./app-preview.ts");
    const secret = await liveSecret();
    const management = await workerSecret();
    const worker = startSessionWorker({
        live: secret ? {secret,host:process.env.PMA_LIVE_HOST,port:positiveInteger("PMA_LIVE_PORT",8322)} : undefined,
        skills,
        mcp: process.env.PMA_MCP_ENABLED==="true" && endpoint && token && sandbox
            ? { submit: sandbox.submit, catalog: (await import("./catalog-client.ts")).mcpCatalog(endpoint, token) } : undefined,
        sessionExtensions:sandbox || network ? (jobs, lease)=>[
            ...(lease.managed && (network || lease.environmentSelection) ? [deviceTools(pool, network, jobs, lease, sandbox)]
                : sandbox ? [sandboxTools(jobs, sandbox)] : []),
            ...(sandbox && process.env.PMA_PREVIEW_ENABLED === "true" && lease.managed ? [previewExtension(lease,sandbox)] : []),
        ] : undefined,
        pool,
        models,
        usageProxy: process.env.PMA_CPA_USAGE === "true" ? baseUrl : undefined,
        kafka,
        agent: { model: { provider: selected.provider, modelId } },
        schedulerUrl: required("PMA_SCHEDULER_URL"),
        secret: management,
        memoryBudgetBytes: memoryLimit,
        initialCapacity: process.env.PMA_WORKER_INITIAL_HARNESSES ? positiveInteger("PMA_WORKER_INITIAL_HARNESSES", 1) : undefined,
        waitResidencyMs: Number(process.env.PMA_WORKER_WAIT_RESIDENCY_MS ?? 0),
        maxSessions: positiveInteger("PMA_WORKER_HARNESSES", 4),
        viewGrowthLimitBytes: positiveInteger("PMA_VIEW_GROWTH_MIB", 32) * 1024 * 1024,
        claimBatchSize: positiveInteger("PMA_WORKER_CLAIM_BATCH", 8),
        leaseMs: positiveInteger("PMA_LEASE_SECONDS", 30) * 1_000,
        cleanupTimeoutMs: positiveInteger("PMA_CLEANUP_SECONDS", 30) * 1_000,
        retireDrainMs: positiveInteger("PMA_RETIRE_DRAIN_SECONDS", 60) * 1_000,
        onError: (error) => console.error(error),
    });
    control = workerControl(worker, management);
    void worker.retired.then(() => process.exit(1));
    onShutdown(async () => {
        const graceMs = positiveInteger("PMA_DRAIN_SECONDS", 30) * 1_000;
        const deadline = setTimeout(() => process.exit(1), graceMs + 5_000);
        const stopped = await worker.stop(graceMs);
        if (!stopped) process.exit(1);
        await kafka?.disconnect();
        await pool.end();
        clearTimeout(deadline);
    });
} else {
    throw new Error("Expected migrate, migrate-metering, accounts, sandbox, init-storage, create-user, create-organization, worker, scheduler, fences, projector, metering, usage-report, sandbox-report, retention or history-gc");
}
