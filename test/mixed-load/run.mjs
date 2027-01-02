import assert from "node:assert/strict";
import { fork } from "node:child_process";
import { randomUUID as uuid } from "node:crypto";
import { once } from "node:events";
import { mkdirSync, mkdtempSync, readFileSync, readdirSync, rmSync, writeFileSync } from "node:fs";
import { createServer } from "node:net";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { setTimeout as sleep } from "node:timers/promises";
import { parseArgs } from "node:util";
import { Pool } from "pg";
import { KafkaJS } from "@confluentinc/kafka-javascript";
import { migratePostgres } from "../../src/postgres.ts";
import { actors, traffic } from "./traffic.mjs";
import { meter, now } from "./meter.mjs";
import { seedHistory } from "./seed.mjs";
import { parseReadWidths, population, profiles } from "./workload.mjs";

const { values: v } = parseArgs({
    options: {
        burst: { type: "boolean" },
        lifecycle: { type: "boolean" },
        fault: { type: "string" },
        "fault-at": { type: "string" },
        "late-replies": { type: "boolean" },
        ...Object.fromEntries(
            [
                "sessions",
                "seconds",
                "seed",
                "slots",
                "initial",
                "hold-ms",
                "memory-mib",
                "workers",
                "projectors",
                "out",
                "rate",
                "pace",
                "profile",
                "read-widths",
                "history",
                "ramp",
                "viewers",
                "warmup",
            ].map((k) => [k, { type: "string" }]),
        ),
    },
});
const n = Number(v.sessions ?? 256),
    workers = Number(v.workers ?? 1),
    projectors = Number(v.projectors ?? 2);
const pace = Number(v.pace ?? 1),
    seconds = Number(v.seconds ?? 180),
    warmup = Number(v.warmup ?? 15);
const slots = Number(v.slots ?? n / workers);
const initial = Number(v.initial ?? slots);
const holdMs = Number(v["hold-ms"] ?? 0);
const memoryMiB = Number(v["memory-mib"] ?? 4096);
assert(Number.isInteger(initial) && initial > 0 && initial <= slots);
assert(Number.isSafeInteger(holdMs) && holdMs >= 0 && Number.isSafeInteger(memoryMiB) && memoryMiB > 0);
const rate = Number(v.rate ?? 0),
    lateReplies = Boolean(v["late-replies"]);
const viewers = Number(v.viewers ?? 0.25),
    ramp = 1000 * Number(v.ramp ?? 6),
    seed = v.seed ?? "mixed-1";
assert(
    [n, workers, projectors, slots].every((x) => Number.isInteger(x) && x > 0) &&
        workers * slots <= 4096 &&
        projectors <= 8,
);
assert(
    n <= 4096 &&
        workers <= 32 &&
        pace >= 0.01 &&
        pace <= 2 &&
        viewers >= 0 &&
        viewers <= 1 &&
        warmup >= 0 &&
        ramp >= 0 &&
        seconds >= 5 &&
        seconds <= 7200,
);
assert(Number.isFinite(warmup + ramp) && rate >= 0 && Number.isFinite(rate) && n + Math.floor(rate * seconds) <= 4096);
assert(!v.profile || profiles.includes(v.profile));
const lifecycle = !!v.lifecycle || ["device", "reminder"].includes(v.profile);
const faultAt = Number(v["fault-at"] ?? seconds / 3);
assert(v.fault === undefined || ["worker", "partition", "projector", "partition-rebalance"].includes(v.fault));
assert(v.fault || v["fault-at"] === undefined);
if (v.fault) {
    assert(faultAt > 0 && seconds - faultAt >= (v.fault === "worker" ? 45 : 12));
    if (v.fault === "worker") assert(workers >= 2);
    if (v.fault === "projector" || v.fault === "partition-rebalance") assert(projectors >= 2);
}
const injector = v.fault && await import("./faults.mjs");
const readWidths = parseReadWidths(v["read-widths"]);
if (readWidths) assert(v.profile === "inspect", "Use --read-widths with --profile inspect");
const url = new URL(process.env.PMA_TEST_DATABASE_URL);
const brokers = process.env.PMA_TEST_KAFKA_BROKERS;
assert(
    url.hostname === "127.0.0.1" && brokers.split(",").every((b) => /^127\.0\.0\.1:\d+$/.test(b)),
    "Use disposable loopback services",
);
const rootDb = new Pool({ connectionString: url.href, max: 1 });
const db = "mixed_" + uuid().replaceAll("-", ""),
    topic = db;
url.pathname = "/" + db;
const dir = resolve(v.out ?? join(tmpdir(), db));
mkdirSync(dir, { mode: 0o700 });
const scratch = mkdtempSync(join(tmpdir(), "pi-mixed-"));
const file = join(scratch, "config.json");
const pool = new Pool({ connectionString: url.href, max: 6 });
const admin = new KafkaJS.Kafka({ kafkaJS: { brokers: brokers.split(",") } }).admin();
const order = v.history ?? (v.profile ? "growing" : "mixed");
assert(["mixed", "growing"].includes(order));
const more = population(Math.floor(seconds * rate), seed + "/extra", v.profile, order, lifecycle);
const roots = [...population(n, seed, v.profile, order, lifecycle), ...more.map((r) => ({ ...r, index: r.index + n }))].map(
    (r) => ({ ...r, id: uuid() }),
);
const admission = { initial, holdMs, memoryMiB, burst: !!v.burst, lifecycle, fault: v.fault, faultAt: v.fault && faultAt };
const cfg = {
    ...admission,
    readWidths,
    n,
    rate,
    lateReplies,
    workers,
    projectors,
    seconds,
    warmup,
    seed,
    pace,
    viewers,
    ramp,
    roots,
    slots,
    dir,
    secret: uuid() + uuid(),
    databaseUrl: url.href,
    brokers,
    topic,
    model: "gpt-6-luna",
    scratch,
};
const children = new Map();
let failure;
function fail(e) {
    if (!failure) {
        failure = e;
        console.error("load failure", e.message);
    }
}
function check() {
    if (failure) throw failure;
}
const { write, close } = meter(dir, "driver");
const save = (name, value) => writeFileSync(join(dir, name + ".json"), JSON.stringify(value, null, 2) + "\n");
const tempFiles = readdirSync("/sys/class/hwmon")
    .map((d) => "/sys/class/hwmon/" + d)
    .filter((d) => ["k10temp", "coretemp"].includes(readFileSync(d + "/name", "utf8").trim()))
    .flatMap((d) =>
        readdirSync(d)
            .filter((f) => /^temp\d+_input$/.test(f))
            .map((f) => join(d, f)),
    );
const guard = setInterval(() => {
    const available = Number(readFileSync("/proc/meminfo", "utf8").match(/MemAvailable: *(\d+)/)[1]);
    if (available < 5 * 1024 * 1024) fail(Error("Memory reserve reached"));
    const temp = Math.max(0, ...tempFiles.map((f) => Number(readFileSync(f, "utf8")))) / 1000;
    if (temp >= 90) fail(Error("CPU thermal guard"));
    write("thermal", { temp, available });
}, 500);
for (const sig of ["SIGTERM", "SIGINT"]) process.once(sig, () => fail(Error(sig)));
async function launch(role, script = "service") {
    writeFileSync(file, JSON.stringify(cfg), { mode: 0o600 });
    const child = fork(new URL("./" + script + ".mjs", import.meta.url), [role], {
        env: { PATH: process.env.PATH, HOME: scratch, TZ: "UTC", PMA_MIX_CONFIG: file },
        execArgv: [],
        stdio: ["ignore", "ignore", "inherit", "ipc"],
    });
    children.set(role, child);
    child.on("exit", (code, signal) => {
        if (injector?.isInjectedExit(child, code, signal)) return;
        if (children.get(role) === child || code !== 0) fail(Error(role + " exited " + code));
    });
    const [data] = await Promise.race([
        once(child, "message"),
        once(child, "exit").then(() => {
            throw Error(role + " startup failed");
        }),
        sleep(30000, 0, { ref: false }).then(() => {
            throw Error(role + " startup timeout");
        }),
    ]);
    if (data.devicePort) cfg.devicePort = data.devicePort;
    return data.port;
}
async function stop(role) {
    const child = children.get(role);
    if (!child) return;
    children.delete(role);
    if (child.exitCode !== null || child.signalCode) return;
    const end = once(child, "exit");
    const timer = setTimeout(() => child.kill("SIGKILL"), 20000);
    if (failure) child.kill("SIGKILL");
    else child.send("stop");
    await end;
    clearTimeout(timer);
}
const q = async (s, args = []) => (await pool.query(s, args)).rows;
async function stats() {
    const [rows, ends] = await Promise.all([
        q("select partition,next_offset from pi_durable.projection_offsets where topic=$1", [topic]),
        admin.fetchTopicOffsets(topic),
    ]);
    const pg = new Map(rows.map((x) => [x.partition, Number(x.next_offset)]));
    const lag = ends.map((x) => Number(x.offset) - Number(pg.get(x.partition) ?? 0));
    const [sys] = await q(`SELECT pg_wal_lsn_diff(pg_current_wal_insert_lsn(),'0/0')::float8 wal,
        (select count(*)::int from pg_stat_activity where datname=current_database()) connections,
        (select count(*)::int from pma_platform.turns where lease_id is not null and lease_until<clock_timestamp()) expired,
        (select count(*)::int from pma_platform.tool_operations) operations,
        (select count(*)::int from pma_platform.turns where state='completed') completed,
        (select count(*)::int from pma_platform.turns where state='sleeping') sleeping,
        (select count(*)::int from pma_platform.turns where state='queued') queued,
        (select count(*)::int from pma_platform.turns where state='running') running,
        (select count(*)::int from pma_platform.user_or_agent_messages where source='schedule') reminders,
        (select sum(num_timed+num_requested)::int from pg_stat_checkpointer) checkpoints,
        (select count(*)::int from pg_stat_activity where wait_event='WALWrite') walWaiting,
        (select count(*)::int from pg_stat_activity where datname=current_database() and wait_event_type='Lock') locks`);
    const back = lag.reduce((a, b) => a + b, 0);
    const lagByPartition = v.fault ? Object.fromEntries(ends.map((x, i) => [x.partition, lag[i]])) : undefined;
    write("db", { ...sys, lag: back, maxLag: Math.max(...lag), lagByPartition });
    return { ...sys, lag: back };
}
let connected = false,
    created = false,
    dbCreated = false,
    feed, devices, faults,
    timer;
try {
    await rootDb.query("create database " + db);
    dbCreated = true;
    assert.equal((await q("select current_database() as n"))[0].n, db);
    await migratePostgres(pool);
    await admin.connect();
    connected = true;
    await admin.createTopics({
        topics: [
            {
                topic,
                numPartitions: 12,
                replicationFactor: 3,
                configEntries: [
                    { name: "min.insync.replicas", value: "2" },
                    { name: "retention.ms", value: "-1" },
                ],
            },
        ],
    });
    created = true;
    await seedHistory(pool, roots);
    // Exclude direct PostgreSQL fixture writes and the template Sessions used for cloning.
    const initialNextSeq = Object.fromEntries((await q(
        "SELECT session_id,next_seq FROM pi_durable.sessions WHERE session_id=ANY($1::uuid[])",
        [roots.map((r) => r.id)],
    )).map((r) => [r.session_id, r.next_seq]));
    const reserve = createServer().listen(0, "127.0.0.1");
    await once(reserve, "listening");
    cfg.origin = "http://127.0.0.1:" + reserve.address().port;
    reserve.close();
    cfg.executor = "http://127.0.0.1:" + (await launch("execution", "execution"));
    cfg.schedulerUrl = "ws://127.0.0.1:" + (await launch("control")) + "/worker";
    await launch("api");
    const users = await actors(pool, cfg);
    if (lifecycle) {
        const { startDevices } = await import("./devices.mjs");
        devices = await startDevices(cfg, users, write, fail);
    }
    cfg.proxy = "http://127.0.0.1:" + (await launch("model", "model")) + "/v1";
    for (let i = 0; i < projectors; i++) await launch("projector" + i);
    for (let i = 0; i < workers; i++) await launch("worker" + i);
    await sleep(2500);
    check();
    feed = traffic(cfg, users, write, fail, (granted) => children.get("model").send({ granted }));
    const opening = now() + 100,
        start = opening + ramp + warmup * 1000,
        end = start + seconds * 1000;
    const burstAt = v.burst ? start + 1000 : undefined;
    if (burstAt) children.get("model").send({ burstAt });
    save("run", {
        toolTrace: 1,
        initialNextSeq,
        readWidths,
        ...admission,
        burstAt,
        node: process.version,
        n,
        slots,
        order,
        rate,
        lateReplies,
        workers,
        projectors,
        pace,
        seconds,
        viewers,
        ramp,
        warmup,
        roots,
        opening,
        start,
        end,
        seed,
    });
    if (injector) faults = injector.startFault({
        kind: v.fault, at: start + faultAt * 1000, end, topic, pool, children, launch, stop, write, fail,
    });
    feed.schedule(opening, start, end);
    let busy = new Map(),
        last = 0,
        report = 0;
    timer = setInterval(() => feed.tick(busy), 10);
    console.log("Opened", slots * workers, "slots for", seconds, "seconds", dir);
    while (now() < end) {
        check();
        const ts = now();
        const states = await q(
            "select session_id,id from pma_platform.turns where state in ('queued','running','sleeping')",
        );
        busy = new Map(states.map((x) => [x.session_id, x.id]));
        if (!rate && ts - opening > ramp + 500 && now() < end) feed.refill(busy, ts);
        if (ts - last >= 980) {
            const state = await stats();
            last = ts;
            if (ts - report >= 14000) {
                console.log("time", Math.floor((ts - start) / 1000), JSON.stringify(state));
                report = ts;
            }
        }
        await sleep(Math.max(1, Math.min(250, end - now())));
    }
    clearInterval(timer);
    await faults?.done;
    feed.tick(busy);
    devices?.drain();
    children.get("execution").send("drain");
    children.get("model").send("drain");
    await feed.close();
    feed = null;
    let quiet = 0;
    while (quiet < 3) {
        check();
        const s = await stats();
        if (now() - end > 90000) throw Error("Incomplete drain " + JSON.stringify(s));
        quiet = s.running + s.sleeping + s.queued + s.operations + s.lag === 0 ? quiet + 1 : 0;
        await sleep(300);
    }
    const counts = await q(
        "select source,state,mode,count(*)::int as n from pma_platform.user_or_agent_messages group by source,state,mode",
    );
    const final = await q(`SELECT s.session_id AS sid,f.epoch,n.next_seq AS "nextSeq",
        (select count(*)::int from pma_platform.turns t where t.session_id=s.session_id) turns,
        (select count(*)::int from pma_platform.user_or_agent_messages m where m.session_id=s.session_id and m.state in ('pending','sending')) pending,
        (select count(*)::int from pi_durable.tasks t where t.session_id=s.session_id and t.status<>'terminal') tasks,
        (select count(*)::int from pi_durable.submissions r where r.session_id=s.session_id and r.status in ('placed','queued')) receipts
        FROM pma_platform.sessions s JOIN pma_platform.session_fencing f USING(session_id)
        LEFT JOIN pi_durable.sessions n USING(session_id)
        WHERE EXISTS (SELECT FROM pma_platform.turns t WHERE t.session_id=s.session_id)`);
    save("final", { drained: now(), counts, final });
    const settled = new Set(final.map((row) => row.sid));
    assert(
        roots.every((r) => settled.has(r.id)),
        "Incomplete primary arrivals",
    );
    assert(
        final.every((r) => !r.pending && !r.tasks && !r.receipts && (faults ? faults.accepts(r) : r.epoch === "1") && r.turns),
        "Unsettled work or unexpected takeover",
    );
    console.log("Settled", final.length, "Sessions");
} catch (e) {
    fail(e);
    throw e;
} finally {
    clearInterval(timer);
    clearInterval(guard);
    if (!failure) await feed?.close().catch(fail);
    await faults?.close();
    await devices?.close().catch(fail);
    await Promise.all([...children.keys()].map(stop));
    await close();
    rmSync(scratch, { force: true, recursive: true });
    if (created) await admin.deleteTopics({ topics: [topic] });
    if (connected) await admin.disconnect();
    await pool.end();
    if (dbCreated) await rootDb.query("drop database " + db);
    await rootDb.end();
}
check();
