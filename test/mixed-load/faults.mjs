// Opt-in failures in the disposable mixed-load process tree only.
import assert from "node:assert/strict";
import { ChildProcess } from "node:child_process";
import { once } from "node:events";
import { readFileSync, readdirSync, writeFileSync } from "node:fs";
import { open } from "node:fs/promises";
import { join } from "node:path";
import { setTimeout as delay } from "node:timers/promises";
import { fileURLToPath, pathToFileURL } from "node:url";
import { now } from "./meter.mjs";

const victims = new WeakSet();
export function isInjectedExit(child, code, signal) {
    return victims.has(child) && code === null && signal === "SIGKILL";
}

function roles(children, prefix) {
    const service = fileURLToPath(new URL("service.mjs", import.meta.url));
    const group = [...children].filter(([role]) => new RegExp("^" + prefix + "[0-9]+$").test(role));
    assert(group.length >= 2, "Use at least two " + prefix + " processes for this fault");
    for (const [role, child] of group) {
        assert(child instanceof ChildProcess && child.connected && child.exitCode === null &&
            child.spawnargs.at(-2) === service && child.spawnargs.at(-1) === role, "Expected a live benchmark child");
    }
    return group;
}

export function startFault({ kind, at, end, topic, pool, children, launch, stop, write, fail }) {
    assert(["worker", "projector", "partition", "partition-rebalance"].includes(kind), "Unknown fault");
    assert(/^mixed_[a-f0-9]{32}$/.test(topic), "Expected a disposable mixed-load topic");
    assert(Number.isFinite(at) && Number.isFinite(end) && end - at >= (kind === "worker" ? 45000 : 12000),
        "Allow at least 45 seconds after Worker loss or 12 seconds after other faults");
    const abort = new AbortController();
    const leases = new Map();
    const owners = new Map();
    const affected = new Set();
    const listeners = [];

    if (kind === "worker") {
        for (const [role, child] of roles(children, "worker")) {
            const observer = ({ faultClaims }) => {
                for (const [sid, lease] of faultClaims ?? []) leases.set(sid, { role, lease });
            };
            child.on("message", observer);
            listeners.push(() => child.off("message", observer));
        }
    }
    if (kind === "partition-rebalance") {
        for (const [role, child] of roles(children, "projector")) {
            const observer = ({ faultProjection }) => {
                if (Number.isInteger(faultProjection)) owners.set(faultProjection, role);
            };
            child.on("message", observer);
            listeners.push(() => child.off("message", observer));
        }
    }
    const detach = () => {
        for (const f of listeners.splice(0)) f();
    };
    async function crash() {
        const group = roles(children, "worker");
        const active = async () => (await pool.query(`
            SELECT session_id AS sid,lease_id,id AS turn,
                   extract(epoch from (lease_until-clock_timestamp()))*1000 AS remaining
            FROM pma_platform.turns WHERE state='running' AND lease_until>clock_timestamp()`)).rows;
        const owner = (row) => {
            const entry = leases.get(row.sid);
            return entry?.lease === row.lease_id ? entry.role : undefined;
        };
        const count = new Map();
        for (const row of await active()) count.set(owner(row), (count.get(owner(row)) ?? 0) + 1);
        const [role, child] = group.sort(([a], [b]) => (count.get(b) ?? 0) - (count.get(a) ?? 0))[0];
        assert(count.get(role), "No running Worker claims at injection time");
        if (abort.signal.aborted) return;
        const exit = once(child, "exit");
        const from = now();
        victims.add(child);
        assert(child.kill("SIGKILL"), "Could not stop the selected child");
        const [code, signal] = await exit;
        assert(isInjectedExit(child, code, signal), "Unexpected Worker exit");
        children.delete(role);
        const lost = (await active()).filter((row) => owner(row) === role);
        assert(lost.length, "No verified leases remain on the stopped Worker");
        for (const row of lost) affected.add(row.sid);
        write("fault", { kind, from, role, lost: lost.map(({ sid, turn, remaining }) => ({ sid, turn, remaining: +remaining })) });
        if (!abort.signal.aborted) await launch("worker" + group.length);
        write("replacement", { kind, from });
    }
    async function replace(target) {
        const group = roles(children, "projector");
        const role = target === undefined ? group[0][0] : owners.get(target);
        assert(group.some(([key]) => key === role), "Projected partition has no observed owner");
        const from = now();
        write("replace", { from, role });
        await stop(role);
        if (!abort.signal.aborted) await launch("projector" + group.length);
        write("replacement", { kind, from });
    }
    async function block() {
        let handoff;
        const db = await pool.connect();
        try {
            await db.query("BEGIN; SET LOCAL lock_timeout='1s'; SET LOCAL idle_in_transaction_session_timeout='8s'");
            const { rows: [row] } = await db.query(`
                SELECT partition FROM pi_durable.projection_offsets WHERE topic=$1 AND next_offset>0
                ORDER BY next_offset DESC,partition LIMIT 1 FOR UPDATE`, [topic]);
            assert(row, "No projected positions to lock");
            if (abort.signal.aborted) return;
            const from = now();
            write("fault", { kind, from, p: row.partition });
            if (kind === "partition-rebalance") handoff = replace(row.partition).catch(fail);
            await delay(5000, null, { signal: abort.signal });
            await db.query("ROLLBACK");
            write("release", { from });
        } finally {
            db.release(true);
            await handoff;
        }
    }
    async function inject() {
        await delay(Math.max(0, at - now()), null, { signal: abort.signal });
        const { rows: [row] } = await pool.query("SELECT current_database() AS name");
        assert.equal(row.name, topic, "Expected this run's temporary database");
        assert(now() < end, "Fault would start during accelerated drain");
        if (abort.signal.aborted) return;
        if (kind === "worker") return crash();
        if (kind === "projector") {
            write("fault", { kind, from: now() });
            return replace();
        }
        return block();
    }
    const done = inject().catch((error) => {
        if (!abort.signal.aborted || error.name !== "AbortError") fail(error);
    }).finally(detach);
    return {
        done,
        accepts: ({ sid, epoch }) => epoch === "1" || (epoch === "2" && affected.has(sid)),
        async close() {
            abort.abort();
            await done;
        },
    };
}

function dist(values) {
    if (!values.length) return { n: 0 };
    values.sort((a, b) => a - b);
    const at = (q) => +values[Math.ceil(q * values.length) - 1].toFixed(3);
    return { n: values.length, p50: at(0.5), p95: at(0.95), p99: at(0.99), max: at(1) };
}

export async function faultReport(dir) {
    const json = (name) => JSON.parse(readFileSync(join(dir, name + ".json"), "utf8"));
    const { start, end, fault, roots, projectors } = json("run");
    const { final } = json("final");
    assert(fault, "Use a --fault load");
    const events = { fault: [], db: [], replace: [], replacement: [], release: [], lockRetry: [], claim: [], guest: [] };
    const calls = new Map(), positions = new Map(), sessions = new Map(), batches = new Map();
    const files = readdirSync(dir).filter((f) => f.endsWith(".ndjson"));
    let tornTail = 0, published = 0;
    for (const file of ["driver.ndjson", ...files.filter((f) => f !== "driver.ndjson")]) {
        const trace = await open(join(dir, file));
        const role = file.slice(0, -7);
        try {
            let truncated = false;
            for await (const line of trace.readLines({ autoClose: false })) {
                assert(!truncated, "Corrupt trace before the last row");
                let e;
                try {
                    e = JSON.parse(line);
                } catch (error) {
                    if (fault !== "worker" || role !== events.fault[0]?.role) throw error;
                    const { size } = await trace.stat();
                    const { buffer } = await trace.read(Buffer.alloc(1), 0, 1, size - 1);
                    if (buffer[0] === 10) throw error;
                    truncated = true;
                    tornTail++;
                    continue;
                }
                if (e.type === "error") throw Error("Role error in " + role);
                if (e.type === "model") {
                    for (const { key, name } of e.calls) {
                        assert(!calls.has(key), "Duplicate model tool key");
                        calls.set(key, { sid: e.sid, done: e.done, name });
                    }
                } else if (e.type === "publish") {
                    assert.equal(sessions.get(e.sid) ?? e.p, e.p, "Session changed Kafka partition");
                    sessions.set(e.sid, e.p);
                    positions.set(e.p, Math.max(positions.get(e.p) ?? -1, e.o));
                    published++;
                } else if (e.type === "project") {
                    if (!batches.has(e.p)) batches.set(e.p, []);
                    batches.get(e.p).push({ ...e, role });
                } else if (Object.hasOwn(events, e.type)) events[e.type].push({ ...e, source: role });
            }
        } finally {
            await trace.close();
        }
    }
    const { db, guest, claim, replacement, replace, release, lockRetry } = events;
    assert.equal(events.fault.length, 1);
    const [{ from, kind, p, lost = [] }] = events.fault;
    assert(kind === fault && from >= start && from < end, "Missing in-window fault");
    const worker = kind === "worker";
    const rebalance = kind === "projector" || kind === "partition-rebalance";
    const locked = kind.startsWith("partition");
    assert.equal(replace.length, Number(rebalance));
    assert.equal(replacement.length, Number(rebalance || worker));
    assert.equal(release.length, Number(locked));
    const summary = { fault, seconds: (end - start) / 1000, atSec: (from - start) / 1000, tornTail, published };
    const affected = new Set(lost.map((x) => x.sid));
    const affectedParts = new Set(locked ? [p] : []);
    let projected = 0;
    for (const [part, tape] of batches) {
        tape.sort((a, b) => a.lo - b.lo);
        let next = 0;
        for (const batch of tape) {
            assert(batch.lo === next && batch.hi - batch.lo + 1 === batch.n, "Gap or overlap in projected Kafka offsets");
            next = batch.hi + 1;
        }
        projected += next;
        if (kind === "projector" && tape.findLast((b) => b.t <= from)?.role === replace[0].role) affectedParts.add(part);
    }
    for (const [part, hi] of positions) {
        assert(batches.get(part)?.at(-1).hi >= hi, "An acknowledged offset was not projected");
    }
    assert(projected > 0 && published > 0);
    Object.assign(summary, { projected, affectedPartitions: [...affectedParts].sort((a, b) => a - b) });
    const settled = new Map(final.map((r) => [r.sid, r]));
    assert(roots.every((r) => settled.has(r.id)), "Missing root Session");
    assert(final.every((r) => !r.pending && !r.tasks && !r.receipts && r.turns &&
        (r.epoch === "1" || (worker && affected.has(r.sid) && r.epoch === "2"))), "Unsettled work or unrelated takeover");
    const last = db.at(-1);
    assert(last?.t >= end && !last.lag && !last.running && !last.queued && !last.sleeping && !last.operations,
        "Incomplete drain");
    summary.drainedLag = last.lag;
    if (replacement.length) {
        assert(replacement[0].t < end, "Replacement did not start before drain");
        summary.replacementReadyMs = replacement[0].t - from;
    }
    if (worker) {
        const resumed = new Map();
        for (const r of claim.sort((a, b) => a.t - b.t)) {
            if (r.epoch === "2" && r.t > from && r.t < end && !resumed.has(r.sid)) resumed.set(r.sid, r);
        }
        const delays = [], overdue = [];
        for (const { sid, turn, remaining } of lost) {
            const row = resumed.get(sid);
            if (settled.get(sid)?.epoch === "1") continue;
            assert(row?.turn === turn && row.source !== events.fault[0].role, "Missing same-Turn takeover before drain");
            delays.push(row.t - from);
            overdue.push(row.t - events.fault[0].t - remaining);
        }
        assert(delays.length, "No verified Worker takeover");
        summary.worker = { lost: lost.length, sameTurnMs: dist(delays), afterLeaseMs: dist(overdue) };
    }
    if (rebalance) {
        const handoffs = [];
        let fresh = 0;
        for (const [part, tape] of batches) {
            const prior = tape.findLast((b) => b.t <= from);
            const next = tape.find((b) => b.t > from && b.t < end && b.role !== prior?.role);
            if (prior?.role === replace[0].role && next) handoffs.push({ part, ms: next.t - from });
            fresh += tape.filter((b) => b.role === "projector" + projectors && b.t < end).length;
        }
        assert(handoffs.length && fresh, "Projector handoff or new projection was not observed");
        if (locked) assert(handoffs.some((h) => h.part === p), "The locked partition did not switch owners");
        summary.rebalance = { freshBatches: fresh, firstCommitMs: dist(handoffs.map((h) => h.ms)) };
    }
    if (locked) {
        const unlocked = release[0].t;
        const resumed = batches.get(p)?.find((b) => b.t >= unlocked && b.t < end);
        const lag = db.filter((r) => r.t >= from && r.t < unlocked).map((r) => r.lagByPartition[p]);
        assert(resumed && lag.some((x) => x > 0), "No blocked backlog and subsequent projection before drain");
        summary.lock = { partition: p, heldMs: unlocked - from, retries: lockRetry.filter((r) => r.partition === p).length,
            peakLag: Math.max(...lag), nextCommitMs: resumed.t - unlocked };
    }
    const keys = new Set();
    for (const g of guest) {
        const call = calls.get(g.key);
        assert(call && call.name === g.name, "Guest call without matching model proposal");
        assert(!keys.has(g.key), "Duplicate Guest execution");
        keys.add(g.key);
        g.msToStart = g.from - call.done;
        assert(g.msToStart >= 0, "Guest execution before model completion");
        assert(worker || sessions.has(call.sid), "Cannot classify Guest Session");
        g.affected = worker ? affected.has(call.sid) : affectedParts.has(sessions.get(call.sid));
    }
    assert(keys.size, "No Guest calls for replay audit");
    summary.executions = {
        unique: keys.size, device: guest.filter((g) => g.device).length, duplicates: 0,
        affectedInFlight: guest.filter((g) => g.affected && g.from < from && g.t >= from).length,
    };
    const boundary = locked ? release[0].t : from + (worker ? 32000 : 10000);
    assert(boundary < end, "Insufficient recovery window");
    function window(a, b) {
        const starts = guest.filter((g) => g.from >= a && g.from < b);
        const stats = db.filter((d) => d.t >= a && d.t < b);
        const out = { seconds: (b - a) / 1000, totalLag: dist(stats.map((d) => d.lag)) };
        for (const label of ["affected", "other"]) {
            const target = label === "affected";
            const rows = starts.filter((g) => g.affected === target);
            const group = { startMs: dist(rows.map((g) => g.msToStart)), device: rows.filter((g) => g.device).length };
            if (!worker) {
                const parts = [...batches].filter(([p]) => affectedParts.has(p) === target);
                group.projected = parts.reduce((n, [, tape]) => n + tape.reduce((k, x) =>
                    k + (x.t >= a && x.t < b ? x.n : 0), 0), 0);
                group.lag = dist(stats.map((d) => Object.entries(d.lagByPartition)
                    .reduce((n, [p, lag]) => n + (affectedParts.has(+p) === target ? lag : 0), 0)));
            }
            out[label] = group;
        }
        return out;
    }
    summary.before = window(start, from);
    summary.during = window(from, boundary);
    summary.after = window(boundary, end);
    return summary;
}

if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
    const dir = process.argv[2];
    const report = await faultReport(dir);
    const text = JSON.stringify(report, null, 2) + "\n";
    writeFileSync(join(dir, "fault-report.json"), text);
    process.stdout.write(text);
}
