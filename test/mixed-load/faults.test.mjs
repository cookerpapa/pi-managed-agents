import { mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { expect, it, onTestFinished } from "vitest";
import { faultReport, isInjectedExit, startFault } from "./faults.mjs";
import { now } from "./meter.mjs";

it("restricts injection to the run database and real child processes", async () => {
    const options = { kind: "worker", at: now(), end: now() + 61000,
        children: new Map([["worker0", process], ["worker1", process]]) };
    expect(() => startFault(options)).toThrow(/disposable/);
    options.topic = "mixed_" + "0".repeat(32);
    expect(() => startFault(options)).toThrow(/live benchmark child/);
    expect(isInjectedExit(process, null, "SIGKILL")).toBe(false);
    const errors = [];
    const run = startFault({ ...options, kind: "partition", fail: (e) => errors.push(e),
        pool: { query: async () => ({ rows: [{ name: "other" }] }) } });
    await run.done;
    expect(errors[0].message).toContain("temporary database");
    await run.close();
});

it("cancels injection when the driver closes early", async () => {
    const at = now() + 60000;
    const run = startFault({ kind: "partition", at, end: at + 30000,
        topic: "mixed_" + "0".repeat(32), fail: (error) => { throw error; } });
    await run.close();
    await run.done;
});

function sample(kind, issue = "") {
    const dir = mkdtempSync(join(tmpdir(), "mixed-fault-"));
    onTestFinished(() => rmSync(dir, { recursive: true, force: true }));
    const save = (name, o) => writeFileSync(join(dir, name + ".json"), JSON.stringify(o));
    const trace = (name, rows, suffix = "") => writeFileSync(join(dir, name + ".ndjson"),
        rows.map((r) => JSON.stringify(r) + "\n").join("") + suffix);
    const worker = kind === "worker", rebalance = kind === "partition-rebalance" || kind === "projector";
    const locked = kind.startsWith("partition");
    save("run", { fault: kind, roots: [{ id: "s" }, { id: "h" }], start: 0, end: 65000, projectors: 2 });
    save("final", { final: [{ sid: "s", turns: 1, epoch: worker ? "2" : "1" },
        { sid: "h", turns: 1, epoch: issue === "unexpected" ? "2" : "1" }] });
    trace("driver", [
        { type: "fault", kind, from: 10000, t: 10010, p: locked ? 1 : undefined, role: worker ? "worker0" : undefined,
            lost: worker ? [{ sid: "s", turn: "a", remaining: 17000 }] : undefined },
        ...(rebalance ? [{ type: "replace", role: "projector0", t: 10020 }] : []),
        ...(rebalance || worker ? [{ type: "replacement", t: 14000 }] : []),
        { type: "db", t: 11000, lag: 9, lagByPartition: { 1: 8, 2: 1 } },
        ...(locked ? [{ type: "release", t: 15000 }] : []),
        { type: "db", t: 67000, lag: 0, lagByPartition: { 1: 0, 2: 0 } },
    ]);
    trace("worker0", [{ type: "publish", p: 1, o: 0, sid: "s" }, { type: "publish", p: 2, o: 0, sid: "h" }],
        worker ? '{"type":"pub' : "");
    trace("worker1", [{ type: "claim", sid: "s", t: issue === "late" ? 66000 : 28010,
        epoch: "2", turn: issue === "wrong" ? "b" : "a" }]);
    trace("projector0", [{ type: "project", p: 1, t: 5000, n: 1, lo: 0, hi: 0 }]);
    trace("projector1", [{ type: "project", p: 2, t: 11000, n: 1, lo: 0, hi: 0 }]);
    const offset = issue === "gap" ? 2 : 1;
    trace("projector2", [{ type: "project", p: 1, t: issue === "drain" ? 66000 : 15050, n: 1, lo: offset, hi: offset }]);
    trace("model", [
        { type: "model", sid: "s", done: 8000, calls: [{ name: "read", key: 3 }] },
        { type: "model", sid: "s", done: 50500, calls: [{ name: "read", key: 1 }] },
        { type: "model", sid: "h", done: 12500, calls: [{ name: "measure", key: 2 }] },
    ]);
    const device = { type: "guest", device: true, key: 2, name: "measure", from: 12525 };
    trace("execution", [device, { type: "guest", key: 1, name: "read", from: 50580 },
        { type: "guest", key: 3, name: "read", from: 8080, t: 12000 },
        ...(issue === "duplicate" ? [device] : [])]);
    return faultReport(dir);
}

it("matches the new epoch to the lost Turn and measures lease delay separately", async () => {
    const r = await sample("worker");
    expect(r.tornTail).toBe(1);
    expect(r.executions.affectedInFlight).toBe(1);
    expect(r.worker.sameTurnMs.p95).toBe(18010);
    expect(r.worker.afterLeaseMs.p95).toBe(1000);
    expect(r.during.other.startMs.p99).toBe(25);
    expect(r.after.affected.startMs.p95).toBe(80);
});

it.each(["partition", "projector", "partition-rebalance"])("reports impact on other partitions for %s", async (kind) => {
    const r = await sample(kind);
    expect(r.during.affected.lag.max).toBe(8);
    expect(r.during.other.projected).toBe(1);
    expect(r.during.other.device).toBe(1);
    if (kind !== "projector") expect(r.lock.nextCommitMs).toBe(50);
    if (kind !== "partition") expect(r.rebalance.firstCommitMs.n).toBe(1);
});

it.each(["wrong", "late", "duplicate", "unexpected", "gap"])("rejects invalid takeover evidence (%s)", async (issue) => {
    await expect(sample("worker", issue)).rejects.toThrow();
});

it("does not count projection during accelerated drain as a successful handoff", async () => {
    await expect(sample("partition-rebalance", "drain")).rejects.toThrow(/handoff/);
});
