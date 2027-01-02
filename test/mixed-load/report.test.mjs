import { spawnSync } from "node:child_process";
import { existsSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import { expect, it } from "vitest";

const grouped = ["group", "projection", "storage", "swapped", "stale", "direct", "archive"];
it.each(["pass", "runtime", "counts", "width", "reminders", "missingMail", ...grouped])("checks mixed load traces (%s)", (kind) => {
    const failed = !["pass", "group", "width", "archive", "reminders"].includes(kind);
    const dir = mkdtempSync(join(tmpdir(), "pma-report-"));
    try {
        const path = (name) => join(dir, name);
        const roots = [{ id: "s", profile: "chat" }];
        const run = { roots, n: 1, workers: 1, opening: 0, start: 100, end: 5100, seconds: 5 };
        const final = [{ sid: "s", turns: 1 }];
        const events = [
            { type: "post", kind: "start", sid: "s", from: 0, t: 20, due: 0 },
            { type: "claim", sid: "s", t: 30 },
            { type: "db", operations: 0, queued: 0, checkpoints: 0, t: 110, wal: 0, lag: 1, running: 1 },
            { type: "publish", sid: "s", p: 0, o: 1, bytes: 100, failed: 0, entries: [], state: [], from: 120, t: 125 },
            { type: "project", p: 0, lo: 1, hi: 1, n: 1, from: 130, t: 140 },
            { type: "db", operations: 0, queued: 0, checkpoints: 0, t: 5000, wal: 1024, lag: 0, running: 0 },
        ];
        let counts;
        if (kind === "reminders" || kind === "missingMail") {
            run.lifecycle = true;
            run.toolTrace = 1;
            counts = [{ source: "schedule", state: "handed_off", n: kind === "reminders" ? 2 : 1 }];
            events.push(
                { type: "post", kind: "schedule", sid: "s", from: 100, due: 100, t: 130, fire: 1000 },
                { type: "post", kind: "schedule", sid: "s", from: 150, due: 150, t: 170, fire: 2000 },
                { type: "claim", sid: "s", t: 2150 },
            );
        }
        if (kind === "counts") {
            events[3].state = ["pi.tool/pending", "pi.tool/terminal"];
            events[3].entries = ["pi.tool-result"];
        }
        if (kind === "runtime") events.push({ type: "error", role: "projector0", t: 1100, message: "private".repeat(12000) });
        if (grouped.includes(kind)) {
            const single = events[3];
            Object.assign(single, { kind: "commit", sid: "child", logical: 1 });
            events.push(
                { ...single, sid: "s", kind: "tool_group", logical: 3, o: 2 },
                { ...single, kind: "work_parked", logical: 0, o: 3 },
                { type: "commit", sid: "child", n: 1, ok: true, from: 120, t: 125 },
                { type: "commit", sid: "s", n: kind === "storage" ? 2 : 3, ok: true, from: 120, t: 125 },
            );
            Object.assign(events[4], { hi: 3, n: 3, logical: kind === "projection" ? 3 : 4 });
            if (kind !== "archive") {
                run.initialNextSeq = { s: "20" }; // Historical seed. Children begin at 1.
                final[0].nextSeq = { stale: "20", swapped: "22", direct: "24" }[kind] ?? "23";
                final.push({ sid: "child", turns: 1, nextSeq: kind === "swapped" ? "3" : "2" });
            }
        }
        if (kind === "width") {
            let key = 0;
            run.pace = 1;
            for (const width of [9, 10, 17, 3]) {
                const calls = Array.from({ length: width }, () => ({ key: ++key, name: "read" }));
                events.push({ type: "model", sid: "s", profile: "chat", calls, done: 200,
                    from: 110, t: 205, size: 400, tokens: 10, late: 0, firstAt: 120 });
                for (const [i, call] of calls.entries()) {
                    const from = width === 3 && i === 2 ? 5110 : 210 + i;
                    events.push({ ...call, type: "guest", from, t: from + 10, ms: 10, bytes: 100 });
                    events[3].entries.push("pi.tool-result");
                }
            }
        }
        writeFileSync(path("run.json"), JSON.stringify(run));
        writeFileSync(path("final.json"), JSON.stringify({ drained: 5200, final, counts }));
        writeFileSync(path("trace.ndjson"), events.map((e) => JSON.stringify(e)).join("\n"));
        const script = fileURLToPath(new URL("./report.mjs", import.meta.url));
        const result = spawnSync(process.execPath, [script, dir], { encoding: "utf8" });
        expect(result.status, result.stderr).toBe(failed ? 1 : 0);
        expect(existsSync(path("report.json"))).toBe(!failed);
        expect(existsSync(path("report.failed.json"))).toBe(failed);
        const report = JSON.parse(readFileSync(path(failed ? "report.failed.json" : "report.json"), "utf8"));
        if (kind === "reminders")
            expect(report.lifecycle.scheduled).toMatchObject({ handedOff: 2, dueToClaimMs: { n: 1, p95: 150 } });
        if (kind === "missingMail") expect(report.check).toContain("scheduled delivery");
        expect(report.all.visibleMs.p95).toBe(20);
        if (kind === "group") {
            expect(report.all).toMatchObject({
                commits: 2, records: 3, toolGroups: 1, logicalCommits: 4, publishedPerSec: 0.6, logicalCommitsPerSec: 0.8,
            });
            expect(report.totals).toMatchObject({ publish: 3, project: 3, logicalCommits: 4, projectorInputCommits: 4, projectedCommits: 4 });
        }
        if (kind === "projection") expect(report.check).toContain("Projector input");
        if (kind === "storage") expect(report.check).toContain("Stored Pi commit count");
        if (kind === "archive") expect(report.totals.projectedCommits).toBeUndefined();
        if (["swapped", "stale", "direct"].includes(kind)) {
            expect(report.totals.projectorInputCommits).toBe(4);
            expect(report.totals.projectedCommits).toBe({ swapped: 4, stale: 1, direct: 5 }[kind]);
            expect(report.check).toContain("Projected Pi commit count");
        }
        if (kind === "width") {
            for (const width of [9, 10, 17]) {
                expect(report.all.toolStartByWidth[width]).toMatchObject({
                    n: width, max: width + 9, last: { n: 1, p50: width + 9 },
                });
            }
            expect(report.all.toolStartByWidth[3]).toMatchObject({ n: 2, last: { n: 0 } });
        }
        if (kind === "counts") {
            expect(report.check).toContain("Tool result count");
            expect(report.toolTaskUpdates).toEqual({ pending: 1, terminal: 1 });
        }
        if (kind === "runtime") expect(report.failures).toEqual([{ role: "projector0", seconds: 1 }]);
    } finally {
        rmSync(dir, { recursive: true, force: true });
    }
});
