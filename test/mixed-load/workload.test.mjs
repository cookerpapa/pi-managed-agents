import { describe, expect, it } from "vitest";
import { population, plan, generation, parseReadWidths } from "./workload.mjs";

describe("mixed load", () => {
    it("stratifies arrivals and initial context independently of response speed", () => {
        const rows = population(100, "repeat");
        expect(rows).toEqual(population(100, "repeat"));
        const growing = population(100, "repeat", undefined, "growing");
        expect(growing.map((r) => r.history)).toEqual(rows.map((r) => r.history).sort((a, b) => a - b));
        expect(growing.map((r) => r.profile)).toEqual(rows.map((r) => r.profile));
        expect(rows).not.toEqual(growing);
        expect(rows).not.toEqual(population(100, "another"));
        expect(new Set(rows.map((r) => r.index)).size).toBe(100);
        for (const [kind, n] of Object.entries({ chat: 20, inspect: 30, change: 30, build: 15, team: 5 }))
            expect(rows.filter((r) => r.profile === kind)).toHaveLength(n);
        for (const [depth, n] of Object.entries({ 0: 30, 4: 35, 14: 20, 30: 10, 74: 5 }))
            expect(rows.filter((r) => r.history === Number(depth))).toHaveLength(n);
    });
    it("exercises both sides of the 500ms path, long tools, images and parallel batches", () => {
        const rounds = population(256, "distribution").flatMap((r) => plan(r.profile, r.index));
        const tools = rounds.flat().filter((t) => t.ms);
        expect(rounds.some((r) => r.length >= 4)).toBe(true);
        expect(tools.some((t) => t.ms >= 400 && t.ms < 500)).toBe(true);
        expect(tools.some((t) => t.ms > 500 && t.ms <= 600)).toBe(true);
        expect(tools.some((t) => t.ms >= 60000)).toBe(true);
        expect(tools.some((t) => t.name === "read" && !t.bytes)).toBe(true);
        expect(tools.every((t) => t.ms >= 10 && t.ms <= 600000 && t.bytes >= 0 && t.bytes <= 32768)).toBe(true);
    });
    it("opts into exact read widths without changing the default plan", () => {
        expect(parseReadWidths(undefined)).toBeUndefined();
        const widths = parseReadWidths("1,9,10,17");
        expect(widths).toEqual([1, 9, 10, 17]);
        for (const width of widths) {
            const rounds = plan("inspect", "fixed", width);
            expect(rounds.map((batch) => batch.length)).toEqual([width]);
            expect(rounds[0].every((call) => call.name === "read" && call.ms > 0)).toBe(true);
        }
        expect(plan("inspect", "fixed").every((batch) => batch.length <= 8)).toBe(true);
        for (const invalid of ["", "0", "9,", "1.5", "-1", "33"]) expect(() => parseReadWidths(invalid)).toThrow();
    });
    it("only delegates from a team parent, then replies explicitly from the child", () => {
        const parent = plan("team", "sample").flat();
        expect(parent.filter((t) => t.name === "subagent").map((t) => t.args.context)).toEqual(["branch", "fresh"]);
        const child = plan("child", "sample").flat();
        expect(child.at(-1)).toMatchObject({ name: "send_message", args: { target: "parent" } });
        expect(child.some((t) => t.name === "subagent")).toBe(false);
        expect(generation("chat", "abc", true)).toEqual(generation("chat", "abc", true));
    });
});
