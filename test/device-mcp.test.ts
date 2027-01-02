import { mkdtemp, rm, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { expect, it } from "vitest";
import { decodeActions } from "../src/device-actions.ts";
import { launchConfig, openMcp } from "../src/device-mcp.ts";

const isolated = it.skipIf(!process.env.PMA_TEST_DEVICE_GUEST);
const program = `
import { createInterface } from "node:readline";
import { existsSync, writeFileSync } from "node:fs";
let calls = 0;
const [mode] = process.argv.slice(2);
const tool = { name: "probe", inputSchema: {type: "object", properties: { test: {type: "string"} }} };
for await (const line of createInterface({input:process.stdin})) {
    const { id, method, params } = JSON.parse(line);
    if (id === undefined) continue;
    const reply = result => console.log(JSON.stringify({jsonrpc:"2.0", id, result}));
    if (method === "initialize") {
        reply({protocolVersion:"2026-07-28", capabilities:{tools:{}}, serverInfo:{name:"test",version:"1"}});
    } else if (method === "server/discover") {
        reply({supportedVersions:["2026-07-28"], capabilities:{tools:{}}});
    } else if (method === "tools/list") {
        const tools = [tool, {...tool, name:"other"}];
        if (mode === "duplicate") tools.push(tool);
        if (mode === "many") reply({ tools:[], nextCursor:String(id) });
        else reply({tools});
    } else if (method === "tools/call") {
        ++calls;
        const test = params.arguments.test;
        if (test === "mismatch") {
            console.log(JSON.stringify({jsonrpc:"2.0",id,error:{code:-32020,message:"retry"}}));
        } else if (test === "input") {
            reply({resultType:"input_required",requestState:"again"});
        } else if (test === "change") {
            console.log(JSON.stringify({jsonrpc:"2.0",method:"notifications/tools/list_changed"}));
        } else if (test === "bad") {
            reply({content:[{type:"text",text:42}]});
        } else if (test === "check") {
            let code;
            try { writeFileSync("/device/forbidden","x"); } catch (e) { code=e.code; }
            reply({content:[],structuredContent:{code,home:process.env.HOME,secret:!!process.env.PMA_TEST_DEVICE_GUEST,
                host:existsSync("/etc/passwd"), private:existsSync("/tmp/marker")}});
        } else if (test !== "stall") {
            writeFileSync("/tmp/marker", "ok");
            reply({content:[{type:"text",text:test==="large" ? "测".repeat(12000) : String(calls)}]});
        }
    }
}
`;

async function fixture(clean: AsyncDisposableStack, mode = "normal") {
    const directory = await mkdtemp("/tmp/pma-mcp-test-");
    clean.defer(() => rm(directory, { recursive: true, force: true }));
    await writeFile(join(directory, "service.mjs"), program);
    const controller = new AbortController();
    const mcp = { command: "node", args: ["/device/service.mjs", mode], tools: ["probe"] };
    const service = await openMcp({ directory, writable: false, mcp }, [], controller);
    clean.defer(service.close);
    const invoke = (test: string, timeout = 3000) =>
        service.run("invoke", { tool: "probe", arguments: { test } }, Date.now() + timeout);
    return { service, controller, invoke };
}

it("accepts local launch instructions only", () => {
    for (const c of [
        { command: "npx" },
        { command: "/device/../bin/x" },
        { command: "node", env: {} },
        { command: "node", args: ["bad\0"] },
        { command: "python3", tools: [] },
        { command: "node", tools: ["a", "a"] },
        { command: "node", tools: Array(9).fill("t") },
    ])
        expect(() => launchConfig(c)).toThrow();
});

isolated("keeps scratch private, validates the pinned subset and stops on a change notification", async () => {
    const clean = new AsyncDisposableStack();
    try {
        const { service, controller, invoke } = await fixture(clean);
        expect(decodeActions(service.header)?.map((t) => t.name)).toEqual(["probe"]);
        const deadline = Date.now() + 5000;
        for (const args of [
            { tool: "other", arguments: {} },
            { tool: "probe", arguments: { extra: 1 } },
        ])
            expect((await service.run("invoke", args, deadline)).isError).toBe(true);
        expect((await service.run("bash", { command: "pwd" }, deadline)).isError).toBe(true);
        expect((await invoke("expired", -1)).isError).toBe(true);
        const status = { code: "EROFS", home: "/tmp", secret: false, host: false, private: false };
        expect(JSON.parse((await invoke("check")).text)).toEqual(status);
        const replies = await Promise.all([invoke("a"), invoke("b")]);
        expect(replies.map((r) => r.text).sort()).toEqual(["2", "3"]);
        expect(JSON.parse((await invoke("check")).text)).toEqual({ ...status, private: true });
        const big = await invoke("large");
        expect(big.text).toContain("[truncated]");
        expect(Buffer.byteLength(big.text)).toBeLessThanOrEqual(32768);
        await expect(invoke("bad")).rejects.toThrow();
        await expect(invoke("change")).rejects.toThrow();
        expect(controller.signal.aborted).toBe(true);
        expect((await invoke("a")).isError).toBe(true);
    } finally {
        await clean.disposeAsync();
    }
});

isolated("never repeats a tool after a header retry, extra input request or timeout", async () => {
    const clean = new AsyncDisposableStack();
    try {
        const { invoke } = await fixture(clean);
        await expect(invoke("mismatch")).rejects.toThrow();
        await expect(invoke("input")).rejects.toThrow();
        await expect(invoke("stall", 100)).rejects.toThrow();
        expect(await invoke("count")).toEqual({ text: "4", isError: false });
    } finally {
        await clean.disposeAsync();
    }
});

isolated("rejects duplicate tools and endless catalog pages", async () => {
    const clean = new AsyncDisposableStack();
    try {
        for (const mode of ["duplicate", "many"]) await expect(fixture(clean, mode)).rejects.toThrow();
    } finally {
        await clean.disposeAsync();
    }
});
