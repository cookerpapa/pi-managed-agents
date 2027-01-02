import { once } from "node:events";
import { mkdir, mkdtemp, readFile, rename, rm, writeFile } from "node:fs/promises";
import { createServer } from "node:net";
import { join } from "node:path";
import { expect, it, vi } from "vitest";
import { DeviceMcpError, launchConfig, openMcp } from "../src/device-mcp.ts";

const isolated = it.skipIf(!process.env.PMA_TEST_DEVICE_GUEST);
const host = it.skipIf(process.platform !== "linux" || !process.geteuid?.());
const program = `
import { spawn } from "node:child_process";
import { once } from "node:events";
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
        if (mode === "host") for (let i=0; i<10; i++) tools.push({...tool, name:"tool_"+i});
        if (mode === "mixed") tools.push({name:"unsupported", inputSchema:{type:"object",additionalProperties:true}});
        if (mode === "many") reply({ tools:[], nextCursor:String(id) });
        else reply({tools});
    } else if (method === "tools/call") {
        ++calls;
        const test = params.arguments.test;
        if (mode === "host") {
            // Keep a helper in the server's process group after the leader exits.
            const helper = spawn(process.execPath, ["-e",
                'const socket=require("node:net").connect(Number(process.argv[1]),"127.0.0.1");' +
                'socket.pipe(process.stdout);setTimeout(()=>process.exit(),10000).unref()', process.argv[3]],
                {stdio:["ignore","pipe","ignore"]});
            const [data] = await once(helper.stdout, "data");
            writeFileSync("received", data);
            helper.stdout.unref();
            helper.unref();
            if (test === "exit") process.exit(1);
            reply({content:[],structuredContent:{cwd:process.cwd(),home:process.env.HOME,
                secret:!!process.env.PMA_TEST_SECRET,argument:process.argv[4]}});
        } else if (test === "mismatch") {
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
        { command: "node", tools: [""] },
    ])
        expect(() => launchConfig(c)).toThrow();
    for (const c of [
        { command: "" },
        { command: "a\0b" },
        { command: "node", env: {} },
        { command: "node", shell: true },
    ])
        expect(() => launchConfig(c, true)).toThrow();
    const tools = Array.from({ length: 20 }, (_, i) => "tool_" + i);
    for (const command of ["installed-service", "/opt/bin/installed-service"])
        expect(launchConfig({ command, tools }, true)).toEqual({ command, tools });
});

isolated("keeps scratch private, validates the pinned subset and stops on a change notification", async () => {
    const clean = new AsyncDisposableStack();
    try {
        const { service, controller, invoke } = await fixture(clean);
        expect(service.actions.map((t) => t.name)).toEqual(["probe"]);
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

host.each(["close", "abort", "exit"])(
    "runs a trusted server with literal argv and cleans up its group on %s",
    async (stop) => {
        const clean = new AsyncDisposableStack();
        try {
            const directory = await mkdtemp("/tmp/pma-host-mcp-");
            clean.defer(() => rm(directory, { recursive: true, force: true }));
            await writeFile(join(directory, "service.mjs"), program);
            vi.stubEnv("HOME", directory).stubEnv("PMA_TEST_SECRET", "test-only");
            clean.defer(() => {
                vi.unstubAllEnvs();
            });
            let disconnected = false;
            const server = createServer((socket) => {
                clean.defer(() => {
                    socket.destroy();
                });
                socket.once("close", () => {
                    disconnected = true;
                });
                socket.write("loopback");
            });
            server.listen(0, "127.0.0.1");
            await once(server, "listening");
            clean.defer(() => {
                server.close();
            });
            const address = server.address();
            if (!address || typeof address === "string") throw Error("Expected loopback port");
            const argument = "literal $HOME *";
            const mcp = { command: "node", args: ["./service.mjs", "host", String(address.port), argument] };
            const share = { directory, writable: false, hostMcp: true, mcp };
            const controller = new AbortController();
            const service = await openMcp(share, [], controller);
            try {
                expect(service.actions).toHaveLength(12);
                const call = service.run("invoke", { tool: "probe", arguments: { test: stop } }, Date.now() + 3000);
                if (stop === "exit") {
                    await expect(call).rejects.toThrow();
                    expect(controller.signal.aborted).toBe(true);
                } else {
                    expect(JSON.parse((await call).text)).toEqual({
                        cwd: directory,
                        home: directory,
                        secret: false,
                        argument,
                    });
                    expect(disconnected).toBe(false);
                }
                expect(await readFile(join(directory, "received"), "utf8")).toBe("loopback");
                if (stop === "abort") controller.abort();
                if (stop !== "close") await expect.poll(() => disconnected).toBe(true);
            } finally {
                await service.close();
            }
            await expect.poll(() => disconnected).toBe(true);
        } finally {
            await clean.disposeAsync();
        }
    },
);

host("refuses root credentials and fails closed on a missing executable", async () => {
    const directory = await mkdtemp("/tmp/pma-mcp-missing-");
    try {
        const share = { directory, writable: false, hostMcp: true, mcp: { command: join(directory, "absent") } };
        for (const key of ["getuid", "geteuid"] as const) {
            const uid = vi.spyOn(process, key).mockReturnValue(0);
            try {
                await expect(openMcp(share, [], new AbortController())).rejects.toThrow(/unprivileged/);
            } finally {
                uid.mockRestore();
            }
        }
        await expect(openMcp(share, [], new AbortController())).rejects.toThrow();
    } finally {
        await rm(directory, { recursive: true, force: true });
    }
});

host(
    "rejects mixed permissions, an isolated enrollment and a replaced working directory before host launch",
    async () => {
        const root = await mkdtemp("/tmp/pma-host-mcp-");
        try {
            const directory = await mkdtemp(join(root, "cwd-"));
            const mcp = { command: process.execPath, args: ["./service.mjs"] };
            const share = { directory, writable: false, hostMcp: true, mcp };
            await writeFile(join(directory, "service.mjs"), program);
            const original = await openMcp(share, [], new AbortController());
            const identity = original.identity;
            await original.close();
            for (const mixed of [
                { writable: true },
                { development: true },
                { identity: identity.replace(/^host:/, "") },
            ])
                await expect(openMcp({ ...share, ...mixed }, [], new AbortController())).rejects.toThrow(
                    DeviceMcpError,
                );
            await rename(directory, join(root, "old"));
            await mkdir(directory);
            await expect(openMcp({ ...share, identity }, [], new AbortController())).rejects.toThrow(
                /working directory/,
            );
        } finally {
            await rm(root, { recursive: true, force: true });
        }
    },
);

host("reports omissions in automatic discovery but never silently changes an explicit selection", async () => {
    const directory = await mkdtemp("/tmp/pma-mcp-selection-");
    const warning = vi.spyOn(console, "error").mockImplementation(() => {});
    try {
        await writeFile(join(directory, "service.mjs"), program);
        const mcp = { command: process.execPath, args: ["./service.mjs", "mixed"] };
        const share = { directory, writable: false, hostMcp: true, mcp };
        const service = await openMcp(share, [], new AbortController());
        try {
            expect(service.actions.map((t) => t.name)).toEqual(["other", "probe"]);
            expect(warning).toHaveBeenCalledWith(expect.stringContaining("inspect"), 1);
        } finally {
            await service.close();
        }
        const explicit = { ...mcp, tools: ["probe", "unsupported"] };
        await expect(openMcp({ ...share, mcp: explicit }, [], new AbortController())).rejects.toThrow(/unsupported/);
    } finally {
        warning.mockRestore();
        await rm(directory, { recursive: true, force: true });
    }
});
