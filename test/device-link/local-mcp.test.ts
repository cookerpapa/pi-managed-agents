import { randomUUID } from "node:crypto";
import { copyFile, stat } from "node:fs/promises";
import { join } from "node:path";
import type { Message, ToolCall } from "@earendil-works/pi-ai";
import { fauxAssistantMessage as msg, fauxToolCall as call } from "@earendil-works/pi-ai/providers/faux";
import { getCurrentTools } from "@earendil-works/pi-ai/utils/transcript";
import { expect, it, vi } from "vitest";
import { WebSocket } from "ws";
import { filesystemMcp, setup } from "./fixture.ts";

const enabled = process.env.PMA_TEST_DATABASE_URL && process.env.PMA_TEST_DEVICE_GUEST;
const root = process.env.PMA_TEST_MCP_ROOT;
const poll = { timeout: 25000 };
const ask = (name: string, args: ToolCall["arguments"]) => msg(call(name, args), { stopReason: "toolUse" });
const select = (id: string) => ask("select_environments", { ids: [id] });
const nameOf = (id: string, tool: string) => "dev__" + id.replaceAll("-", "") + "__" + tool;
const results = (messages: readonly Message[], name: string) =>
    messages.filter((m) => m.role === "toolResult").filter((m) => m.toolName === name);

async function service(clean: AsyncDisposableStack, mode: "ask" | "full") {
    const fixture = await setup(clean, undefined, false, false, async (dir) => {
        await copyFile(new URL("../fixtures/local-mcp.mjs", import.meta.url), join(dir, "server.mjs"));
        return { command: "node", args: ["/device/server.mjs"], tools: ["capture"] };
    });
    await fixture.lab.send("Check the local service", undefined, true);
    await fixture.enable(mode);
    const sends = vi.spyOn(WebSocket.prototype, "send");
    clean.defer(() => sends.mockRestore());
    const runs = () =>
        sends.mock.calls.flatMap(([data]) =>
            typeof data === "string" && data.startsWith('{"type":"run"') ? [JSON.parse(data)] : [],
        );
    return { ...fixture, runs, name: nameOf(fixture.id, "capture") };
}

it.skipIf(!enabled)(
    "reviews the exact MCP batch across a Worker handoff and blocks further calls on revocation",
    async () => {
        const clean = new AsyncDisposableStack();
        try {
            const { lab, client, id, name, action, list, state, runs } = await service(clean, "ask");
            const input = {
                samples: [
                    { channel: 2, label: "voltage" },
                    { channel: 1, label: "current" },
                ],
            };
            const first = client();
            let discovery = "",
                initial: string[] = [],
                selected: string[] = [];
            first.faux.setResponses([
                ask("list_environments", {}),
                ({ messages }) => {
                    discovery = JSON.stringify(results(messages, "list_environments")[0].content);
                    initial = getCurrentTools(messages).map((t) => t.name);
                    return select(id);
                },
                ({ messages }) => {
                    selected = getCurrentTools(messages).map((t) => t.name);
                    return ask(name, input);
                },
            ]);
            const pending = async () => (await list(true)).approvals[0];
            await expect.poll(pending, poll).toMatchObject({ action: "invoke", deviceId: id });
            expect(discovery).toContain("capture");
            expect(initial).not.toContain(name);
            expect(selected).toContain(name);
            for (const tool of ["read", "write", "edit", "bash", "transfer_file"]) expect(selected).not.toContain(tool);
            const request = await pending();
            const args = { tool: "capture", arguments: input };
            expect(JSON.parse(request.summary)).toEqual(args);
            await expect.poll(() => first.worker.reclaimableSlots, poll).toBe(1);
            expect(await first.worker.stop(3000)).toBe(true);
            await expect.poll(state, poll).toBe("sleeping");
            expect(runs()).toHaveLength(0);
            await action({ action: "decide", id: request.id, allow: true });
            await expect.poll(state, poll).toBe("queued");

            let transcript: readonly Message[] = [];
            client().faux.setResponses([
                async () => {
                    const { revision } = (await list(true)).devices[0];
                    await action({ action: "ungrant", id, sessionId: lab.grant.sessionId, revision });
                    return ask(name, input);
                },
                ({ messages }) => {
                    transcript = messages;
                    return msg("Done");
                },
            ]);
            await expect.poll(state, poll).toBe("completed");
            const replies = results(transcript, name);
            expect(replies.map((r) => r.isError)).toEqual([false, true]);
            expect(JSON.stringify(replies[0].content)).toContain("Capture 1");
            expect(JSON.stringify(replies[0].content)).toContain("current");
            expect(runs()).toMatchObject([{ action: "invoke", args }]);
            expect(lab.errors).toEqual([]);
        } finally {
            await clean.disposeAsync();
        }
    },
    75000,
);

it.skipIf(!enabled)(
    "does not replay an MCP call when the server exits before replying",
    async () => {
        const clean = new AsyncDisposableStack();
        try {
            const { lab, client, id, name, runs, child, state } = await service(clean, "full");
            let transcript: readonly Message[] = [];
            client().faux.setResponses([
                select(id),
                ask(name, { samples: [{ channel: 1, label: "disconnect" }] }),
                ({ messages }) => {
                    transcript = messages;
                    return msg("Done");
                },
            ]);
            await expect.poll(state, poll).toBe("completed");
            await expect.poll(() => child.exitCode, { timeout: 5000 }).not.toBeNull();
            const replies = results(transcript, name);
            expect(replies.map((r) => r.isError)).toEqual([true]);
            expect(JSON.stringify(replies[0].content)).toMatch(/unknown/i);
            expect(runs()).toHaveLength(1);
            expect(lab.errors).toEqual([]);
        } finally {
            await clean.disposeAsync();
        }
    },
    45000,
);

it.skipIf(!enabled || !root)(
    "shares private scratch space across calls to the reference MCP filesystem server",
    async () => {
        const clean = new AsyncDisposableStack();
        try {
            const tools = ["write_file", "read_multiple_files", "edit_file"];
            const { lab, client, id, enable, state, list } = await setup(clean, undefined, false, false, (dir) =>
                filesystemMcp(dir, tools, "/tmp"),
            );
            await lab.send("Write, edit and read the local test file", undefined, true);
            await enable("full");
            expect((await list(true)).devices[0].actions.map((t) => t.name).sort()).toEqual([...tools].sort());
            const path = "/tmp/" + randomUUID() + ".txt";
            const marker = randomUUID();
            const [write, read, edit] = tools.map((t) => nameOf(id, t));
            let transcript: readonly Message[] = [];
            client().faux.setResponses([
                select(id),
                ask(write, { path, content: "before" }),
                ask(edit, { path, edits: [{ oldText: "before", newText: marker }], dryRun: false }),
                ask(read, { paths: [path] }),
                ({ messages }) => {
                    transcript = messages;
                    return msg("Done");
                },
            ]);
            await expect.poll(state, poll).toBe("completed");
            for (const tool of [write, edit, read])
                expect(results(transcript, tool).map((r) => r.isError)).toEqual([false]);
            expect(JSON.stringify(results(transcript, read)[0].content)).toContain(marker);
            await expect(stat(path)).rejects.toMatchObject({ code: "ENOENT" });
            expect(lab.errors).toEqual([]);
        } finally {
            await clean.disposeAsync();
        }
    },
    60000,
);
