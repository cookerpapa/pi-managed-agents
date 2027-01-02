import { randomUUID } from "node:crypto";
import { mkdir, readFile, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { WebSocket } from "ws";
import { fauxAssistantMessage as msg, fauxToolCall as call } from "@earendil-works/pi-ai/providers/faux";
import type { Message } from "@earendil-works/pi-ai";
import { createModels, hasApi } from "@earendil-works/pi-ai/models";
import { openaiProvider } from "@earendil-works/pi-ai/providers/openai";
import { openaiDefaults } from "../../src/agent-settings.ts";
import { expect, it, vi } from "vitest";
import { filesystemMcp, setup } from "./fixture.ts";
import { SessionLeaseLost } from "../../src/session-leases.ts";

const base = process.env.PMA_TEST_DATABASE_URL;
const guest = process.env.PMA_TEST_DEVICE_GUEST;
const vm = !!process.env.PMA_TEST_BOXLITE_IMAGE;
const poll = { timeout: 15000 };
const tools = { stopReason: "toolUse" as const };

function output(messages: Message[], name: string) {
    return messages.filter(m => m.role === "toolResult")
        .filter(m => m.toolName === name && !m.isError)
        .map(m => m.content.map(c => c.type === "text" ? c.text : "").join(""));
}

// Observe actual gateway frames, without changing the device or the delivery decision.
function observe(clean: AsyncDisposableStack) {
    const sends = vi.spyOn(WebSocket.prototype, "send");
    clean.defer(() => sends.mockRestore());
    return () => sends.mock.calls.flatMap(([data]) =>
        typeof data === "string" && data.startsWith('{"type":"run"')
            ? [JSON.parse(data) as { action: string; id: string; connectionId: string }] : []);
}

it.skipIf(!base || !guest).each(["drain", "expiry"])("preserves Debian results and the cloud workspace through %s", async mode => {
    const clean = new AsyncDisposableStack();
    try {
        const { lab, child, marker, state, enable, id, client } = await setup(clean, undefined, false);
        const { pool, grant, errors } = lab;
        const sent = observe(clean);
        const completed = async () =>
            (await pool.query("SELECT FROM pma_platform.turns WHERE state='completed'")).rowCount;
        await lab.send("List environments, verify working directories, then read the Debian report", undefined, true);
        await enable("read");
        const first = client();
        const read = () => call("read", { environment_id: id, path: "report.txt" });
        const pwd = () => call("bash", { environment_id: id, command: "pwd" });
        let discovery = "", paths: Message[] = [], resumed: Message[] = [];
        first.faux.setResponses([
            msg(call("list_environments", {}), tools),
            ({ messages }) => {
                discovery = output(messages, "list_environments")[0];
                return msg(call("select_environments", {ids:vm ? [id,"cloud"] : [id]}),tools);
            },
            () => {
                return msg([pwd(), ...(vm ? [call("bash", { command: "pwd",environment_id:"cloud" })] : [])], tools);
            },
            ({ messages }) => {
                paths = messages;
                // Hold only the disposable device process. The Worker can park with a real request in flight.
                child.kill("SIGSTOP");
                return msg(read(), tools);
            },
        ]);
        await expect.poll(() => sent().map(frame => frame.action), poll).toEqual(["bash", "read"]);
        expect(discovery).toContain(grant.workspaceId);
        expect(discovery).toContain(id);
        expect(output(paths, "bash")[0].trim()).toBe("/device");
        if (vm) expect(output(paths, "bash")[1]).toMatch(/^\/workspace\n/);
        await expect.poll(() => first.worker.reclaimableSlots, poll).toBe(1);
        if (mode === "expiry") {
            // Lose authority with a device read in flight. A stale park must not release a fresh lease.
            expect((await pool.query("UPDATE pma_platform.turns SET lease_until=clock_timestamp() WHERE state='running'"))
                .rowCount).toBe(1);
        }
        expect(await first.worker.stop(3000)).toBe(true);
        if (mode === "drain") await expect.poll(state, poll).toBe("sleeping");
        if (mode === "drain") child.kill("SIGCONT");
        if (mode === "drain" || process.env.PMA_TEST_KAFKA_BROKERS)
            await expect.poll(state, poll).toBe("queued");
        const second = client();
        second.faux.setResponses([
            ...(vm ? [msg(call("bash", { command: "pwd",environment_id:"cloud" }), tools)] : []),
            ({ messages }) => {
                resumed = messages;
                return msg("Done");
            },
        ]);
        if (mode === "expiry") {
            await expect.poll(() => second.worker.reclaimableSlots, poll).toBe(1);
            expect((await pool.query("SELECT epoch FROM pma_platform.session_fencing")).rows[0].epoch).toBe("2");
            child.kill("SIGCONT");
        }
        await expect.poll(completed, poll).toBe(1);
        expect(output(resumed, "read")).toEqual([marker]);
        if (vm) {
            const directories = output(resumed, "bash").map(text => text.split("\n")[0]);
            expect(directories).toEqual(["/device", "/workspace", "/workspace"]);
        }
        expect((await pool.query("SELECT workspace_id FROM pma_platform.sessions")).rows[0].workspace_id)
            .toBe(grant.workspaceId);

        // Even another Session owned by the same member in the same workspace cannot use the grant.
        let denied: Message[] = [];
        second.faux.setResponses([
            msg([call("list_environments", {}), read()], tools),
            ({ messages }) => {
                denied = messages;
                return msg("Denied");
            },
        ]);
        await lab.send("Try the other Session's device", randomUUID());
        await expect.poll(completed, poll).toBe(2);
        const refused = denied.filter(m => m.role === "toolResult");
        expect(refused.map(m => m.isError)).toEqual([false, true]);
        expect(output(denied, "list_environments")[0]).not.toContain(id);
        expect(JSON.stringify(refused)).not.toContain(marker);
        expect(sent().map(frame => frame.action)).toEqual(["bash", "read"]);
        // In direct storage the old Worker can report its rejected final write.
        if (mode === "expiry" && !process.env.PMA_TEST_KAFKA_BROKERS && errors.length)
            expect(errors).toEqual([new SessionLeaseLost(grant.sessionId)]);
        else expect(errors).toEqual([]);
    } finally {
        await clean.disposeAsync();
    }
}, 90_000);

it.skipIf(!base || !guest)("reports a lost device result, reconnects and blocks revoked access", async () => {
    const clean = new AsyncDisposableStack();
    try {
        const { lab, child, state, enable, client, action, list, id, dir, reconnect } = await setup(clean, undefined, false);
        const sent = observe(clean);
        const marker = randomUUID();
        await lab.send("Check the report, then request another after reconnecting", undefined, true);
        await enable("read");
        child.kill("SIGSTOP");
        const { faux } = client();
        const read = () => msg(call("read", { environment_id: id, path: "report.txt" }), tools);
        let results: Message[] = [];
        const select = () => msg(call("select_environments", {ids:[id]}),tools);
        faux.setResponses([
            select(),read(),
            async () => {
                await writeFile(join(dir, "report.txt"), marker);
                await reconnect();
                return select();
            },
            read(),
            async () => {
                const { revision } = (await list(true)).devices[0];
                await action({ action: "ungrant", id, sessionId: lab.grant.sessionId, revision });
                return read();
            },
            ({ messages }) => {
                results = messages;
                return msg("Done");
            },
        ]);
        await expect.poll(() => sent().length, poll).toBe(1);
        child.kill("SIGKILL");
        await expect.poll(state, poll).toBe("completed");
        const calls = results.filter(m => m.role === "toolResult").filter(m=>m.toolName === "read");
        expect(calls.map(c => c.isError)).toEqual([true, false, true]);
        expect(JSON.stringify(calls[0].content)).toContain("result unknown");
        expect(JSON.stringify(calls[2].content)).toContain("No command sent");
        expect(output(results, "read")).toEqual([marker]);
        expect(sent()).toHaveLength(2);
        expect(sent()[0].id).not.toBe(sent()[1].id);
        expect(sent()[0].connectionId).not.toBe(sent()[1].connectionId);
        expect(lab.errors).toEqual([]);
    } finally {
        await clean.disposeAsync();
    }
}, 60_000);

const modelId = process.env.PMA_TEST_DEVICE_MODEL;
const liveCases = process.env.PMA_TEST_MCP_ROOT ? ["directory", "MCP"] : ["directory"];
it.skipIf(!base || !guest || !modelId).each(liveCases)("discovers the %s device from a natural-language request", async mode => {
    const clean = new AsyncDisposableStack();
    try {
        const baseUrl = process.env.PMA_PROXY_BASE_URL!;
        if (!/^http:\/\/127\.0\.0\.1:\d+\/v1$/.test(baseUrl)) throw Error("Expected a loopback model proxy");
        const { agent } = openaiDefaults(modelId!);
        const upstream = openaiProvider();
        const catalog = upstream.getModels().filter(m => m.id === modelId).map(m => ({ ...m, baseUrl }));
        const apiKey = (await readFile(process.env.PMA_PROXY_API_KEY_FILE!, "utf8")).trim();
        const models = createModels();
        let calls = 0;
        models.setProvider({
            ...upstream, baseUrl, getModels: () => catalog, getAllModels: () => catalog,
            streamSimple(selected, input, options) {
                if (++calls > 6) throw Error("Device trial model budget exceeded");
                if (!hasApi(selected, "openai-responses")) throw Error("Expected an OpenAI Responses model");
                return upstream.streamSimple(selected, input, options);
            },
            auth: { apiKey: { name: "Trial model proxy", async resolve() {
                return { auth: { apiKey }, source: "local proxy key file" };
            } } },
        });
        const mcp = mode === "MCP";
        const proof = randomUUID().slice(0, 12);
        const { lab, marker, client, id, state, enable } = await setup(clean, { agent, models }, false, false,
            mcp ? async dir => {
                await mkdir(join(dir, "reports"));
                await writeFile(join(dir, "reports/report.txt"), proof);
                return filesystemMcp(dir, ["read_multiple_files"], "/device/reports");
            } : undefined);
        const sent = observe(clean);
        await lab.send(mcp
            ? "List environments, then select only the online tool device in a separate call. Use its read_multiple_files tool once to read /device/reports/report.txt. Report the exact contents."
            : "List environments, then select only the online Debian computer in a separate call. On that computer use bash once with just pwd and the read tool once with the relative path report.txt. Return two lines, the exact working directory and the exact file contents. Read only.", undefined, true);
        await enable(mcp ? "full" : "read");
        client();
        await expect.poll(state, { timeout: 90_000 }).toBe("completed");
        const entries = await lab.pool.query("SELECT record FROM pi_durable.entries WHERE session_id=$1 ORDER BY id", [lab.grant.sessionId]);
        const messages: Message[] = entries.rows.flatMap(row => JSON.parse(row.record).model ?? []);
        const final = messages.filter(m => m.role === "assistant").at(-1);
        const answer = final?.content.flatMap(c => c.type === "text" ? [c.text] : []).join("") ?? "";
        expect(output(messages, "list_environments").some(s => s.includes(id))).toBe(true);
        const sequence = messages.flatMap(m => m.role === "toolResult" ? [m.toolName + (m.isError ? " failed" : " ok")] : []);
        expect(sent().map(c => c.action).sort(), sequence.join(", ")).toEqual(mcp ? ["invoke"] : ["bash", "read"]);
        const content = mcp ? proof : marker;
        const read = mcp ? "dev__" + id.replaceAll("-", "") + "__read_multiple_files" : "read";
        expect(output(messages, read).some(text => text.includes(content)), sequence.join(", ")).toBe(true);
        expect(answer.includes(content), sequence.join(", ")).toBe(true);
        if (!mcp) expect(answer.includes("/device"), sequence.join(", ")).toBe(true);
        expect(lab.errors.length).toBe(0);
    } finally {
        await clean.disposeAsync();
    }
}, 110_000);
