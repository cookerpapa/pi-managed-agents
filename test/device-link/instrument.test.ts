import { randomBytes, randomUUID } from "node:crypto";
import { once } from "node:events";
import type { Message, ToolCall } from "@earendil-works/pi-ai";
import { fauxAssistantMessage as msg, fauxToolCall as call } from "@earendil-works/pi-ai/providers/faux";
import { getCurrentTools, getCurrentSystemPrompt } from "@earendil-works/pi-ai/utils/transcript";
import { Pool } from "pg";
import { expect, it, vi } from "vitest";
import { WebSocket } from "ws";
import { devices } from "../../src/device-control.ts";
import { startDeviceGateway } from "../../src/device-gateway.ts";
import { actionName } from "../../src/environment-selection.ts";
import { deviceTools } from "../../src/device-tools.ts";
import { openLab } from "./lab.ts";

const base = process.env.PMA_TEST_DATABASE_URL;
const check = it.skipIf(!base);
const poll = { timeout: 25000 };
const round = (...calls: ToolCall[]) => msg(calls, { stopReason: "toolUse" });
const select = (...ids: string[]) => round(call("select_environments", { ids }));
const results = (messages: readonly Message[], name: string) =>
    messages.filter(m => m.role === "toolResult").filter(m => m.toolName === name);

const capture = {
    name: "capture",
    description: "Read a synthetic waveform",
    inputSchema: {
        type: "object",
        properties: { channel: { type: "integer" } },
        required: ["channel"],
        additionalProperties: false,
    },
};

async function instrument(
    clean: AsyncDisposableStack,
    mode: "ask" | "read" | "full",
    framed?: { actions: typeof capture[]; onReply: (send: () => void) => void },
) {
    const lab = await openLab(base!);
    clean.defer(lab.close);
    const { pool, errors, grant } = lab;
    await lab.send("Measure a waveform", undefined, true);
    const gateway = "test", secret = randomUUID();
    const server = await startDeviceGateway({ pool, gateway, secret, onError: e => errors.push(e) });
    clean.defer(() => server.close());
    const url = "http://127.0.0.1:" + server.port;
    const network = { secret, routes: { test: url } };
    const action = (input: Record<string, unknown>) => devices(pool, network, grant, input);
    const list = async () => {
        const response = await action({ action: "list", sessionId: grant.sessionId });
        if (!("devices" in response)) throw Error("Missing device catalog");
        return response;
    };
    const pair = await action({ action: "pair", name: "Test scope" });
    if (!("token" in pair)) throw Error("Missing pairing invitation");
    const { id, token } = pair;
    const key = randomBytes(32).toString("base64url");
    const frames: { action: string, args: unknown }[] = [];
    function connect(manifest = [capture], ticket?: string) {
        const peer = new WebSocket(url.replace("http:", "ws:") + "/v1/device-link/" + id, {
            headers: {
                Authorization: "Bearer " + key,
                "X-PMA-Writable": "false",
                "X-PMA-Actions": framed ? "stdio" : Buffer.from(JSON.stringify(manifest)).toString("base64url"),
                ...(ticket ? { "X-PMA-Pairing": ticket } : {}),
            },
        });
        clean.defer(() => peer.terminate());
        if (framed) peer.once("open", () => peer.send(JSON.stringify(manifest)));
        peer.on("message", data => {
            const m = JSON.parse(data.toString());
            if (m.type !== "run") return;
            frames.push({ action: m.action, args: m.args });
            const reply = () => peer.send(JSON.stringify({ id: m.id, text: "23.5 mV", isError: false }));
            if (framed) framed.onReply(reply);
            else reply();
        });
        return peer;
    }
    const first = connect(framed?.actions ?? [capture], token);
    expect(JSON.parse((await once(first, "message"))[0].toString()).type).toBe("ready");
    const change = async (mode?: string) => action({
        action: mode ? "grant" : "ungrant",
        mode, id, sessionId: grant.sessionId, workspaceId: grant.workspaceId,
        revision: (await list()).devices[0].revision, crossWorkspace: false,
    });
    await change(mode);
    const state = async () =>
        (await pool.query("SELECT state FROM pma_platform.turns WHERE session_id=$1", [grant.sessionId])).rows[0].state;
    const invalidated = new Set<string>();
    const worker = ({ routes = pool, ignoreHints = false } = {}) => lab.worker((jobs, lease) => {
        const extension = deviceTools(routes, network, jobs, lease, lab.transport);
        return [{ ...extension, invalidateDevice(device:string, version:string) {
            if (!ignoreHints) extension.invalidateDevice?.(device,version);
            invalidated.add(version);
        }}];
    });
    const name = "dev__" + id.replaceAll("-", "") + "__capture";
    return { id, name, list, action, worker, frames, change, first, connect, state, errors, invalidated, pool };
}

check("reuses the selected route but rejects a revoked grant even if the Worker misses the hint", async () => {
    const clean = new AsyncDisposableStack();
    try {
        const { id, name, pool, worker, frames, change, list, state, invalidated, errors } = await instrument(clean, "full");
        const revision = (await list()).devices[0].revision!;
        // Count only the Worker extension's queries, independently of gateway admission and Pi storage.
        const routes = new Pool(pool.options);
        clean.defer(() => routes.end());
        const reads = vi.spyOn(routes, "query");
        const sample = (channel: number) => round(call(name, { channel }));
        let transcript: readonly Message[] = [], lookups = 0;
        worker({ routes, ignoreHints: true }).faux.setResponses([
            select(id),
            sample(1),
            sample(2),
            async () => {
                lookups = reads.mock.calls.length;
                await change();
                await expect.poll(() => invalidated.has(revision), poll).toBe(true);
                return sample(3);
            },
            ({ messages }) => { transcript = messages; return msg("End"); },
        ]);
        await expect.poll(state, poll).toBe("completed");
        expect(lookups).toBe(1);
        const replies = results(transcript, name);
        expect(replies.map(m => m.isError)).toEqual([false, false, true]);
        for (const reply of replies.slice(0, 2)) expect(JSON.stringify(reply.content)).toContain("23.5 mV");
        expect(frames).toEqual([1, 2].map(channel => ({ action: "invoke", args: { tool: "capture", arguments: { channel } } })));
        expect(errors).toEqual([]);
    } finally { await clean.disposeAsync(); }
}, 60000);

check("pins a scope manifest, reviews its arguments and restores its named tool on Worker handoff", async () => {
    const clean = new AsyncDisposableStack();
    try {
        const { id, name, action, list, connect, worker, frames, state, errors } = await instrument(clean, "ask");
        await expect(once(connect([{ ...capture, description: "Changed capability" }]), "open")).rejects.toThrow("401");
        const a = worker();
        let discovery = "", initial: string[] = [], selected: string[] = [];
        a.faux.setResponses([
            round(call("list_environments", {})),
            ({ messages }) => {
                initial = getCurrentTools(messages).map(t => t.name);
                discovery = JSON.stringify(results(messages, "list_environments")[0].content);
                return select("cloud", id);
            },
            ({ messages }) => {
                selected = getCurrentTools(messages).map(t => t.name);
                return round(call(name, {}));
            },
            round(call(name, { channel: 1 })),
        ]);
        const pending = async () => (await list()).approvals[0];
        await expect.poll(pending, poll).toMatchObject({ action: "invoke", deviceId: id });
        expect(discovery).toContain("capture");
        expect(initial).not.toContain(name);
        expect(selected).toContain(name);
        expect(selected).not.toContain("transfer_file");
        expect(frames).toEqual([]);
        const request = await pending();
        expect(JSON.parse(request.summary)).toEqual({ tool: "capture", arguments: { channel: 1 } });
        await expect.poll(() => a.worker.reclaimableSlots, poll).toBe(1);
        expect(await a.worker.stop(3000)).toBe(true);
        await expect.poll(state, poll).toBe("sleeping");
        await action({ action: "decide", id: request.id, allow: true });
        await expect.poll(state, poll).toBe("queued");
        let transcript: readonly Message[] = [];
        worker().faux.setResponses([
            ...(process.env.PMA_TEST_BOXLITE_IMAGE ? [round(call("bash", { command: "pwd" }))] : []),
            ({ messages }) => { transcript = messages; return msg("Done"); },
        ]);
        await expect.poll(state, poll).toBe("completed");
        expect(results(transcript, name).map(m => m.isError)).toEqual([true, false]);
        expect(JSON.stringify(results(transcript, name)[1].content)).toContain("23.5 mV");
        if (process.env.PMA_TEST_BOXLITE_IMAGE) {
            expect(results(transcript, "bash")[0].isError).toBe(false);
            expect(JSON.stringify(results(transcript, "bash")[0].content)).toContain("/workspace");
        }
        expect(frames).toEqual([{ action: "invoke", args: { tool: "capture", arguments: { channel: 1 } } }]);
        expect(errors).toEqual([]);
    } finally { await clean.disposeAsync(); }
}, 75000);

check("denies read-only actions, rejects stale calls and removes instrument tools on empty selection", async () => {
    const clean = new AsyncDisposableStack();
    try {
        const { id, name, change, first, connect, worker, frames, state, errors } = await instrument(clean, "read");
        const sample = (channel: number) => round(call(name, { channel }));
        let transcript: readonly Message[] = [], scopeOnly: string[] = [];
        worker().faux.setResponses([
            select(id),
            sample(1),
            async () => { await change("full"); return select(id); },
            async ({ messages }) => {
                scopeOnly = getCurrentTools(messages).map(t => t.name);
                const closed = once(first, "close");
                const next = connect();
                await once(next, "message");
                await closed;
                return sample(2);
            },
            select(id),
            sample(3),
            async () => { await change(); return sample(4); },
            select(),
            ({ messages }) => { transcript = messages; return msg("Done"); },
        ]);
        await expect.poll(state, poll).toBe("completed");
        expect(scopeOnly).toContain(name);
        for (const tool of ["read", "write", "edit", "bash", "transfer_file"]) expect(scopeOnly).not.toContain(tool);
        expect(getCurrentTools(transcript).map(t => t.name)).not.toContain(name);
        expect(results(transcript, name).map(m => m.isError)).toEqual([true, true, false, true]);
        expect(frames).toEqual([{ action: "invoke", args: { tool: "capture", arguments: { channel: 3 } } }]);
        expect(errors).toEqual([]);
    } finally { await clean.disposeAsync(); }
}, 60000);

check("invalidates the next prompt on a directed grant notice without any device call", async () => {
    const clean = new AsyncDisposableStack();
    try {
        const { id, list, change, worker, frames, state, errors, invalidated } = await instrument(clean, "ask");
        const revision = (await list()).devices[0].revision!;
        let before = "", after = "";
        worker().faux.setResponses([
            select(id),
            async ({ messages }) => {
                before = getCurrentSystemPrompt(messages);
                await change();
                await expect.poll(()=>invalidated.has(revision),poll).toBe(true);
                // An unavailable tool turns the loop once without querying the device.
                return round(call("unoffered_tool",{}));
            },
            ({ messages }) => { after = getCurrentSystemPrompt(messages); return msg("End"); },
        ]);
        await expect.poll(state,poll).toBe("completed");
        expect(before).toContain("Test scope");
        expect(after).toContain("unavailable, reselect");
        expect(after).not.toContain("Test scope");
        expect(frames).toHaveLength(0);
        expect(errors).toEqual([]);
    } finally { await clean.disposeAsync(); }
}, 60000);

check("discovers a large catalog without cloud MCP and receives the sole dispatch after revocation and handoff", async () => {
    const clean = new AsyncDisposableStack();
    try {
        const original = "instrument.lab.measure_calibrated_waveform";
        const actions = Array.from({ length: 80 }, (_, i) => ({
            ...capture, name: "scope_" + i, description: "unused_metadata_" + i + " " + "z".repeat(350),
        }));
        actions.push({ ...capture, name: original, description: "Sample a calibrated waveform" });
        expect(Buffer.byteLength(JSON.stringify(actions))).toBeGreaterThan(24576);
        let reply: (() => void) | undefined;
        const { id, action, list, worker, frames, state, errors, change } = await instrument(clean, "ask", {
            actions,
            onReply: send => { reply = send; },
        });
        const name = actionName(id, original);
        const first = worker();
        let offered: string[] = [], loaded: string[] = [], before = "", batch = 0, reset = false;
        first.faux.setResponses([
            round(call("list_environments", {})),
            select(id),
            ({ messages }) => {
                offered = getCurrentTools(messages).map(t => t.name);
                before = JSON.stringify(messages);
                return round(call("tool_search", { query: "scope", limit: 12 }));
            },
            ({ messages }) => {
                batch = getCurrentTools(messages).filter(t => t.name.startsWith("dev__")).length;
                return select(id);
            },
            ({ messages }) => {
                reset = !getCurrentTools(messages).some(t => t.name.startsWith("dev__"));
                return round(call("tool_search", { query: "calibrated waveform", limit: 1 }));
            },
            ({ messages }) => {
                loaded = getCurrentTools(messages).map(t => t.name);
                return round(call(name, { channel: 12 }));
            },
        ]);
        const pending = async () => (await list()).approvals[0];
        await expect.poll(pending, poll).toMatchObject({ action: "invoke", deviceId: id });
        expect(offered).toContain("tool_search");
        expect(offered).not.toContain(name);
        expect(offered).not.toContain("bash");
        expect(before).not.toContain("unused_metadata_");
        expect(before).not.toContain(original);
        expect(batch).toBe(12);
        expect(reset).toBe(true);
        expect(loaded.filter(t => t.startsWith("dev__"))).toEqual([name]);
        const request = await pending();
        const args = { tool: original, arguments: { channel: 12 } };
        expect(JSON.parse(request.summary)).toEqual(args);
        expect(frames).toEqual([]);
        await expect.poll(() => first.worker.reclaimableSlots, poll).toBe(1);
        expect(await first.worker.stop(3000)).toBe(true);
        await action({ action: "decide", id: request.id, allow: true });

        // The replacement must restore the original selection and searched name before Pi opens the gate.
        const second = worker();
        await expect.poll(() => frames, poll).toEqual([{ action: "invoke", args }]);
        await expect.poll(() => second.worker.reclaimableSlots, poll).toBe(1);
        expect(await second.worker.stop(3000)).toBe(true);
        await expect.poll(state, poll).toBe("sleeping");
        await change();
        reply!();
        await expect.poll(state, poll).toBe("queued");
        let transcript: readonly Message[] = [];
        worker().faux.setResponses([({ messages }) => { transcript = messages; return msg("Done"); }]);
        await expect.poll(state, poll).toBe("completed");
        expect(JSON.stringify(results(transcript, name)[0].content)).toContain("23.5 mV");
        const final = getCurrentTools(transcript).map(t => t.name);
        expect(final).not.toContain(name);
        expect(final).not.toContain("bash");
        expect(final).not.toContain("tool_search");
        expect(frames).toHaveLength(1);
        expect(errors).toEqual([]);
    } finally { await clean.disposeAsync(); }
}, 75000);
