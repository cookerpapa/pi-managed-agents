import { randomBytes, randomUUID } from "node:crypto";
import { once } from "node:events";
import type { Message, ToolCall } from "@earendil-works/pi-ai";
import { fauxAssistantMessage as msg, fauxToolCall as call } from "@earendil-works/pi-ai/providers/faux";
import { getCurrentTools, getCurrentSystemPrompt } from "@earendil-works/pi-ai/utils/transcript";
import { expect, it } from "vitest";
import { WebSocket } from "ws";
import { devices } from "../../src/device-control.ts";
import { startDeviceGateway } from "../../src/device-gateway.ts";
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

async function instrument(clean: AsyncDisposableStack, mode: "ask" | "read") {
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
                "X-PMA-Actions": Buffer.from(JSON.stringify(manifest)).toString("base64url"),
                ...(ticket ? { "X-PMA-Pairing": ticket } : {}),
            },
        });
        clean.defer(() => peer.terminate());
        peer.on("message", data => {
            const m = JSON.parse(data.toString());
            if (m.type !== "run") return;
            frames.push({ action: m.action, args: m.args });
            peer.send(JSON.stringify({ id: m.id, text: "23.5 mV", isError: false }));
        });
        return peer;
    }
    const first = connect([capture], token);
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
    const worker = () => lab.worker((jobs, lease) => {
        const extension = deviceTools(pool, network, jobs, lease, lab.transport);
        return [{ ...extension, invalidateDevice(device:string, version:string) {
            extension.invalidateDevice?.(device,version);
            invalidated.add(version);
        }}];
    });
    const name = "dev__" + id.replaceAll("-", "") + "__capture";
    return { id, name, list, action, worker, frames, change, first, connect, state, errors, invalidated };
}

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
