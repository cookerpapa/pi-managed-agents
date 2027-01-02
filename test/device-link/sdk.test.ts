import { randomBytes, randomUUID } from "node:crypto";
import type { Duplex } from "node:stream";
import type { Message } from "@earendil-works/pi-ai";
import { fauxAssistantMessage as msg, fauxToolCall as call } from "@earendil-works/pi-ai/providers/faux";
import { expect, it, vi } from "vitest";
import { instrument } from "../../examples/instrument.ts";
import { devices } from "../../src/device-control.ts";
import { startDeviceGateway } from "../../src/device-gateway.ts";
import { runDevice, type DeviceCall } from "../../src/device-sdk.ts";
import { deviceTools } from "../../src/device-tools.ts";
import { actionName } from "../../src/environment-selection.ts";
import { openLab } from "./lab.ts";

const base = process.env.PMA_TEST_DATABASE_URL;
const poll = { timeout: 15000 };

it.skipIf(!base)(
    "pairs a native provider, gates its call and collects the original result after a disconnect",
    async () => {
        const clean = new AsyncDisposableStack();
        try {
            const lab = await openLab(base!);
            clean.defer(lab.close);
            const { pool, grant, errors } = lab;
            const secret = randomUUID();
            const gateway = await startDeviceGateway({ pool, gateway: "sdk", secret, onError: (e) => errors.push(e) });
            clean.defer(() => gateway.close());
            let socket: Duplex | undefined;
            gateway.server.on("upgrade", (_request, peer) => {
                socket = peer;
            });
            const network = { secret, routes: { sdk: "http://127.0.0.1:" + gateway.port } };
            const request = (body: Record<string, unknown>) => devices(pool, network, grant, body);
            const pair = await request({ action: "pair", name: "Voltmeter" });
            if (!("token" in pair)) throw Error("Missing invitation");
            const { id, token } = pair;
            const stop = new AbortController();
            const connections: string[] = [];
            const calls: DeviceCall[] = [];
            let finish!: () => void;
            const release = new Promise<void>((resolve) => {
                finish = resolve;
            });
            const running = runDevice(
                {
                    url: "ws://127.0.0.1:" + gateway.port + "/v1/device-link",
                    id,
                    pairingToken: token,
                    credential: randomBytes(32).toString("base64url"),
                    signal: stop.signal,
                    onReady: (connection) => connections.push(connection),
                },
                {
                    listTools: instrument.listTools,
                    async callTool(name, args, call) {
                        calls.push(call);
                        await release;
                        return instrument.callTool(name, args, call);
                    },
                },
            );
            clean.defer(async () => {
                stop.abort();
                finish();
                await running;
            });
            await expect.poll(() => connections.length, poll).toBe(1);
            await lab.send("Measure the second channel", undefined, true);
            const { sessionId, workspaceId } = grant;
            const list = async () => {
                const data = await request({ action: "list", sessionId });
                if (!("devices" in data)) throw Error("Missing device");
                return data;
            };
            expect((await list()).devices[0]).toMatchObject({
                id,
                hostMcp: false,
                writable: false,
                development: false,
                actions: [{ name: "measure" }],
            });
            await request({
                action: "grant",
                mode: "ask",
                id,
                sessionId,
                workspaceId,
                crossWorkspace: false,
                revision: null,
            });
            const name = actionName(id, "measure");
            const { faux } = lab.worker((jobs, lease) => [deviceTools(pool, network, jobs, lease)]);
            const measure = () => msg(call(name, { channel: 2 }), { stopReason: "toolUse" });
            let transcript: readonly Message[] = [];
            faux.setResponses([
                msg(call("select_environments", { ids: [id] }), { stopReason: "toolUse" }),
                measure(),
                measure(),
                ({ messages }) => {
                    transcript = messages;
                    return msg("Done");
                },
            ]);
            const approval = async () => (await list()).approvals[0];
            await expect.poll(approval, poll).toMatchObject({ deviceId: id, action: "invoke" });
            expect(await request({ action: "list", sessionId, approvalsOnly: true })).toEqual({ approvalCount: 1 });
            expect(calls).toEqual([]);
            await request({ action: "decide", id: (await approval()).id, allow: true });
            await expect.poll(() => calls.length, poll).toBe(1);
            const op = await pool.query("SELECT operation_id FROM pma_platform.tool_operations WHERE session_id=$1", [
                sessionId,
            ]);
            expect(calls[0].operationId).toBe(op.rows[0].operation_id);
            expect(calls[0].deadline).toBeGreaterThan(Date.now());
            socket!.destroy();
            await expect.poll(() => connections.length, poll).toBe(2);
            expect(connections[1]).not.toBe(connections[0]);
            expect(calls[0].signal.aborted).toBe(false);
            finish();
            await expect.poll(() => transcript.length, poll).toBeGreaterThan(0);
            const results = transcript.filter((m) => m.role === "toolResult").filter((m) => m.toolName === name);
            expect(results.map((m) => m.isError)).toEqual([false, true]);
            expect(JSON.stringify(results[0].content)).toContain("15.2 mV");
            expect(calls).toHaveLength(1);
            stop.abort();
            await running;
            await expect.poll(async () => (await list()).devices[0].status, poll).toBe("offline");
            expect(errors).toEqual([]);
        } finally {
            await clean.disposeAsync();
        }
    },
    45000,
);

it.skipIf(!base)("retries a failed disconnect update without needing another socket event", async () => {
    const clean = new AsyncDisposableStack();
    try {
        const lab = await openLab(base!);
        clean.defer(lab.close);
        const { pool, grant } = lab;
        const errors: unknown[] = [];
        const secret = randomUUID();
        const gateway = await startDeviceGateway({ pool, gateway: "sdk", secret, onError: e => errors.push(e) });
        clean.defer(() => gateway.close());
        const network = { secret, routes: { sdk: "http://127.0.0.1:" + gateway.port } };
        const pair = await devices(pool, network, grant, { action: "pair", name: "Probe" });
        if (!("token" in pair)) throw Error("Missing invitation");
        let ready = false;
        const stop = new AbortController();
        const running = runDevice({
            url: "ws://127.0.0.1:" + gateway.port + "/v1/device-link", id: pair.id, pairingToken: pair.token,
            credential: randomBytes(32).toString("base64url"), signal: stop.signal, onReady: () => { ready = true; },
        }, instrument);
        clean.defer(async () => { stop.abort(); await running; });
        await expect.poll(() => ready, poll).toBe(true);
        const failure = Error("PG temporarily unavailable");
        const query = vi.spyOn(pool, "query").mockRejectedValueOnce(failure);
        clean.defer(() => query.mockRestore());
        stop.abort();
        await running;
        await expect.poll(() => errors, poll).toContain(failure);
        expect(query.mock.calls[0][0]).toContain("UPDATE pma_platform.devices SET connection_id=NULL");
        await expect.poll(async () => (await pool.query(
            "SELECT connection_id FROM pma_platform.devices WHERE id=$1", [pair.id],
        )).rows[0].connection_id, poll).toBeNull();
    } finally {
        await clean.disposeAsync();
    }
}, 20000);
