import { randomBytes, randomUUID } from "node:crypto";
import { Pool } from "pg";
import type { Duplex } from "node:stream";
import { expect, it, vi } from "vitest";
import type { TaskId } from "@earendil-works/pi-durable";
import { deviceSubmissions } from "../../src/device-admission.ts";
import { instrument } from "../../examples/instrument.ts";
import { devices } from "../../src/device-control.ts";
import { startDeviceGateway } from "../../src/device-gateway.ts";
import { contact, deviceCommand } from "../../src/device-protocol.ts";
import { runDevice } from "../../src/device-sdk.ts";
import { PlatformTurns, SessionLeases } from "../../src/index.ts";
import { inTransaction } from "../../src/postgres.ts";
import { commandHash } from "../../src/tool-executor.ts";
import { openLab } from "./lab.ts";

const base = process.env.PMA_TEST_DATABASE_URL;
const poll = { timeout: 15000 };

it("expires replay keys only after the original deadline and rejects an old request after clock rollback", () => {
    const start = Date.now();
    const clock = vi.spyOn(Date, "now").mockReturnValue(start);
    try {
        const consume = deviceSubmissions();
        const op = {
            id: randomUUID(), sessionId: randomUUID(), taskId: 10 as TaskId,
            epoch: "1", commandHash: "0".repeat(64), deadline: start + 60_000,
        };
        expect(consume({ ...op, deadline: op.deadline + 1 })).toBe("expired");
        expect(consume(op)).toBeUndefined();
        clock.mockReturnValue(op.deadline - 1);
        expect(consume(op)).toBe("unconfirmed");
        clock.mockReturnValue(op.deadline + 1000);
        expect(consume(op)).toBe("expired");
        clock.mockReturnValue(start);
        expect(consume(op)).toBe("expired");
    } finally {
        clock.mockRestore();
    }
});

it.skipIf(!base)(
    "admits each device action once without a waiting row and collects a delayed reply across reconnect",
    async () => {
        const clean = new AsyncDisposableStack();
        try {
            const lab = await openLab(base!);
            clean.defer(lab.close);
            const { pool, grant, errors } = lab;
            await lab.send("Measure voltage", undefined, true);
            const { sessionId, workspaceId } = grant;
            const [{ leaseId, epoch, turn }] = await new SessionLeases(pool, 60000).claimBatch(1);
            const secret = randomUUID();
            const writes = new Pool({ ...pool.options, max: 1, connectionTimeoutMillis: 1000 });
            const reads = new Pool({ ...pool.options, max: 1, connectionTimeoutMillis: 1000 });
            clean.defer(() => Promise.all([reads.end(), writes.end()]).then(() => {}));
            const gateway = await startDeviceGateway({
                pool: writes, admissionPool: reads, gateway: "sdk", secret, onError: e => errors.push(e),
            });
            clean.defer(() => gateway.close());
            let socket: Duplex;
            gateway.server.on("upgrade", (_, peer) => { socket = peer; });
            const network = { secret, routes: { sdk: "http://127.0.0.1:" + gateway.port } };
            const control = (body: Record<string, unknown>) => devices(pool, network, grant, body);
            const pair = await control({ action: "pair", name: "Voltmeter" });
            if (!("token" in pair)) throw Error("Missing invitation");
            const { id, token } = pair;
            const stop = new AbortController();
            const connections: string[] = [], calls: string[] = [];
            let finish!: () => void;
            const release = new Promise<void>(resolve => { finish = resolve; });
            const running = runDevice(
                {
                    url: "ws://127.0.0.1:" + gateway.port + "/v1/device-link",
                    id,
                    pairingToken: token,
                    credential: randomBytes(32).toString("base64url"),
                    signal: stop.signal,
                    onReady: connection => connections.push(connection),
                },
                {
                    listTools: instrument.listTools,
                    async callTool(name, args, call) {
                        calls.push(call.operationId);
                        if (args.channel === 2) await release;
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

            async function authorize(mode: string, revision?: string) {
                await control({ action: "grant", id, sessionId, workspaceId, mode, revision, crossWorkspace: false });
                const list = await control({ action: "list", sessionId });
                if (!("devices" in list)) throw Error("Missing device");
                return list.devices[0].revision!;
            }
            const revision = await authorize("full");
            function request(taskId: number, channel = 1, version = revision) {
                const name = "device_invoke";
                const input = { deviceId: id, tool: "measure", arguments: { channel } };
                const deadline = Date.now() + 30000;
                const guard = {
                    deviceId: id, connectionId: connections.at(-1)!, gateway: "sdk", revision: version,
                    id: randomUUID(), deadline, hash: deviceCommand(name, input)!.hash, review: false,
                };
                const command = { name: "device", arguments: { name, input, guard } };
                const address = { sessionId, taskId, id: randomUUID(), deadline, epoch, commandHash: commandHash(command) };
                return { address, command, epoch, leaseId };
            }
            const send = (body: ReturnType<typeof request>) => contact(network, "sdk", "submit", body);
            const rows = async () => (await pool.query(
                "SELECT operation_id, state, content FROM pma_platform.tool_operations WHERE session_id=$1", [sessionId],
            )).rows;
            const duplicate = { decision: "unconfirmed" };
            const fast = request(10);
            // Hold the sole write connection and a Session row lock through both submissions.
            await inTransaction(writes, "write", async client => {
                await client.query("SELECT FROM pma_platform.session_fencing WHERE session_id=$1 FOR UPDATE", [sessionId]);
                const replies = await Promise.all([send(fast), send(fast)]);
                expect(replies).toContainEqual({ decision: "inline", reply: { text: "23.5 mV", isError: false } });
                expect(replies).toContainEqual(duplicate);
            });
            expect(await send(fast)).toEqual(duplicate);
            expect(await send(request(10))).toEqual(duplicate);
            expect(await send({ ...fast, address: { ...fast.address, taskId: 9 } })).toEqual(duplicate);
            // An old owner can arrive first. Its refusal must not consume the successor's Task.
            expect(await send({ ...request(12), leaseId: randomUUID() })).toEqual({ decision: "fenced" });
            expect(await rows()).toEqual([]);
            expect(calls).toEqual([fast.address.id]);

            const slow = request(12, 2);
            expect(await send(slow)).toEqual({ decision: "pending" });
            expect(await rows()).toEqual([]);
            const stale = request(13);
            socket!.destroy();
            await expect.poll(() => connections.length, poll).toBe(2);
            expect(connections[1]).not.toBe(connections[0]);
            expect(["conflict", "unavailable"]).toContain((await send(stale)).decision);
            finish();
            await expect.poll(rows, poll).toMatchObject([{
                operation_id: slow.address.id, state: "completed", content: { kind: "delayed" },
            }]);
            expect(JSON.parse((await rows())[0].content.result)).toEqual({ text: "15.2 mV", isError: false });

            const ask = await authorize("ask", revision);
            expect(["conflict", "unavailable"]).toContain((await send(request(14, 1, ask))).decision);
            const restored = await authorize("full", ask);
            expect(["conflict", "unavailable"]).toContain((await send(request(15))).decision);
            await new PlatformTurns(pool).requestStop(sessionId, turn.id);
            expect(await send(request(16, 1, restored))).toEqual({ decision: "stopped" });
            expect(calls).toEqual([fast.address.id, slow.address.id]);
            expect(errors).toEqual([]);
        } finally {
            await clean.disposeAsync();
        }
    },
    45000,
);
