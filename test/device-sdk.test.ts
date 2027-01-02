import { randomBytes, randomUUID } from "node:crypto";
import { once } from "node:events";
import { WebSocketServer, type WebSocket } from "ws";
import { expect, it } from "vitest";
import { instrument } from "../examples/instrument.ts";
import { runDevice, type DeviceCall, type DeviceProvider } from "../src/device-sdk.ts";

const credential = () => randomBytes(32).toString("base64url");

async function connect(clean: AsyncDisposableStack, provider: DeviceProvider) {
    const server = new WebSocketServer({ host: "127.0.0.1", port: 0 });
    clean.defer(async () => {
        for (const peer of server.clients) peer.terminate();
        await new Promise<void>((resolve) => server.close(() => resolve()));
    });
    await once(server, "listening");
    const url = "ws://127.0.0.1:" + (server.address() as { port: number }).port + "/v1/device-link";
    const stop = new AbortController();
    const running = runDevice({ url, id: randomUUID(), credential: credential(), signal: stop.signal }, provider);
    clean.defer(async () => {
        stop.abort();
        await running.catch(() => {});
    });
    const [peer] = (await once(server, "connection")) as [WebSocket];
    expect(JSON.parse((await once(peer, "message"))[0].toString())).toEqual(instrument.listTools());
    const connectionId = randomUUID();
    peer.send(JSON.stringify({ type: "ready", connectionId, hostMcp: false }));
    const request = (patch: Record<string, unknown> = {}) => ({
        type: "run",
        id: randomUUID(),
        connectionId,
        action: "invoke",
        deadline: Date.now() + 30000,
        args: { tool: "measure", arguments: { channel: 1 } },
        ...patch,
    });
    const submit = async (frame: unknown) => {
        peer.send(JSON.stringify(frame));
        return JSON.parse((await once(peer, "message"))[0].toString());
    };
    return { peer, running, request, submit, stop };
}

it("rejects insecure endpoints and invalid catalogs before enrollment", async () => {
    const data = { url: "ws://127.0.0.1/v1/device-link", id: randomUUID(), credential: credential() };
    await expect(runDevice({ ...data, url: "ws://example.org/v1/device-link" }, instrument)).rejects.toThrow(
        "endpoint",
    );
    await expect(runDevice({ ...data, pairingToken: data.credential }, instrument)).rejects.toThrow("credential");
    await expect(runDevice(data, { ...instrument, listTools: () => [] })).rejects.toThrow("catalog");
});

it("rejects expired, malformed or duplicate requests and keeps provider failures private", async () => {
    const clean = new AsyncDisposableStack();
    try {
        const calls: DeviceCall[] = [];
        const { peer, running, request, submit } = await connect(clean, {
            ...instrument,
            callTool(_name, _args, call) {
                calls.push(call);
                if (calls.length === 1) throw Error("private provider failure");
                return { text: "ok", isError: false, secret: "private" };
            },
        });
        for (const invalid of [
            { deadline: Date.now() - 1 },
            { action: "bash" },
            { args: { tool: "other", arguments: { channel: 1 } } },
            { args: { tool: "measure", arguments: { channel: 3 } } },
            { args: { tool: "measure", arguments: { channel: 1 }, extra: true } },
        ])
            expect(await submit(request(invalid))).toMatchObject({ isError: true });
        expect(calls).toHaveLength(0);
        const failure = await submit(request());
        expect(failure.text).toContain("unknown");
        expect(failure.text).not.toContain("private");
        const valid = request();
        expect(await submit(valid)).toEqual({ id: valid.id, text: "ok", isError: false });
        expect(calls[1]).toMatchObject({ operationId: valid.id, deadline: valid.deadline });
        const rejected = expect(running).rejects.toThrow("operation failed");
        peer.send(JSON.stringify(valid));
        await rejected;
        expect(calls).toHaveLength(2);
    } finally {
        await clean.disposeAsync();
    }
});

it("keeps a long link open without evicting replay protection on receipt", async () => {
    const clean = new AsyncDisposableStack();
    try {
        let calls = 0;
        const { peer, running, request, submit } = await connect(clean, {
            ...instrument,
            callTool() {
                calls++;
                return { text: "ok", isError: false };
            },
        });
        const first = request({ deadline: Date.now() + 60_000 });
        const ack = (id: string) => peer.send(JSON.stringify({ type: "received", connectionId: first.connectionId, id }));
        ack(randomUUID()); // A late acknowledgement can outlive its reply.
        for (let i = 0; i < 65_537; i++) {
            const frame = i ? request() : first;
            const result = await submit(frame);
            if (result.id !== frame.id || result.isError) throw Error("Invalid device reply");
            ack(frame.id);
        }
        expect(calls).toBe(65_537);
        const rejected = expect(running).rejects.toThrow("operation failed");
        peer.send(JSON.stringify(first));
        await rejected;
        expect(calls).toBe(65_537);
    } finally {
        await clean.disposeAsync();
    }
}, 60_000);

it("signals an in-flight native provider on explicit stop", async () => {
    const clean = new AsyncDisposableStack();
    try {
        let active: DeviceCall | undefined;
        const { peer, running, request, stop } = await connect(clean, {
            ...instrument,
            async callTool(_name, _args, call) {
                active = call;
                await once(call.signal, "abort");
                return { text: "cancelled", isError: true };
            },
        });
        peer.send(JSON.stringify(request()));
        await expect.poll(() => active?.signal.aborted).toBe(false);
        stop.abort();
        await running;
        expect(active?.signal.aborted).toBe(true);
    } finally {
        await clean.disposeAsync();
    }
});
