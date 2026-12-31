import { once } from "node:events";
import { createServer } from "node:http";
import { createModels } from "@earendil-works/pi-ai/models";
import { Pool } from "pg";
import { expect, it } from "vitest";
import { WebSocketServer, type WebSocket } from "ws";
import { startSessionWorker } from "../src/session-worker.ts";
import { workerControl } from "../src/worker-control.ts";

it("authenticates admission control and holds a reversible drain through reconnect and stale wakes", async () => {
    const scheduler = new WebSocketServer({ host: "127.0.0.1", port: 0 });
    const peers: WebSocket[] = [];
    const frames: string[] = [];
    scheduler.on("connection", socket => {
        peers.push(socket);
        socket.on("message", frame => frames.push(frame.toString()));
    });
    await once(scheduler, "listening");
    const socket = scheduler.address();
    if (!socket || typeof socket === "string") throw Error("No scheduler");
    const pool = new Pool({ host: "127.0.0.1", port: 1 });
    const worker = startSessionWorker({
        pool, secret: "test", maxSessions: 2, leaseMs: 30_000, models: createModels(),
        schedulerUrl: "ws://127.0.0.1:" + socket.port + "/worker", agent: { model: { provider: "faux", modelId: "faux-1" } },
    });
    const server = createServer(workerControl(worker, "test")).listen(0, "127.0.0.1");
    try {
        await once(server, "listening");
        const http = server.address();
        if (!http || typeof http === "string") throw Error("No control port");
        const request = (path = "", revision = "", secret = "test") => fetch(
            "http://127.0.0.1:" + http.port + "/worker" + path, {
                method: path ? "POST" : "GET",
                headers: { Authorization: "Bearer " + secret, "X-PMA-Revision": revision },
            });
        await expect.poll(() => frames).toEqual(["ready:2"]);
        expect((await request("", "", "nope")).status).toBe(401);
        const { revision } = await (await request()).json();
        expect((await request("/drain", revision, "nope")).status).toBe(401);
        expect((await request("/drain")).status).toBe(409);
        const drain = await (await request("/drain", revision)).json();
        expect(drain.phase).toBe("drained");
        await expect.poll(() => frames.at(-1)).toBe("draining");
        peers[0].terminate();
        await expect.poll(() => peers.length, { timeout: 2500 }).toBe(2);
        peers[1].send("wake");
        const pong = once(peers[1], "pong");
        peers[1].ping();
        await pong;
        expect(worker.stats.claims).toBe(0);
        expect(frames).toEqual(["ready:2", "draining"]);
        expect((await request("/resume", revision)).status).toBe(409);
        expect((await request("/resume", drain.revision)).status).toBe(200);
        await expect.poll(() => frames.at(-1)).toBe("ready:2");
        expect((await request("/seal", drain.revision)).status).toBe(409);
        expect(worker.admission.phase).toBe("accepting");
    } finally {
        server.close();
        await worker.stop();
        await pool.end();
        await new Promise<void>(resolve => scheduler.close(() => resolve()));
    }
});
