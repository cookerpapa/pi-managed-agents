import { expect, it } from "vitest";
import { createServer, request, type Server } from "node:http";
import { once } from "node:events";
import { randomUUID } from "node:crypto";
import { WebSocket, WebSocketServer } from "ws";
import { applicationPath, applicationPort, appPreview } from "../src/app-preview.ts";
import { previewGateway } from "../src/preview-gateway.ts";
import { displayEntry } from "../src/transcript.ts";
import type { EntryRecord } from "@earendil-works/pi-durable";

const example = { allocation: randomUUID(), port: 5173, title: "App", path: "/docs?tab=two" };
const viewer = { userId: randomUUID(), tenantId: randomUUID(), loginId: randomUUID(), sessionId: randomUUID(), position: 41 };

it("publishes a card only for an accepted successful tool result without exposing the allocation", () => {
    for (const bad of ["//other.test", "/..//else", "https://other.test", "/\\bad", "/.pma-preview?x", "/\n"]) {
        expect(applicationPath(bad)).toBe(false);
        expect(appPreview({ preview: { ...example, path: bad } })).toBeUndefined();
    }
    for (const port of [22, 0, 49983, 65536, 1.5]) expect(applicationPort(port)).toBe(false);
    const message = { role: "toolResult", toolName: "preview", details: { preview: example }, isError: false, content: [] };
    const entry = { id: 41, kind: "pi.tool-result", model: [message] } as unknown as EntryRecord;
    expect(displayEntry(entry, true, false)).not.toHaveProperty("application");
    expect(displayEntry(entry)).toMatchObject({ application: { title: "App", port: 5173 } });
    expect(JSON.stringify(displayEntry(entry))).not.toContain(example.allocation);
    message.isError = true;
    expect(displayEntry(entry)).not.toHaveProperty("application");
});

async function listen(server: Server) {
    server.listen(0, "127.0.0.1");
    await once(server, "listening");
    const address = server.address();
    if (!address || typeof address === "string") throw Error("Missing local test port");
    return address.port;
}

it("isolates application hosts, proxies HTTP and WebSockets and strips platform credentials", async () => {
    const secret = randomUUID();
    const app = createServer((req, res) => {
        res.setHeader("set-cookie", ["pma_preview=overwrite", "app=1; Domain=localhost; Path=/"]);
        res.end(JSON.stringify({ headers: req.headers, url: req.url }));
    });
    const ws = new WebSocketServer({ server: app });
    ws.on("connection", socket => socket.on("message", data => socket.send(data)));
    const bridge = createServer();
    let count = 0;
    bridge.on("connect", (req, socket) => {
        count++;
        expect(req.headers.authorization).toBe("Bearer " + secret);
        expect(JSON.parse(Buffer.from(String(req.headers["pma-viewer"]), "base64url").toString())).toEqual({
            ...viewer, allocation: example.allocation, port: example.port,
        });
        socket.write("HTTP/1.1 200 OK\r\n\r\n");
        app.emit("connection", socket);
        socket.resume();
    });
    const endpoint = "http://127.0.0.1:" + await listen(bridge);
    const gateway = previewGateway("http://localhost:8323", "http://127.0.0.1:8320", randomUUID(), { url: endpoint, secret });
    const port = await listen(gateway.server);
    const target = new URL(gateway.open(viewer, example));
    async function get(path: string, cookie?: string, host = target.host) {
        const req = request({ host: "127.0.0.1", port, path, agent: false, headers: {
            host, ...(cookie && { cookie }), authorization: "private", "x-forwarded-host": "private",
        }});
        req.end();
        const [reply] = await once(req, "response");
        const body = [];
        for await (const chunk of reply) body.push(chunk);
        return { status: reply.statusCode, headers: reply.headers, body: Buffer.concat(body).toString() };
    }
    try {
        const path = target.pathname + target.search;
        expect((await get("/")).status).toEqual(403);
        expect((await get(path + "1")).status).toEqual(403);
        expect((await get(path, undefined, "other.localhost:8323")).status).toEqual(403);
        const bootstrap = await get(path);
        expect(bootstrap.status).toEqual(303);
        expect(bootstrap.headers.location).toEqual(target.origin + example.path);
        const cookie = bootstrap.headers["set-cookie"][0].split(";")[0];
        expect((await get("/", cookie, "other.localhost:8323")).status).toEqual(403);
        expect(count).toBe(0);
        const result = await get("/v1/me?x=1", cookie + "; pma.session_token=private; app=theme");
        expect(result.status).toBe(200);
        expect(result.body).not.toContain("private");
        expect(result.headers["set-cookie"]).toEqual(["app=1; Path=/"]);
        expect(JSON.parse(result.body)).toMatchObject({ url: "/v1/me?x=1", headers: { cookie: "app=theme" } });
        const socket = new WebSocket("ws://127.0.0.1:" + port + "/hot", "vite-hmr", {
            origin: target.origin, headers: { cookie, host: target.host },
        });
        await once(socket, "open");
        const echo = once(socket, "message");
        socket.send(Buffer.from([0, 255, 128]));
        expect((await echo)[0]).toEqual(Buffer.from([0, 255, 128]));
        socket.close();
        await once(socket, "close");
        expect(count).toBe(2);
    } finally {
        for (const client of ws.clients) client.terminate();
        ws.close();
        await gateway.close();
        bridge.close();
    }
});
