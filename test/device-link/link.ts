import type { IncomingMessage } from "node:http";
import { randomUUID } from "node:crypto";
import { once } from "node:events";
import { WebSocket, WebSocketServer } from "ws";

export type Ticket = { port: number; token: string };
export type Action = "pwd" | "read";
type Reply = { text: string; isError: boolean };
const unknown = { text: "Device reply lost. Outcome unknown. Do not retry automatically.", isError: true };
export const unavailable = { text: "Device unavailable. No request sent.", isError: true };

function connection(socket: WebSocket) {
    const pending = new Map<string, (result: Reply) => void>();
    socket.on("error", () => socket.terminate());
    socket.on("close", () => {
        for (const finish of pending.values()) finish(unknown);
    });
    socket.on("message", (frame, binary) => {
        try {
            const { id, text, isError } = JSON.parse(frame.toString());
            if (!binary && typeof text === "string" && Buffer.byteLength(text) <= 32768 && typeof isError === "boolean") {
                pending.get(id)?.({ text, isError });
                return;
            }
        } catch { /* malformed reply */ }
        socket.terminate();
    });
    return {
        id: randomUUID(),
        socket,
        send(id: string, action: Action, deadline: number): Promise<Reply> {
            if (socket.readyState !== WebSocket.OPEN || deadline <= Date.now() || pending.size >= 8 || pending.has(id))
                return Promise.resolve(unavailable);
            return new Promise(resolve => {
                const timeout = setTimeout(() => finish(unknown), deadline - Date.now());
                function finish(reply: Reply) {
                    clearTimeout(timeout);
                    pending.delete(id);
                    resolve(reply);
                }
                pending.set(id, finish);
                socket.send(JSON.stringify({ id, action, deadline }), error => {
                    if (error) socket.terminate();
                });
            });
        },
    };
}

export async function listenDevice() {
    let ticket: Ticket | undefined;
    let peer: ReturnType<typeof connection> | undefined;
    let revoked = false;
    const server = new WebSocketServer({
        host: "127.0.0.1", port: 0, maxPayload: 256 * 1024, perMessageDeflate: false,
        verifyClient({ req }: { req: IncomingMessage }) {
            if (!ticket || req.headers.origin || req.headers.authorization !== "Bearer " + ticket.token) return false;
            ticket = undefined;
            return true;
        },
    });
    server.on("connection", socket => {
        peer = connection(socket);
        socket.once("close", () => { if (peer?.socket === socket) peer = undefined; });
    });
    await once(server, "listening");
    const { port } = server.address() as { port: number };
    function revoke() {
        revoked = true;
        ticket = undefined;
        peer?.socket.terminate();
        peer = undefined;
    }
    return {
        deviceId: randomUUID(),
        get revoked() { return revoked; },
        get current() { return peer?.socket.readyState === WebSocket.OPEN ? peer : undefined; },
        invite() {
            if (revoked || peer) throw Error("Device revoked or already connected");
            ticket = { port, token: randomUUID() };
            return ticket;
        },
        revoke,
        async close() {
            revoke();
            await new Promise<void>(resolve => server.close(() => resolve()));
        },
    };
}
