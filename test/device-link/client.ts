import { once } from "node:events";
import { WebSocket } from "ws";
import { openProbe } from "./probe.ts";
import type { Ticket } from "./link.ts";

// One locally launched client. Pairing material is delivered on private stdin.
async function run() {
    let data = "";
    for await (const chunk of process.stdin) data += chunk;
    const { port, token }: Ticket = JSON.parse(data);
    if (!Number.isInteger(port) || port < 1 || port > 65535 || typeof token !== "string") throw Error();
    const probe = await openProbe(process.argv[2], process.argv[3]);
    try {
        const socket = new WebSocket("ws://127.0.0.1:" + port, {
            headers: { authorization: "Bearer " + token }, handshakeTimeout: 5000, maxPayload: 1024,
            perMessageDeflate: false,
        });
        socket.on("message", async (frame, binary) => {
            try {
                const { id, action, deadline } = JSON.parse(frame.toString());
                if (binary || typeof id !== "string" || (action !== "read" && action !== "pwd") ||
                    !Number.isSafeInteger(deadline)) throw Error();
                const result = await probe.run(action, Math.min(deadline, Date.now() + 10000));
                if (socket.readyState === WebSocket.OPEN) socket.send(JSON.stringify({ id, ...result }));
            } catch {
                socket.terminate();
            }
        });
        await once(socket, "close");
    } finally {
        await probe.close();
    }
}

run().catch(() => {
    console.error("Debian inspection session unavailable");
    process.exitCode = 1;
});
