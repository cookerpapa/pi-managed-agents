import { once } from "node:events";
import { randomUUID } from "node:crypto";
import { WebSocket } from "ws";
import { expect, it } from "vitest";
import { listenDevice, type Ticket, unavailable } from "./link.ts";

function dial({ port, token }: Ticket) {
    return new WebSocket("ws://127.0.0.1:" + port, { headers: { authorization: "Bearer " + token } });
}

it("consumes a ticket once and never forwards in-flight work to a replacement", async () => {
    const link = await listenDevice();
    try {
        const ticket = link.invite();
        await expect(once(dial({ ...ticket, token: randomUUID() }), "open")).rejects.toThrow("401");
        const first = dial(ticket);
        await once(first, "open");
        const original = link.current!;
        const received = once(first, "message");
        const request = original.send(randomUUID(), "pwd", Date.now() + 3000);
        await received;
        first.terminate();
        expect(await request).toMatchObject({ text: expect.stringContaining("unknown"), isError: true });
        await expect(once(dial(ticket), "open")).rejects.toThrow("401");
        const second = dial(link.invite());
        await once(second, "open");
        expect(link.current!.id).not.toBe(original.id);
        const next = once(second, "message");
        expect(await original.send(randomUUID(), "read", Date.now() + 3000)).toEqual(unavailable);
        const op = randomUUID();
        const fresh = link.current!.send(op, "pwd", Date.now() + 3000);
        expect(JSON.parse((await next)[0].toString()).id).toBe(op);
        second.send(JSON.stringify({ id: "stale", text: "stale", isError: false }));
        second.send(JSON.stringify({ id: op, text: "/device", isError: false }));
        expect(await fresh).toEqual({ text: "/device", isError: false });
        const current = link.current!;
        link.revoke();
        expect(link.current).toBeUndefined();
        expect(await current.send(randomUUID(), "read", Date.now() + 3000)).toEqual(unavailable);
        expect(() => link.invite()).toThrow();
    } finally {
        await link.close();
    }
});
