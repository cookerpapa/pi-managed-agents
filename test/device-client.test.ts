import { spawn } from "node:child_process";
import { randomBytes, randomUUID } from "node:crypto";
import { once } from "node:events";
import { chmod, link, mkdir, mkdtemp, readFile, rename, rm, stat, symlink, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { expect, it } from "vitest";
import { WebSocketServer, type WebSocket } from "ws";
import { openShare } from "../src/device-local.ts";

const guest = process.env.PMA_TEST_DEVICE_GUEST;

async function fixture() {
    const root = await mkdtemp("/tmp/pma-device-");
    const directory = join(root, "shared");
    const config = join(root, "config");
    await mkdir(directory, { mode: 0o700 });
    return { root, directory, config, close: () => rm(root, { recursive: true }) };
}

it("rejects nonlocal cleartext before connecting or saving a device key", async () => {
    const f = await fixture();
    try {
        const child = spawn(process.execPath, [
            "src/device-client.ts", "pair", "--id", randomUUID(), "--url", "ws://invalid.example/v1/device-link",
            "--directory", f.directory, "--config", f.config,
        ], { env: { HOME: f.root }, stdio: "ignore" });
        expect((await once(child, "exit"))[0]).toBe(1);
        await expect(stat(f.config)).rejects.toMatchObject({ code: "ENOENT" });
    } finally {
        await f.close();
    }
});

it.skipIf(!guest)("keeps the local directory authoritative across read-only, write and replacement", async () => {
    const f = await fixture();
    const share = { directory: f.directory, writable: false };
    try {
        await writeFile(f.config, "private");
        await writeFile(join(f.directory, "txt"), "hello");
        await writeFile(join(f.directory, ".env"), "private");
        await symlink(f.config, join(f.directory, "escaped"));
        await link(f.config, join(f.directory, "linked"));
        await expect(openShare(share, guest!, join(f.directory, "config"))).rejects.toThrow();
        await symlink(f.directory, join(f.root, "alias"));
        await expect(openShare({ ...share, directory: join(f.root, "alias") }, guest!, f.config)).rejects.toThrow();
        const deadline = Date.now() + 10000;
        const ro = await openShare(share, guest!, f.config);
        try {
            expect(await ro.run("read", { path: "txt" }, deadline)).toEqual({ text: "hello", isError: false });
            for (const path of ["/etc/passwd", "../config", "txt/../../config", "escaped", "linked", ".env", "nested/.env", "id_rsa", "token.pem"]) {
                const result = await ro.run("read", { path }, deadline);
                expect(result.isError, path).toBe(true);
                expect(result.text).not.toContain("private");
            }
            expect((await ro.run("write", { path: "txt", content: "modified" }, deadline)).isError).toBe(true);
            expect((await ro.run("bash", { command: "ls -la" }, deadline)).text).toContain("txt");
        } finally {
            await ro.close();
        }
        const rw = await openShare({ ...share, writable: true }, guest!, f.config);
        try {
            for (const command of ["echo hi", "pwd\nls", "pwd; ls"]) {
                expect((await rw.run("bash", { command }, deadline)).isError).toBe(true);
            }
            expect((await rw.run("edit", { path: "txt", oldText: "hello", newText: "world" }, deadline)).isError).toBe(false);
            expect(await readFile(join(f.directory, "txt"), "utf8")).toBe("world");
            expect((await rw.run("write", { path: "new/ok", content: "1" }, deadline)).isError).toBe(false);
            expect(await readFile(join(f.directory, "new/ok"), "utf8")).toBe("1");
            expect((await rw.run("write", { path: "escaped", content: "x" }, deadline)).isError).toBe(true);
            expect((await rw.run("write", { path: "txt", content: "x".repeat(32768) }, deadline)).isError).toBe(true);
            expect((await rw.run("write", { path: "txt", content: "late" }, 0)).isError).toBe(true);
            expect(await readFile(join(f.directory, "txt"), "utf8")).toBe("world");
            expect(await readFile(f.config, "utf8")).toBe("private");
            await rename(f.directory, join(f.root, "old"));
            await mkdir(f.directory, { mode: 0o700 });
            expect((await rw.run("pwd", {}, deadline)).isError).toBe(true);
        } finally {
            await rw.close();
        }
        await expect(openShare({ ...share, identity: rw.identity }, guest!, f.config)).rejects.toThrow();
    } finally {
        await f.close();
    }
});

it.skipIf(!guest)("pairs once, reconnects with the device key and rejects duplicate operations and loose credentials", async () => {
    const f = await fixture();
    const server = new WebSocketServer({ host: "127.0.0.1", port: 0 });
    await once(server, "listening");
    const url = "ws://127.0.0.1:" + (server.address() as { port: number }).port + "/v1/device-link";
    const id = randomUUID();
    const ticket = randomBytes(32).toString("base64url");
    const children = new Set<ReturnType<typeof spawn>>();
    let logs = "";
    function start(enroll = false) {
        const command = enroll ? ["pair", "--url", url, "--id", id, "--directory", f.directory] : ["run"];
        const child = spawn(process.execPath, ["src/device-client.ts", ...command, "--config", f.config, "--guest", guest!],
            { env: { HOME: f.root } });
        children.add(child);
        child.stdout.on("data", b => { logs += b; });
        child.stderr.on("data", b => { logs += b; });
        child.stdin.end(enroll ? ticket + "\n" : "");
        return once(child, "exit").then(([code]) => { children.delete(child); return code; });
    }
    async function ready(first = false) {
        const [socket, request] = await once(server, "connection") as [WebSocket, import("node:http").IncomingMessage];
        expect(request.url).toBe("/v1/device-link/" + id);
        expect(request.headers["x-pma-pairing"]).toBe(first ? ticket : undefined);
        expect(request.headers["x-pma-writable"]).toBe("false");
        const connectionId = randomUUID();
        socket.send(JSON.stringify({ type: "ready", connectionId }));
        const operation = JSON.stringify({ type: "run", connectionId, id: randomUUID(), action: "pwd", args: {}, deadline: Date.now() + 5000 });
        socket.send(operation);
        const [frame] = await once(socket, "message");
        expect(JSON.parse(frame.toString())).toMatchObject({ text: "/device", isError: false });
        return { socket, operation, auth: request.headers.authorization };
    }
    try {
        const pairing = start(true);
        const first = await ready(true);
        expect((await stat(f.config)).mode & 0o777).toBe(0o600);
        first.socket.terminate();
        const next = await ready();
        expect(first.auth).toMatch(/^Bearer [\w-]{43}$/);
        expect(next.auth).toBe(first.auth);
        next.socket.close(4001);
        expect(await pairing).toBe(0);
        const running = start();
        const resumed = await ready();
        expect(resumed.auth).toBe(first.auth);
        resumed.socket.send(resumed.operation);
        expect(await running).toBe(1);
        const restart = start();
        const again = await ready();
        again.socket.close(4003);
        expect(await restart).toBe(0);
        await chmod(f.config, 0o644);
        expect(await start()).toBe(1);
        expect(logs).not.toContain(ticket);
        expect(logs).not.toContain(first.auth!.slice(7));
    } finally {
        for (const child of children) child.kill("SIGKILL");
        for (const socket of server.clients) socket.terminate();
        await new Promise<void>(resolve => server.close(() => resolve()));
        await f.close();
    }
}, 20_000);
