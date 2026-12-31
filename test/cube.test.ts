import { expect, it } from "vitest";
import { randomUUID } from "node:crypto";
import { chmod, mkdtemp, rm, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { tmpdir } from "node:os";
import { once } from "node:events";
import { createServer, type ServerResponse } from "node:http";
import { cubeProvider } from "../src/cube.ts";

function frame(event: unknown, flags = 0) {
    const data = Buffer.from(JSON.stringify(event));
    const head = Buffer.alloc(5);
    head[0] = flags;
    head.writeUInt32BE(data.length, 1);
    return Buffer.concat([head, data]);
}

it("uses Cube private ingress, validates the pinned instance and reuses the verified Guest stream", async () => {
    const receipts = await mkdtemp(join(tmpdir(), "cube-"));
    const allocation = randomUUID();
    const key = randomUUID(),
        traffic = randomUUID(),
        instance = "sb-1234";
    let creation: any,
        execution: any,
        deleteCode = 404;
    let valid = true,
        networking = true;
    const checks: object[] = [];
    const proof = { workspace: randomUUID(), skills: randomUUID() };
    let input: Buffer | undefined;
    const calls: string[] = [];
    let channel: ServerResponse | undefined;
    let tools = 0, starts = 0, eof = 0;
    function sendText(text: string) {
        const output = frame({ event: { data: { stdout: Buffer.from(text).toString("base64") } } });
        channel!.write(output.subarray(0, 3));
        channel!.write(output.subarray(3));
    }
    const server = createServer(async (req, res) => {
        const chunks = [];
        for await (const chunk of req) chunks.push(chunk);
        const raw = Buffer.concat(chunks);
        calls.push(req.method + " " + req.url);
        if (req.url?.startsWith("/sandboxes")) {
            if (req.headers["x-api-key"] !== key || req.headers["cube-traffic-access-token"])
                return res.writeHead(401).end();
            if (req.method === "POST") {
                creation = JSON.parse(raw.toString());
                return res
                    .writeHead(201)
                    .end(
                        JSON.stringify({
                            sandboxID: instance,
                            trafficAccessToken: traffic,
                            clientID: "request",
                        }),
                    );
            }
            if (req.method === "DELETE") return res.writeHead(deleteCode).end();
            return res.end(
                JSON.stringify({
                    sandboxID: instance,
                    clientID: "node",
                    cpuCount: 0, cpuMilli: 500, memoryMB: 768,
                    state: "running",
                    endAtStatus: "never",
                    allowInternetAccess: networking,
                    network: creation.network,
                    metadata: { pmaAllocation: valid ? allocation : "other" },
                }),
            );
        }
        if (req.url === "/" + instance + "/process.Process/CloseStdin" ||
            req.url === "/" + instance + "/process.Process/SendInput" ||
            req.url === "/" + instance + "/process.Process/SendSignal") {
            const command = JSON.parse(raw.toString());
            const guest = command.process.pid === 7;
            if ((!guest && command.process.pid !== 8) || req.headers["cube-traffic-access-token"] !== traffic ||
                req.headers["x-api-key"]) return res.writeHead(403).end();
            if (guest && channel && req.url.endsWith("CloseStdin")) {
                eof++;
                channel.write(frame({ event: { end: { exited: true } } }));
                channel.end(frame({}, 2));
                channel = undefined;
            } else if (guest && channel && command.input) {
                const bytes = Buffer.from(command.input.stdin, "base64");
                if (bytes[4] !== 1) return res.end("{}");
                const request = JSON.parse(bytes.subarray(13).toString());
                if (request.op === "pma.mount") checks.push(request);
                if (request.op === "pma.tool") tools++;
                const body = Buffer.from(JSON.stringify(
                    request.op === "hello" ? { protocol: 1, features: ["pma.tool.v1", "pma.mount.v1"] } :
                    request.op === "pma.mount" ? proof : { text: request.cwd, isError: false },
                ));
                const header = Buffer.alloc(13);
                header.writeUInt32BE(9 + body.length);
                header[4] = 2;
                header.writeUInt32BE(bytes.readUInt32BE(5), 5);
                header.writeUInt32BE(body.length, 9);
                sendText(Buffer.concat([header, body]).toString("base64") + "\n");
            } else if (command.input) input = Buffer.from(command.input.stdin, "base64");
            return res.end("{}");
        }
        if (
            req.url !== "/" + instance + "/process.Process/Start" ||
            req.headers["cube-traffic-access-token"] !== traffic ||
            req.headers["x-api-key"] ||
            req.headers.authorization !== "Basic " + Buffer.from("user:").toString("base64") ||
            raw.readUInt32BE(1) !== raw.length - 5
        )
            return res.writeHead(400).end();
        execution = JSON.parse(raw.subarray(5).toString());
        res.writeHead(200, { "Content-Type": "application/connect+json" });
        res.write(frame({ event: { start: { pid: execution.process.cmd === "/usr/bin/pma-guest" ? 7 : 8 } } }));
        if (execution.stdin && execution.process.cmd === "/usr/bin/pma-guest") {
            starts++;
            channel = res;
            const token = execution.process.args[2];
            sendText(Buffer.from("PI-ENV " + token + "\n").toString("base64") + "\n");
            return;
        }
        if (execution.stdin) {
            const prefix = frame({ event: { data: { stdout: Buffer.from("rea").toString("base64") } } });
            res.write(prefix.subarray(0, 3));
            res.write(prefix.subarray(3));
            res.write(frame({ event: { data: { stdout: Buffer.from("dy\nAP8=\n").toString("base64") } } }));
            res.write(frame({ event: { end: { exited: true } } }));
            return res.end(frame({}, 2));
        }
        res.end(frame({ error: { message: "Unexpected process" } }, 2));
    });
    server.listen(0, "127.0.0.1");
    await once(server, "listening");
    try {
        const api = "http://127.0.0.1:" + (server.address() as { port: number }).port;
        const config = { api, apiKey: key, envd: api + "/{id}", receipts, template: "guest-v1", user: "user" };
        const provider = await cubeProvider(config);
        const target = { allocation, instance };
        expect(
            await provider.create(allocation, {
                workspaceId: randomUUID(),
                path: "/volumes/test/data",
                skills: "/private/tenant/member/data",
                receipt: randomUUID(),
            }),
        ).toBe(instance);
        expect(creation).toMatchObject({
            timeout: -1,
            restartPolicy: "Never",
            network: {
                allowPublicTraffic: false,
                denyOut: expect.arrayContaining(["10.0.0.0/8", "169.254.0.0/16", "127.0.0.0/8"]),
            },
            allow_internet_access: true,
        });
        expect(JSON.parse(creation.metadata["host-mount"])).toEqual([
            { hostPath: "/volumes/test/data", mountPath: "/workspace", readOnly: false },
            { hostPath: "/private/tenant/member/data", mountPath: "/skills", readOnly: true },
        ]);
        const other = await cubeProvider(config);
        expect(await other.find(allocation)).toBe(instance);
        expect(await other.find(randomUUID())).toBeUndefined();
        expect(await other.inspect(target)).toEqual({ cpuMilli: 500, memoryMib: 768 });
        valid = false;
        expect(await other.inspect(target)).toBe("unknown");
        valid = true;
        networking = false;
        expect(await other.inspect(target)).toBe("unknown");
        networking = true;
        creation.network.allowOut = ["10.0.0.0/8"];
        expect(await other.inspect(target)).toBe("unknown");
        delete creation.network.allowOut;
        creation.network.denyOut = creation.network.denyOut.filter((x: string) => x !== "169.254.0.0/16");
        expect(await other.inspect(target)).toBe("unknown");
        const check = { name: ".pma-check-" + randomUUID(), skills: true };
        await expect(other.checkMount(target, check)).resolves.toEqual(proof);
        expect(execution).toMatchObject({ process: { cmd: "/usr/bin/pma-guest" }, stdin: true });
        expect(checks).toEqual([{ ...check, timeoutMs: expect.any(Number), op: "pma.mount" }]);
        expect([starts, tools]).toEqual([1, 0]);
        const stream = await other.application!(target, 5173, AbortSignal.timeout(5000));
        expect(execution.process.args.at(-1)).toBe("5173");
        await new Promise<void>((resolve, reject) => stream.write(Buffer.from("hello"), err => err ? reject(err) : resolve()));
        await expect.poll(() => input?.toString()).toBe("hello");
        const binary = [];
        for await (const part of stream) binary.push(part);
        expect(Buffer.concat(binary)).toEqual(Buffer.from([0, 255]));
        await expect(other.application!(target, 49983, AbortSignal.timeout(5000))).rejects.toThrow("Invalid application port");
        const command = { name: "bash", arguments: { command: "pwd" } };
        const execute = (cwd: string) => other.execute(target, { cwd, command, deadline: Date.now() + 5000, timeoutMs: 3000 });
        expect(await Promise.all([execute("/workspace"), execute("/tmp")])).toEqual([
            { text: "/workspace", isError: false }, { text: "/tmp", isError: false },
        ]);
        expect([starts, tools]).toEqual([1, 2]);
        await expect(other.destroy({ ...target, instance: "unknown" })).rejects.toThrow();
        await expect(other.destroy(target)).rejects.toThrow("not confirmed");
        expect(eof).toBe(1);
        expect(await other.find(allocation)).toBe(instance);
        deleteCode = 204;
        await expect(other.destroy(target)).rejects.toThrow("physical deletion not confirmed");
        expect(await other.find(allocation)).toBe(instance);
        const evidence = join(receipts, allocation + ".destroyed");
        await writeFile(evidence, JSON.stringify({ ...target, allocation: randomUUID() }), { mode: 0o600 });
        await expect(other.destroy(target)).rejects.toThrow("identity mismatch");
        await writeFile(evidence, JSON.stringify({ ...target, instance: "other" }));
        await expect(other.verifyDeletion!(target)).rejects.toThrow("identity mismatch");
        await writeFile(evidence, JSON.stringify(target));
        await chmod(evidence, 0o644);
        await expect(other.destroy(target)).rejects.toThrow("Invalid Cube destruction receipt");
        await chmod(evidence, 0o600);
        expect(await other.inspect(target)).toBe("stopped");
        await other.destroy(target);
        expect(await other.find(allocation)).toBeUndefined();
        expect(calls.filter((x) => x === "POST /sandboxes")).toHaveLength(1);
        expect(calls.filter((x) => x.startsWith("DELETE "))).toEqual([
            "DELETE /sandboxes/" + instance,
            "DELETE /sandboxes/" + instance,
        ]);
    } finally {
        server.closeAllConnections();
        server.close();
        await rm(receipts, { recursive: true, force: true });
    }
});
