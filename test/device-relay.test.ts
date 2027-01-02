import { createHash, randomBytes, randomUUID } from "node:crypto";
import { once } from "node:events";
import { Pool } from "pg";
import { WebSocket } from "ws";
import { expect, it } from "vitest";
import { provisionUser } from "../src/authentication.ts";
import { devices } from "../src/device-control.ts";
import { startDeviceGateway } from "../src/device-gateway.ts";
import { contact, deviceCommand } from "../src/device-protocol.ts";
import { migratePostgres, SessionLeases } from "../src/index.ts";
import { TenantControl } from "../src/tenant-control.ts";
import { commandHash } from "../src/tool-executor.ts";

const base = process.env.PMA_TEST_DATABASE_URL;

it.skipIf(!base).each([false, true])(
    "binds relay tickets to one direction and consumes the receiver's authorization once (remote %s)",
    async (remote) => {
        const clean = new AsyncDisposableStack();
        try {
            const admin = new Pool({ connectionString: base });
            clean.defer(() => admin.end());
            const db = "relay_" + randomUUID().replaceAll("-", "");
            await admin.query("CREATE DATABASE " + db);
            clean.defer(async () => {
                await admin.query("DROP DATABASE " + db);
            });
            const url = new URL(base!);
            url.pathname = "/" + db;
            const pool = new Pool({ connectionString: url.href });
            clean.defer(() => pool.end());
            await migratePostgres(pool);
            const secret = randomUUID(),
                gateway = "relay";
            const network = { routes: {} as Record<string, string>, secret };
            const receiver = remote ? "receiver" : gateway;
            for (const name of new Set([gateway, receiver])) {
                const host = await startDeviceGateway({ pool, gateway: name, ...network });
                clean.defer(host.close);
                network.routes[name] = "http://127.0.0.1:" + host.port;
            }
            const { userId } = await provisionUser(
                { pool, secret: randomUUID(), origin: "https://relay.invalid" },
                { username: "relay", password: randomUUID() },
            );
            const api = new TenantControl(pool, { agent: { model: { provider: "lab", modelId: "test" } } });
            const owner = { userId, tenantId: (await api.spaces(userId))[0].tenantId },
                sessionId = randomUUID();
            await api.request(owner, "POST", ["sessions"], {
                sessionId,
                requestKey: randomUUID(),
                mode: "steer",
                content: "relay",
                personal: true,
            });
            const [lease] = await new SessionLeases(pool, 30000).claimBatch(1);
            const { epoch, leaseId } = lease;
            const control = (opt: Record<string, unknown>) => devices(pool, network, owner, opt);
            async function connect(name: string, gateway: string) {
                const pair = await control({ action: "pair", name });
                if (!("token" in pair)) throw Error("Missing token");
                const endpoint = network.routes[gateway] + "/v1/device-link/" + pair.id;
                const socket = new WebSocket(endpoint.replace("http://", "ws://"), {
                    headers: {
                        Authorization: "Bearer " + randomBytes(32).toString("base64url"),
                        "X-PMA-Pairing": pair.token,
                        "X-PMA-Writable": "true",
                        "X-PMA-Development": "true",
                    },
                });
                clean.defer(() => socket.terminate());
                const connectionId = JSON.parse((await once(socket, "message"))[0].toString()).connectionId;
                socket.send(JSON.stringify({ type: "skills", tools: [], skills: [] }));
                await control({
                    action: "grant",
                    id: pair.id,
                    sessionId,
                    workspaceId: lease.turn.workspace!.workspaceId,
                    mode: "full",
                    crossWorkspace: false,
                });
                const grant = (
                    await pool.query("SELECT revision FROM pma_platform.device_grants WHERE device_id=$1", [pair.id])
                ).rows[0];
                return {
                    socket,
                    route: { gateway, deviceId: pair.id, connectionId, revision: grant.revision },
                    file: (ticket: string, body?: string) =>
                        fetch(endpoint + "/file", {
                            method: body === undefined ? "GET" : "POST",
                            headers: { authorization: "Bearer " + ticket, "content-type": "application/octet-stream" },
                            body,
                        }),
                };
            }
            const source = await connect("source", gateway),
                target = await connect("target", receiver);
            const input = {
                deviceId: source.route.deviceId,
                path: "data",
                destinationId: target.route.deviceId,
                destinationPath: "out",
            };
            const deadline = Date.now() + 15000;
            const issue = async (taskId: number, peer = target.route) => {
                const id = randomUUID(),
                    name = "device_copy";
                const guard = {
                    ...source.route,
                    id: randomUUID(),
                    deadline,
                    review: false,
                    hash: deviceCommand(name, input)!.hash,
                    peer,
                };
                const command = { name: "device", arguments: { name, input, guard } };
                const address = { sessionId, taskId, id, deadline, epoch, commandHash: commandHash(command) };
                return contact(network, gateway, "submit", { command, address, epoch, leaseId });
            };
            expect(await issue(1, { ...target.route, revision: randomUUID() })).toBe("conflict");
            const next = (client: WebSocket) => once(client, "message").then(([m]) => JSON.parse(m.toString()));
            for (const [index, body] of ["hello", ""].entries()) {
                const upload = next(source.socket);
                expect(await issue(index + 1)).toBe("accepted");
                const a = await upload;
                expect(a.action).toBe("upload");
                expect((await target.file(a.ticket, "bad")).status).toBe(403);
                expect((await source.file(a.ticket)).status).toBe(403);
                const download = next(target.socket);
                const reply = source.file(a.ticket, body);
                const b = await download;
                expect(b.action).toBe("download");
                expect((await source.file(a.ticket, "again")).status).toBe(403);
                const replay = await fetch(network.routes[receiver] + "/private/relay", {
                    method: "POST",
                    body: "again",
                    headers: {
                        authorization: "Bearer " + secret,
                        "content-type": "application/octet-stream",
                        "x-pma-session": sessionId,
                        "x-pma-operation": a.id,
                    },
                });
                expect(replay.status).toBe(409);
                expect(await (await target.file(b.ticket)).text()).toBe(body);
                expect((await target.file(b.ticket)).status).toBe(403);
                const receipt = { size: body.length, sha256: createHash("sha256").update(body).digest("hex") };
                target.socket.send(JSON.stringify({ id: b.id, text: JSON.stringify(receipt), isError: false }));
                const result = await reply;
                expect(result.status).toBe(201);
                expect(await result.json()).toEqual(receipt);
                source.socket.send(JSON.stringify({ id: a.id, text: JSON.stringify(receipt), isError: false }));
            }
            const later = next(source.socket);
            expect(await issue(3)).toBe("accepted");
            const c = await later;
            await control({ action: "ungrant", sessionId, id: target.route.deviceId, revision: target.route.revision });
            expect((await source.file(c.ticket, "late")).status).toBe(409);
            source.socket.send(JSON.stringify({ id: c.id, text: "failed", isError: true }));
        } finally {
            await clean.disposeAsync();
        }
    },
    25000,
);
