import { constants, mkdir, open, readFile, stat, unlink } from "node:fs/promises";
import { join } from "node:path";
import { publicEgress } from "./public-egress.ts";
import { uuid } from "./tenant-control.ts";
import { capacity, type Instance, type SandboxProvider } from "./sandbox-provider.ts";
import { GuestChannels, guestPath, type GuestIO } from "./guest-channel.ts";
import { relayArgs, relayStream } from "./preview-stream.ts";

export type CubeOptions = {
    api: string;
    apiKey: string;
    template: string;
    envd: string;
    user: string;
    receipts: string;
    denyCidrs?: string[];
};
type Receipt = { sandboxID: string; trafficAccessToken?: string; envdAccessToken?: string };

function url(value: string) {
    const u = new URL(value);
    if (
        u.username ||
        u.password ||
        (u.protocol !== "https:" && !(u.protocol === "http:" && u.hostname === "127.0.0.1"))
    )
        throw Error("Invalid Cube endpoint");
    return u;
}

async function body(response: Response, limit: number) {
    if (!response.ok || !response.body) {
        await response.body?.cancel();
        throw Error("Cube response unavailable");
    }
    let n = 0;
    const chunks: Buffer[] = [];
    for await (const chunk of response.body) {
        n += chunk.byteLength;
        if (n > limit) throw Error("Cube response too large");
        chunks.push(Buffer.from(chunk));
    }
    return Buffer.concat(chunks);
}

async function* relayOutput(response: Response, processId: (pid: number | undefined) => void) {
    if (!response.ok || !response.body) {
        await response.body?.cancel();
        throw Error("Cube relay unavailable");
    }
    let buffer = Buffer.alloc(0), running = false, ended = false;
    for await (const part of response.body) {
        buffer = Buffer.concat([buffer, part]);
        while (buffer.length >= 5) {
            const size = buffer.readUInt32BE(1);
            if (size > 512 * 1024) throw Error("Oversized Cube frame");
            if (buffer.length < size + 5) break;
            const flags = buffer[0];
            const { event, error } = JSON.parse(buffer.toString("utf8", 5, size + 5));
            buffer = buffer.subarray(size + 5);
            if (flags === 2 && !error && ended) return;
            if (flags || !event || ended) throw Error("Invalid Cube stream");
            if (!running && Number.isSafeInteger(event.start?.pid) && event.start.pid > 0) {
                processId(event.start.pid);
                running = true;
            } else if (running && event.data?.stdout) yield Buffer.from(event.data.stdout, "base64").toString();
            else if (running && event.end?.exited) {
                processId(undefined);
                if (event.end.error || event.end.exitCode) throw Error("Cube relay failed");
                ended = true;
            }
            else if (!event.keepalive && !event.data?.stderr) throw Error("Cube relay failed");
        }
    }
    throw Error("Incomplete Cube stream");
}

export async function cubeProvider(config: CubeOptions): Promise<SandboxProvider> {
    if (
        !config.apiKey ||
        !config.template ||
        !config.envd.includes("{id}") ||
        !/^[a-z_][a-z0-9_-]*$/.test(config.user) ||
        config.user === "root"
    )
        throw Error("Invalid Cube configuration");
    const api = url(config.api);
    url(config.envd.replace("{id}", "example"));
    await mkdir(config.receipts, { recursive: true, mode: 0o700 });
    const dir = await stat(config.receipts);
    if (dir.mode & 0o077 || dir.uid !== process.getuid?.())
        throw Error("Private Cube receipt directory required");
    const path = (id: string) => join(config.receipts, uuid(id) + ".json");
    const control = (route: string, method = "GET", value?: unknown) =>
        fetch(new URL(route, api), {
            method,
            redirect: "error",
            signal: AbortSignal.timeout(60000),
            headers: { "X-API-Key": config.apiKey, "content-type": "application/json" },
            body: value === undefined ? undefined : JSON.stringify(value),
        });
    async function receipt(a: string): Promise<Receipt> {
        const info = JSON.parse(await readFile(path(a), "utf8"));
        if (!/^[A-Za-z0-9_-]{1,128}$/.test(info?.sandboxID ?? "")) throw Error("Invalid Cube receipt");
        return info;
    }
    const { deny } = publicEgress(config.denyCidrs);
    async function exact(target: Instance) {
        const info = await receipt(target.allocation);
        if (info.sandboxID !== target.instance) throw Error("Cube identity mismatch");
        return info;
    }
    // Only the physical owner or its operator can attest destruction. CubeAPI can
    // return 204 after removing just the route. Keep both receipts until settlement.
    const proof = (target: Instance) => join(config.receipts, uuid(target.allocation) + ".destroyed");
    async function destroyed(target: Instance) {
        const file = await open(proof(target), constants.O_RDONLY | constants.O_NOFOLLOW | constants.O_NONBLOCK)
            .catch((error: NodeJS.ErrnoException) => {
                if (error.code !== "ENOENT") throw error;
            });
        if (!file) return false;
        try {
            const info = await file.stat();
            if (!info.isFile() || info.size > 512 || info.uid !== process.getuid?.() || info.mode & 0o077)
                throw Error("Invalid Cube destruction receipt");
            const value = JSON.parse(await file.readFile("utf8"));
            if (value?.allocation !== target.allocation || value.instance !== target.instance)
                throw Error("Cube destruction identity mismatch");
            return true;
        } finally {
            await file.close();
        }
    }
    async function verifyDeletion(target: Instance) {
        await exact(target);
        if (!await destroyed(target)) throw Error("Cube physical deletion not confirmed");
    }
    async function forgetReceipt(target: Instance) {
        await exact(target);
        await unlink(path(target.allocation));
        await unlink(proof(target));
    }
    async function processApi(target: Instance) {
        const access = await exact(target);
        const token = access.trafficAccessToken;
        if (!token) throw Error("Missing private ingress credential");
        const base = url(config.envd.replace("{id}", target.instance)).href.replace(/\/?$/, "/");
        return (method: "Start" | "SendInput" | "SendSignal" | "CloseStdin", value: object, signal: AbortSignal, timeout?: number) => {
            const input = Buffer.from(JSON.stringify(value));
            const head = Buffer.alloc(5);
            head.writeUInt32BE(input.length, 1);
            return fetch(new URL("process.Process/" + method, base), {
                method: "POST", redirect: "error", signal,
                headers: {
                    "Content-Type": method === "Start" ? "application/connect+json" : "application/json",
                    "Connect-Protocol-Version": "1",
                    ...(timeout ? { "Connect-Timeout-Ms": String(timeout) } : {}),
                    "Cube-Traffic-Access-Token": token,
                    "E2b-Traffic-Access-Token": token,
                    ...(access.envdAccessToken ? { "X-Access-Token": access.envdAccessToken } : {}),
                    Authorization: "Basic " + Buffer.from(config.user + ":").toString("base64"),
                },
                body: method === "Start" ? Buffer.concat([head, input]) : input,
            });
        };
    }
    async function startGuest(target: Instance, cmd: string, args: string[], signal: AbortSignal, timeout?: number): Promise<GuestIO> {
        const send = await processApi(target);
        const controller = new AbortController();
        const active = AbortSignal.any([signal, controller.signal]);
        const response = await send("Start", { process: { cmd, args, cwd: "/" }, stdin: true }, active, timeout);
        let pid: number | undefined;
        return {
            output: relayOutput(response, value => { pid = value; }),
            async write(data) {
                if (!pid) throw Error("Cube process unavailable");
                const reply = await send("SendInput", { process: { pid }, input: { stdin: data.toString("base64") } },
                    AbortSignal.any([active, AbortSignal.timeout(15000)]));
                await reply.body?.cancel();
                if (!reply.ok) throw Error("Cube input failed");
            },
            async close() {
                try {
                    if (pid) {
                        const reply = cmd === guestPath
                            ? await send("CloseStdin", { process: { pid } }, AbortSignal.timeout(3000))
                            : await send("SendSignal", { process: { pid }, signal: "SIGNAL_SIGTERM" }, AbortSignal.timeout(3000));
                        await reply.body?.cancel();
                    }
                } finally {
                    controller.abort();
                }
            },
        };
    }
    const guests = new GuestChannels((target, args, signal) => startGuest(target, guestPath, args, signal));
    return {
        async create(allocation, volume) {
            const response = await control("/sandboxes", "POST", {
                templateID: config.template,
                timeout: -1,
                restartPolicy: "Never",
                autoPause: false,
                autoResume: false,
                allow_internet_access: true,
                network: { allowPublicTraffic: false, denyOut: deny },
                metadata: {
                    pmaAllocation: allocation,
                    "host-mount": JSON.stringify([
                        {
                            hostPath: volume.path,
                            mountPath: "/workspace",
                            readOnly: false,
                        },
                        ...(volume.skills
                            ? [{ hostPath: volume.skills, mountPath: "/skills", readOnly: true }]
                            : []),
                    ]),
                },
            });
            const { sandboxID, trafficAccessToken, envdAccessToken } = JSON.parse(
                (await body(response, 65536)).toString(),
            );
            if (typeof sandboxID !== "string" || !/^[a-zA-Z0-9_-]{1,128}$/.test(sandboxID))
                throw Error("Invalid Cube instance");
            const file = await open(path(allocation), "wx", 0o600);
            try {
                await file.writeFile(JSON.stringify({ sandboxID, trafficAccessToken, envdAccessToken }));
                await file.sync();
            } finally {
                await file.close();
            }
            return sandboxID;
        },
        async find(allocation) {
            // A filtered list can omit unreachable nodes. Only our saved create response proves ownership.
            try {
                return (await receipt(allocation)).sandboxID;
            } catch (e) {
                if ((e as NodeJS.ErrnoException).code === "ENOENT") return;
                throw e;
            }
        },
        async inspect(target) {
            await exact(target);
            if (await destroyed(target)) return "stopped";
            const detail = JSON.parse(
                (await body(await control("/sandboxes/" + target.instance), 262144)).toString(),
            );
            if (
                detail.sandboxID !== target.instance ||
                detail.metadata?.pmaAllocation !== target.allocation ||
                detail.allowInternetAccess !== true ||
                !Array.isArray(detail.network?.denyOut) ||
                !deny.every((range) => detail.network.denyOut.includes(range)) ||
                (detail.network.allowOut?.length ?? 0) > 0 ||
                (detail.network.rules?.length ?? 0) > 0 ||
                detail.network?.allowPublicTraffic !== false ||
                detail.endAtStatus !== "never"
            )
                return "unknown";
            if (detail.state !== "running") return "unknown";
            const milli = detail.cpuMilli ?? (Number.isInteger(detail.cpuCount) ? detail.cpuCount * 1000 : 0);
            return capacity(milli, detail.memoryMB);
        },
        async application(target, port, signal) {
            return relayStream(await startGuest(target, "/usr/bin/node", relayArgs(port), signal, 3600000), signal);
        },
        checkMount: (target, check) => guests.checkMount(target, check),
        execute: (target, request) => guests.execute(target, request),
        async destroy(target, receipt) {
            await exact(target);
            await guests.detach(target);
            if (!await destroyed(target)) {
                const result = await control("/sandboxes/" + target.instance, "DELETE");
                await result.body?.cancel();
                if (result.status !== 204) throw Error("Cube deletion not confirmed");
                await verifyDeletion(target);
            }
            if (!receipt) await forgetReceipt(target);
        },
        verifyDeletion,
        forgetReceipt,
        close: () => guests.close(),
    };
}
