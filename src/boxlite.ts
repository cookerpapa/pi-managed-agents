import { execFile } from "node:child_process";
import { promisify } from "node:util";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import { createRequire } from "node:module";
import { realpath, readFile } from "node:fs/promises";
import { setTimeout as delay } from "node:timers/promises";
import { publicEgress } from "./public-egress.ts";
import { GuestChannels, guestPath, type GuestIO } from "./guest-channel.ts";
import { relayArgs, relayStream } from "./preview-stream.ts";
import { capacity, label, type Instance, type SandboxProvider } from "./sandbox-provider.ts";

type Info = {
    id: string;
    cpus: number;
    memoryMib: number;
    name?: string;
    image: string;
    state: { running: boolean; status: string; pid?: number };
};
type Box = {
    id: string;
    start(): Promise<void>;
    stop(): Promise<void>;
    exec(command: string, args: string[], env: null, tty: false, user: null, timeout: number | null, cwd: string): Promise<{
        stdin(): Promise<{ write(data: Buffer): Promise<void>; close(): Promise<void> }>;
        stderr(): Promise<{ next(): Promise<string | null> }>;
        stdout(): Promise<{ next(): Promise<string | null> }>;
        wait(): Promise<unknown>;
        kill(): Promise<void>;
    }>;
    execSync(
        command: string,
        args: string[],
        env: null,
        user: string | null,
        timeout: number,
        cwd: string,
        max: number,
    ): Promise<{ stdout: string; exitCode: number; stdoutTruncated: boolean }>;
};
type Runtime = {
    create(options: object, name: string): Promise<Box>;
    getInfo(key: string): Promise<Info | null>;
    get(key: string): Promise<Box | null>;
    remove(id: string, force: boolean): Promise<void>;
    close(): void;
};

async function processTree(pid: number): Promise<number[]> {
    const children = await readFile("/proc/" + pid + "/task/" + pid + "/children", "utf8");
    const ids = children.trim().split(/\s+/).filter(Boolean).map(Number);
    return [pid, ...(await Promise.all(ids.map(processTree))).flat()];
}

async function stopped(pid: number) {
    try {
        const stat = await readFile("/proc/" + pid + "/stat", "utf8");
        return stat.slice(stat.lastIndexOf(") ") + 2, stat.lastIndexOf(") ") + 3) === "Z";
    } catch (e) {
        const code = (e as NodeJS.ErrnoException).code;
        if (code === "ENOENT" || code === "ESRCH") return true;
        throw e;
    }
}

export async function boxliteProvider(options: {
    home: string;
    image: string;
    cpus?: number;
    memoryMib?: number;
    denyCidrs?: string[];
}): Promise<SandboxProvider> {
    publicEgress(options.denyCidrs);
    const { JsBoxlite } = createRequire(new URL("../runtimes/package.json", import.meta.url))(
        "@boxlite-ai/boxlite",
    );
    const image = await realpath(options.image);
    const rt: Runtime = new JsBoxlite({ homeDir: options.home });
    async function exact({ allocation, instance }: Instance) {
        const info = await rt.getInfo(instance);
        if (!info || info.id !== instance || info.name !== label(allocation))
            throw Error("Unconfirmed BoxLite instance");
        return info;
    }
    async function running(target: Instance) {
        if (!(await exact(target)).state.running) throw Error("BoxLite unavailable");
        const box = await rt.get(target.instance);
        if (box?.id !== target.instance) throw Error("BoxLite unavailable");
        return box;
    }
    async function open(target: Instance, command: string, args: string[], signal: AbortSignal, timeout: number | null): Promise<GuestIO> {
        const box = await running(target);
        signal.throwIfAborted();
        const relay = await box.exec(command, args, null, false, null, timeout, "/");
        try {
            signal.throwIfAborted();
            const [input, output, diagnostic] = await Promise.all([relay.stdin(), relay.stdout(), relay.stderr()]);
            // Drain without logging arbitrary Guest text.
            void (async () => { while (await diagnostic.next() !== null) {} })().catch(() => {});
            return {
                output: (async function* () {
                    for (;;) {
                        const chunk = await output.next();
                        if (chunk === null) return;
                        yield chunk;
                    }
                })(),
                write: data => input.write(data),
                async close() {
                    const exit = relay.wait().catch(() => {});
                    if (command === guestPath) {
                        void input.close().catch(() => {});
                        if (await Promise.race([exit.then(() => true), delay(2000, false, { ref: false })])) return;
                    }
                    await relay.kill().catch(() => {});
                    await exit;
                },
            };
        } catch (error) {
            await relay.kill().catch(() => {});
            throw error;
        }
    }
    const guests = new GuestChannels((target, args, signal) => open(target, guestPath, args, signal, null));
    return {
        async create(allocation, volume) {
            const box = await rt.create(
                {
                    rootfsPath: image,
                    cpus: options.cpus ?? 2,
                    memoryMib: options.memoryMib ?? 1024,
                    user: "1000:1000",
                    workingDir: "/",
                    env: [{ key: "PATH", value: "/usr/local/bin:/usr/bin:/bin" }],
                    autoStop: 0,
                    autoDelete: 0,
                    autoResume: false,
                    detach: true,
                    entrypoint: ["/bin/sleep"],
                    cmd: ["infinity"],
                    volumes: [
                        { hostPath: volume.path, guestPath: "/workspace", readOnly: false },
                        ...(volume.skills
                            ? [{ hostPath: volume.skills, guestPath: "/skills", readOnly: true }]
                            : []),
                    ],
                    network: {
                        outbound: { mode: "enabled", allowNet: publicEgress(options.denyCidrs).allow },
                        inbound: { mode: "disabled" },
                    },
                },
                label(allocation),
            );
            await box.start();
            return box.id;
        },
        async find(allocation) {
            const info = await rt.getInfo(label(allocation));
            return info?.name === label(allocation) && info.image === "rootfs:" + image ? info.id : undefined;
        },
        async inspect(target) {
            const info = await exact(target);
            if (info.state.running) return capacity(info.cpus * 1000, info.memoryMib);
            return info.state.status === "stopped" ? "stopped" : "unknown";
        },
        async application(target, port, signal) {
            return relayStream(await open(target, "/usr/bin/node", relayArgs(port), signal, 3600), signal);
        },
        async probe(target, args) {
            const box = await running(target);
            const result = await box.execSync("/usr/bin/node", args, null, null, 10, "/", 262144);
            if (result.exitCode !== 0 || result.stdoutTruncated) throw Error("No complete mount reply");
            return result.stdout;
        },
        execute: (target, request) => guests.execute(target, request),
        async destroy(target) {
            const info = await exact(target);
            await guests.detach(target);
            let processes: number[] = [];
            if (info.state.running) {
                const box = await rt.get(target.instance);
                if (box?.id !== target.instance) throw Error("BoxLite unavailable");
                if (!info.state.pid) throw Error("Missing BoxLite supervisor");
                processes = await processTree(info.state.pid);
                await box.stop();
            }
            await promisify(execFile)(
                "/usr/bin/python3",
                [
                    "-I",
                    fileURLToPath(new URL("./boxlite-reap.py", import.meta.url)),
                    join(options.home, "boxes", target.instance),
                ],
                { timeout: 10000 },
            );
            if (processes.length) {
                for (let i = 0; i < 100; i++) {
                    if ((await Promise.all(processes.map(stopped))).every(Boolean)) break;
                    if (i === 99) throw Error("BoxLite process still running");
                    await delay(20);
                }
            }
            await exact(target);
            await rt.remove(target.instance, true);
        },
        async close() {
            await guests.close();
            rt.close();
        },
    };
}
