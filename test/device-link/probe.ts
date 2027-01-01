import { isUtf8 } from "node:buffer";
import { execFileSync, spawn } from "node:child_process";
import { once } from "node:events";
import { constants } from "node:fs";
import { open } from "node:fs/promises";
import { isAbsolute } from "node:path";
import type { Writable } from "node:stream";
import { GuestChannels, guestPath } from "../../src/guest-channel.ts";

const bwrap = "/usr/bin/bwrap";
const limit = 16 * 1024;

async function snapshot(file: string) {
    const fd = await open(file, constants.O_RDONLY | constants.O_NOFOLLOW | constants.O_NONBLOCK);
    try {
        const stat = await fd.stat();
        if (!stat.isFile() || stat.size > limit) throw Error("Share one regular file of at most 16 KiB");
        const buffer = Buffer.alloc(limit + 1);
        const { bytesRead } = await fd.read(buffer);
        const data = buffer.subarray(0, bytesRead);
        if (bytesRead !== stat.size || !isUtf8(data) || data.includes(0)) throw Error("Expected a stable UTF-8 report");
        return data;
    } finally {
        await fd.close();
    }
}

export async function openProbe(file: string, guest: string) {
    if (process.platform !== "linux" || process.arch !== "x64" || process.getuid?.() === 0 ||
        !isAbsolute(guest) || execFileSync(bwrap, ["--version"], { env: {}, encoding: "utf8" }).trim() !== "bubblewrap 0.12.0")
        throw Error("Expected an unprivileged Linux amd64 client, Bubblewrap 0.12.0 and an absolute Guest path");
    const report = await snapshot(file);
    const channels = new GuestChannels(async (_target, args) => {
        const child = spawn(bwrap, [
            "--unshare-all", "--unshare-user", "--disable-userns", "--assert-userns-disabled",
            "--cap-drop", "ALL", "--die-with-parent", "--new-session", "--clearenv",
            "--setenv", "PATH", "/usr/bin:/bin", "--setenv", "HOME", "/tmp",
            ...["/usr/bin/bash", "/lib64/ld-linux-x86-64.so.2", "/lib/x86_64-linux-gnu/libc.so.6",
                "/lib/x86_64-linux-gnu/libtinfo.so.6", "/lib/x86_64-linux-gnu/libgcc_s.so.1"]
                .flatMap(path => ["--ro-bind", path, path]),
            "--symlink", "usr/bin", "/bin", "--tmpfs", "/tmp", "--dev", "/dev",
            "--ro-bind", guest, guestPath, "--ro-bind-data", "3", "/device/report.txt",
            "--chdir", "/device", guestPath, ...args,
        ], { env: {}, stdio: ["pipe", "pipe", "ignore", "pipe"] });
        const closed = once(child, "close").catch(() => {});
        const stop = () => child.kill("SIGKILL");
        const stdin = child.stdin!;
        stdin.on("error", stop);
        const input = child.stdio[3] as Writable;
        input.on("error", stop);
        input.end(report);
        return {
            output: child.stdout!.setEncoding("utf8"),
            write: data => new Promise<void>((resolve, reject) =>
                stdin.write(data, err => err ? reject(err) : resolve())),
            async close() {
                stop();
                await closed;
            },
        };
    });
    const target = { allocation: "device", instance: "probe" };
    return {
        async run(action: "pwd" | "read", deadline: number) {
            if (action !== "pwd" && action !== "read") throw Error("Unknown device operation");
            const command = action === "pwd" ? { name: "bash", arguments: { command: "pwd" } }
                : { name: "read", arguments: { path: "report.txt", limit: limit + 1 } };
            const reply = await channels.execute(target, { cwd: "/device", command, deadline, timeoutMs: 5000 });
            if (typeof reply.text !== "string" || typeof reply.isError !== "boolean" || Buffer.byteLength(reply.text) > 32768)
                throw Error("Invalid Guest result");
            return { text: action === "pwd" ? reply.text.trimEnd() : reply.text, isError: reply.isError };
        },
        close: () => channels.close(),
    };
}
