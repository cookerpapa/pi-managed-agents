import { spawn, execFileSync } from "node:child_process";
import { once } from "node:events";
import { constants } from "node:fs";
import { lstat, open, readlink, realpath, readFile } from "node:fs/promises";
import { homedir, userInfo } from "node:os";
import { join, resolve } from "node:path";
import { GuestChannels, guestPath } from "./guest-channel.ts";

const bwrap = "/usr/bin/bwrap";
const runtimeFiles = [
    "/usr/bin/bash", "/usr/bin/ls", "/lib64/ld-linux-x86-64.so.2",
    ...["libc.so.6", "libtinfo.so.6", "libgcc_s.so.1", "libselinux.so.1", "libcap.so.2", "libpcre2-8.so.0"]
        .map(lib => "/lib/x86_64-linux-gnu/" + lib),
];

export type Share = { directory: string; writable: boolean; identity?: string };
const failure = (text: string) => ({ text, isError: true });

function validPath(path: unknown): path is string {
    return typeof path === "string" && path.length <= 4096 && !/[\x00-\x1f\x7f\\]/.test(path) &&
        path.split("/").every(part => part && !part.startsWith(".") && !/^(id_rsa|id_ed25519|credentials|.*\.(pem|p12|key))$/i.test(part));
}

// Only ordinary files inside the selected export. The Guest also runs inside its own mount namespace.
async function allowed(root: string, path: string) {
    let current = root;
    for (const part of path.split("/")) {
        current = join(current, part);
        const info = await lstat(current).catch(error => {
            if (error.code === "ENOENT") return undefined;
            return null;
        });
        if (info === undefined) return true;
        if (info === null) return false;
        if (!info.isDirectory() && !(info.isFile() && info.nlink === 1)) return false;
    }
    return true;
}

export async function openShare(share: Share, guest: string, config: string) {
    if (process.platform !== "linux" || process.arch !== "x64" || userInfo().uid === 0 ||
        execFileSync(bwrap, ["--version"], { env: {}, encoding: "utf8" }).trim() !== "bubblewrap 0.12.0")
        throw Error("Requires unprivileged Debian amd64 and Bubblewrap 0.12.0");
    const directory = resolve(share.directory);
    const homes = [homedir(), userInfo().homedir];
    const permitted = [homes[1], "/tmp", "/var/tmp"].some(base =>
        base !== "/" && directory.startsWith(base + "/") && !directory.slice(base.length + 1).split("/").some(p => p.startsWith(".")));
    const executable = await realpath(guest);
    if (!permitted || [...homes, config, executable, import.meta.dirname].some(p => p === directory || p.startsWith(directory + "/")))
        throw Error("Choose a dedicated project directory outside the client and credentials");
    const mountInfo = await readFile("/proc/self/mountinfo", "utf8");
    if (mountInfo.split("\n").some(line => {
        const mount = line.split(" ")[4]?.replace(/\\([0-7]{3})/g, (_, octal) => String.fromCharCode(parseInt(octal, 8)));
        return mount === directory || mount?.startsWith(directory + "/");
    })) throw Error("Choose a project without additional mounts");
    const handle = await open(directory, constants.O_DIRECTORY | constants.O_RDONLY | constants.O_NOFOLLOW);
    const root = "/proc/self/fd/" + handle.fd;
    const channels = new GuestChannels(async (_target, args) => {
        const child = spawn(bwrap, [
            "--unshare-all", "--unshare-user", "--disable-userns", "--assert-userns-disabled",
            "--cap-drop", "ALL", "--die-with-parent", "--new-session", "--clearenv",
            "--setenv", "PATH", "/usr/bin:/bin", "--setenv", "HOME", "/tmp",
            ...runtimeFiles.flatMap(path => ["--ro-bind", path, path]),
            "--symlink", "usr/bin", "/bin", "--tmpfs", "/tmp", "--dev", "/dev",
            "--ro-bind", executable, guestPath, share.writable ? "--bind-fd" : "--ro-bind-fd", "3", "/device",
            "--remount-ro", "/", "--chdir", "/device", guestPath, ...args,
        ], { env: {}, stdio: ["pipe", "pipe", "ignore", handle.fd] });
        const closed = once(child, "close").catch(() => {});
        const stop = () => child.kill("SIGKILL");
        child.stdin!.on("error", stop);
        return {
            output: child.stdout!.setEncoding("utf8"),
            write: data => new Promise<void>((ok, fail) => child.stdin!.write(data, err => err ? fail(err) : ok())),
            async close() { stop(); await closed; },
        };
    });
    const target = { allocation: "device", instance: "local" };
    async function run(action: string, args: Record<string, unknown>, deadline: number) {
        if (!Number.isSafeInteger(deadline) || deadline <= Date.now()) return failure("Request expired");
        if (Buffer.byteLength(JSON.stringify({ action, args })) > 32768 || Object.values(args).some(v => typeof v !== "string" || v.includes("\0") || Buffer.from(v).toString() !== v))
            return failure("Invalid device arguments");
        const keys = Object.keys(args).sort().join(",");
        let command;
        if (action === "pwd" && keys === "") command = { name: "bash", arguments: { command: "pwd" } };
        else if (action === "bash" && keys === "command" && (args.command === "pwd" || args.command === "ls -la"))
            command = { name: "bash", arguments: { command: args.command } };
        else {
            if (!validPath(args.path) || !(await allowed(root, args.path))) return failure("Path outside device policy");
            if (action === "read" && keys === "path") command = { name: action, arguments: args };
            else if (!share.writable) return failure("Read-only device");
            else if (action === "write" && keys === "content,path" && typeof args.content === "string")
                command = { name: action, arguments: args };
            else if (action === "edit" && keys === "newText,oldText,path" &&
                typeof args.oldText === "string" && args.oldText && typeof args.newText === "string")
                command = { name: action, arguments: args };
            else return failure("Unsupported device operation");
        }
        if (await readlink(root) !== directory) return failure("Export has moved");
        const result = await channels.execute(target, { cwd: "/device", command, deadline, timeoutMs: 10_000 });
        if (typeof result.text !== "string" || typeof result.isError !== "boolean") throw Error("Invalid Guest reply");
        if (Buffer.byteLength(result.text) > 32768) return failure("Output exceeds 32 KiB");
        return { text: action === "pwd" ? result.text.trimEnd() : result.text, isError: result.isError };
    }

    async function close() { await channels.close(); await handle.close(); }
    try {
        const info = await handle.stat({ bigint: true });
        const identity = info.dev + ":" + info.ino;
        if (await readlink(root) !== directory || Number(info.uid) !== userInfo().uid ||
            (info.mode & 0o022n) !== 0n || (share.identity && share.identity !== identity))
            throw Error("Device project changed or has unsafe ownership or permissions");
        const probe = await run("pwd", {}, Date.now() + 10_000);
        if (probe.isError || probe.text !== "/device") throw Error("Device isolation unavailable");
        return { identity, run, close };
    } catch (error) {
        await close();
        throw error;
    }
}
