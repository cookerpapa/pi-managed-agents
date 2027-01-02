import { spawn, execFileSync, type ChildProcessWithoutNullStreams } from "node:child_process";
import { fileURLToPath } from "node:url";
import { once } from "node:events";
import { constants, existsSync, fstatSync, readFileSync, readlinkSync } from "node:fs";
import { lstat, open, readlink, realpath } from "node:fs/promises";
import { homedir, userInfo } from "node:os";
import { join, resolve } from "node:path";
import { transferFile, discover, type Transfer } from "./device-stream.ts";
import { GuestChannels, guestPath } from "./guest-channel.ts";

const bwrap = "/usr/bin/bwrap";
const runtimeFiles = [
    "/usr/bin/bash",
    "/usr/bin/ls",
    "/lib64/ld-linux-x86-64.so.2",
    ...["libc.so.6", "libtinfo.so.6", "libgcc_s.so.1", "libselinux.so.1", "libcap.so.2", "libpcre2-8.so.0"].map(
        (lib) => "/lib/x86_64-linux-gnu/" + lib,
    ),
];

export type Share = { directory: string; writable: boolean; development?: boolean; identity?: string };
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

export async function openDeviceDirectory(share: Share, excluded: string[]) {
    if (process.platform !== "linux" || process.arch !== "x64" || userInfo().uid === 0 ||
        execFileSync(bwrap, ["--version"], { env: {}, encoding: "utf8" }).trim() !== "bubblewrap 0.12.0")
        throw Error("Requires unprivileged Debian amd64 and Bubblewrap 0.12.0");
    const directory = resolve(share.directory);
    const homes = [homedir(), userInfo().homedir];
    const permitted = [homes[1], "/tmp", "/var/tmp"].some(base =>
        base !== "/" && directory.startsWith(base + "/") && !directory.slice(base.length + 1).split("/").some(p => p.startsWith(".")));
    const node = await realpath(process.execPath);
    if (!permitted || [...homes, ...excluded, node, import.meta.dirname].some(p => p === directory || p.startsWith(directory + "/")))
        throw Error("Choose a dedicated project directory outside the client and credentials");
    const handle = await open(directory, constants.O_DIRECTORY | constants.O_RDONLY | constants.O_NOFOLLOW);
    const root = "/proc/self/fd/" + handle.fd;
    // Recheck the pinned directory at reconnect and immediately before each new bind.
    function verifyExport() {
        const info = fstatSync(handle.fd, { bigint: true });
        const identity = info.dev + ":" + info.ino;
        if (
            readlinkSync(root) !== directory ||
            Number(info.uid) !== userInfo().uid ||
            (info.mode & 0o022n) !== 0n ||
            (share.identity && share.identity !== identity)
        )
            throw Error("Device project changed or has unsafe ownership or permissions");
        const mountInfo = readFileSync("/proc/self/mountinfo", "utf8");
        if (mountInfo.split("\n").some(line => {
            const mount = line.split(" ")[4]?.replace(/\\([0-7]{3})/g, (_, octal) => String.fromCharCode(parseInt(octal, 8)));
            return mount === directory || mount?.startsWith(directory + "/");
        })) throw Error("Choose a project without additional mounts");
        return identity;
    }
    const developmentFiles = ["/usr/bin", "/usr/lib", "/usr/lib64", "/usr/share/nodejs", "/usr/share/zoneinfo"].filter(
        existsSync,
    );
    function sandbox(write: boolean, development: boolean) {
        verifyExport();
        const files = development ? developmentFiles : runtimeFiles;
        const tools = development ? [
            "--symlink", "usr/lib", "/lib", "--symlink", "usr/lib64", "/lib64",
            "--ro-bind", node, "/opt/pma/bin/node",
        ] : [];
        return [
            "--unshare-all", "--unshare-user", "--disable-userns", "--assert-userns-disabled",
            "--cap-drop", "ALL", "--die-with-parent", "--new-session", "--clearenv",
            "--setenv", "PATH", "/opt/pma/bin:/usr/bin:/bin", "--setenv", "HOME", "/tmp",
            "--setenv", "LANG", "C.UTF-8",
            ...files.flatMap(path => ["--ro-bind", path, path]), ...tools,
            "--symlink", "usr/bin", "/bin", "--tmpfs", "/tmp", "--dev", "/dev",
            write && share.writable ? "--bind-fd" : "--ro-bind-fd", "3", "/device",
        ];
    }
    return { handle, root, sandbox, verifyExport };
}

export async function openShare(share: Share, guest: string, config: string) {
    const executable = await realpath(guest);
    const { handle, root, sandbox, verifyExport } = await openDeviceDirectory(share, [config, executable]);
    const directory = resolve(share.directory);
    const helper = (action: string, args: string[]) => {
        if (!share.development || (action === "download" && !share.writable)) throw Error("Device policy");
        return spawn(
            bwrap,
            [
                ...sandbox(action === "download", true),
                "--proc",
                "/proc",
                "--ro-bind",
                fileURLToPath(new URL("./device-files.py", import.meta.url)),
                "/pma-files.py",
                "--remount-ro",
                "/",
                "--chdir",
                "/device",
                "/usr/bin/python3",
                "-ISB",
                "/pma-files.py",
                action,
                ...args,
            ],
            { env: {}, stdio: ["pipe", "pipe", "pipe", handle.fd] },
        ) as ChildProcessWithoutNullStreams;
    };
    const guestChannels = (write: boolean, development = false) =>
        new GuestChannels(async (_target, args) => {
            const program = development ? "/pma-guest" : guestPath;
            const child = spawn(
                bwrap,
                [
                    ...sandbox(write, development),
                    "--ro-bind",
                    executable,
                    program,
                    "--remount-ro",
                    "/",
                    "--chdir",
                    "/device",
                    program,
                    ...args,
                ],
                { env: {}, stdio: ["pipe", "pipe", "ignore", handle.fd] },
            );
            const closed = once(child, "close").catch(() => {});
            const stop = () => child.kill("SIGKILL");
            child.stdin!.on("error", stop);
            return {
                output: child.stdout!.setEncoding("utf8"),
                write: (data) =>
                    new Promise<void>((ok, fail) => child.stdin!.write(data, (err) => (err ? fail(err) : ok()))),
                async close() {
                    stop();
                    await closed;
                },
            };
        });
    const channels = guestChannels(share.writable);
    const shells = new Set<GuestChannels>();
    const target = { allocation: "device", instance: "local" };
    async function run(action: string, args: Record<string, unknown>, deadline: number, transfer?: Transfer) {
        if (!Number.isSafeInteger(deadline) || deadline <= Date.now()) return failure("Request expired");
        if (
            Buffer.byteLength(JSON.stringify({ action, args })) > 32768 ||
            Object.values(args).some(
                (v) => typeof v !== "string" || v.includes("\0") || Buffer.from(v).toString() !== v,
            )
        )
            return failure("Invalid device arguments");
        const keys = Object.keys(args).sort().join(",");
        if ((await readlink(root)) !== directory) return failure("Export has moved");
        if (action === "exec" || action === "exec_write") {
            const write = action === "exec_write";
            if (
                !share.development ||
                keys !== "access,command" ||
                args.access !== (write ? "write" : "read") ||
                (write && !share.writable) ||
                typeof args.command !== "string" ||
                !args.command ||
                args.command.length > 16384
            )
                return failure("Development command not permitted");
            // A fresh namespace per command also discards background children and private /tmp.
            const shell = guestChannels(write, true);
            shells.add(shell);
            try {
                const result = await shell.execute(target, {
                    cwd: "/device",
                    command: { name: "bash", arguments: { command: args.command } },
                    deadline,
                    timeoutMs: 20000,
                });
                if (typeof result.text !== "string" || typeof result.isError !== "boolean")
                    throw Error("Invalid Guest reply");
                const text = Buffer.from(result.text.replaceAll("\0", "�"));
                return {
                    text:
                        text.length > 32768
                            ? "[Output truncated]\n" + text.subarray(-32000).toString("utf8")
                            : text.toString("utf8"),
                    isError: result.isError,
                };
            } finally {
                shells.delete(shell);
                await shell.close();
            }
        }
        if (action === "upload" || action === "download") {
            if (
                !share.development ||
                !transfer ||
                !validPath(args.path) ||
                keys !== "path,workspacePath" ||
                (action === "download" && !share.writable)
            )
                return failure("Transfer not permitted");
            return transferFile(helper, action, args.path, transfer);
        }
        let command;
        if (action === "pwd" && keys === "") command = { name: "bash", arguments: { command: "pwd" } };
        else if (action === "bash" && keys === "command" && (args.command === "pwd" || args.command === "ls -la"))
            command = { name: "bash", arguments: { command: args.command } };
        else {
            if (!validPath(args.path) || !(await allowed(root, args.path)))
                return failure("Path outside device policy");
            if (action === "read" && keys === "path") command = { name: action, arguments: args };
            else if (!share.writable) return failure("Read-only device");
            else if (action === "write" && keys === "content,path" && typeof args.content === "string")
                command = { name: action, arguments: args };
            else if (
                action === "edit" &&
                keys === "newText,oldText,path" &&
                typeof args.oldText === "string" &&
                args.oldText &&
                typeof args.newText === "string"
            )
                command = { name: action, arguments: args };
            else return failure("Unsupported device operation");
        }
        const result = await channels.execute(target, { cwd: "/device", command, deadline, timeoutMs: 10_000 });
        if (typeof result.text !== "string" || typeof result.isError !== "boolean") throw Error("Invalid Guest reply");
        if (Buffer.byteLength(result.text) > 32768) return failure("Output exceeds 32 KiB");
        return { text: action === "pwd" ? result.text.trimEnd() : result.text, isError: result.isError };
    }

    async function close() {
        await Promise.all([channels, ...shells].map((c) => c.close()));
        await handle.close();
    }
    try {
        const identity = verifyExport();
        const probe = await run("pwd", {}, Date.now() + 10_000);
        if (probe.isError || probe.text !== "/device") throw Error("Device isolation unavailable");
        async function catalog() {
            if (!share.development) verifyExport();
            const skills = share.development ? await discover(helper) : [];
            const tools = ["node", ...["python3", "git"].filter((name) => existsSync("/usr/bin/" + name))];
            return { skills, tools };
        }
        return { identity, run, close, catalog };
    } catch (error) {
        await close();
        throw error;
    }
}
