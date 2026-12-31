import { execFile } from "node:child_process";
import { randomUUID } from "node:crypto";
import { constants, lstat, mkdir, open, readFile, realpath, rm, stat, statfs, unlink } from "node:fs/promises";
import { join, resolve, sep } from "node:path";
import { promisify } from "node:util";
import { uuid } from "./control-error.ts";
import { fileLock } from "./file-lock.ts";

const execute = promisify(execFile);
export type Volume = { workspaceId: string; receipt: string; path: string; skills?: string };
export type StorageOptions = { root: string; poolId: string; ceph?: { filesystem: string; group: string } };
type Deletion = { workspaceId: string } & (
    { backend: string; allocation: string; instance: string } | { receipt: string }
);

async function createMarker(path: string, identity: string) {
    const file = await open(path, "wx", 0o600);
    try {
        await file.writeFile(identity);
        await file.sync();
    } finally {
        await file.close();
    }
}

async function syncDirectory(path: string) {
    const handle = await open(path, "r");
    try {
        await handle.sync();
    } finally {
        await handle.close();
    }
}

/** Only the data subdirectory is ever exposed to a VM. The parent is infrastructure-owned. */
export class WorkspaceStorage {
    readonly poolId: string;
    private readonly root: string;
    private readonly ceph: StorageOptions["ceph"];

    constructor(options: StorageOptions) {
        this.root = resolve(options.root);
        this.poolId = uuid(options.poolId);
        this.ceph = options.ceph;
        if (
            this.root === "/" ||
            !options.root.startsWith("/") ||
            (this.ceph &&
                ![this.ceph.filesystem, this.ceph.group].every((s) => /^[a-zA-Z0-9_][\w.-]*$/.test(s)))
        )
            throw Error("Invalid workspace storage configuration");
    }

    private async checkRoot() {
        if (
            (await realpath(this.root)) !== this.root ||
            (this.ceph && (await statfs(this.root)).type !== 0x00c36400)
        )
            throw Error("Wrong workspace mount");
    }

    /** Explicit operator action. Never initialize a pool as a side effect of opening a volume. */
    async initialize() {
        await this.checkRoot();
        await createMarker(join(this.root, ".pma-pool"), this.poolId);
        await syncDirectory(this.root);
    }

    async check() {
        await this.checkRoot();
        if ((await readFile(join(this.root, ".pma-pool"), "utf8")) !== this.poolId)
            throw Error("Wrong workspace storage pool");
    }

    // One stable inode per workspace across all managers, even after its volume is gone.
    async lock(workspaceId: string) {
        await this.check();
        return fileLock(join(this.root, ".pma-lock-" + uuid(workspaceId)));
    }

    private async subvolume(action: "create" | "getpath" | "rm", id: string) {
        const { filesystem, group } = this.ceph!;
        const args = ["fs", "subvolume", action, filesystem, id, "--group_name", group];
        if (action === "create")
            args.push(
                "--namespace-isolated",
                "--mode",
                "0711",
                "--uid",
                String(process.getuid!()),
                "--gid",
                String(process.getgid!()),
            );
        return (await execute("ceph", args, { timeout: 30_000, maxBuffer: 8192 })).stdout.trim();
    }

    private async location(id: string) {
        const path = this.ceph ? join(this.root, await this.subvolume("getpath", id)) : join(this.root, id);
        if (!path.startsWith(this.root + sep) || (this.ceph && !path.split(sep).includes(id)))
            throw Error("Unexpected workspace location");
        return path;
    }

    async userSkills(tenantId: string, userId: string, create = true): Promise<string | undefined> {
        await this.check();
        let folder = this.root;
        for (const part of [".pma-skills", uuid(tenantId), uuid(userId), "data"]) {
            folder = join(folder, part);
            if (create)
                await mkdir(folder, { mode: 0o700 }).catch((e) => {
                    if (e.code !== "EEXIST") throw e;
                });
            try {
                if ((await realpath(folder)) !== folder || !(await stat(folder)).isDirectory())
                    throw Error("Unexpected personal skill directory");
            } catch (e) {
                if (!create && (e as NodeJS.ErrnoException).code === "ENOENT") return;
                throw e;
            }
        }
        return folder;
    }

    async volume(workspaceId: string, expected: string | null): Promise<Volume> {
        const id = uuid(workspaceId);
        await this.check();
        if (!this.ceph || expected) return this.openVolume(id, await this.location(id), expected);

        const prepared = await this.preparedVolume(id);
        if (prepared) return prepared;
        // A timed-out CLI or dead manager can leave a create running on the cluster.
        const intent = join(this.root, ".pma-creating-" + id);
        await createMarker(intent, JSON.stringify([this.poolId, this.ceph.filesystem, this.ceph.group, id]));
        await syncDirectory(this.root);
        await this.subvolume("create", id);
        const volume = await this.openVolume(id, await this.location(id), null);
        await unlink(intent);
        await syncDirectory(this.root);
        return volume;
    }

    private async openVolume(id: string, base: string, expected: string | null): Promise<Volume> {
        if (!expected && !this.ceph) await mkdir(base, { recursive: true, mode: 0o700 });
        if ((await realpath(base)) !== base) throw Error("Workspace parent changed");
        const marker = join(base, ".pma-volume");
        const path = join(base, "data");
        if (!expected) await mkdir(path, { recursive: true, mode: 0o700 });
        if ((await realpath(path)) !== path) throw Error("Workspace data directory changed");
        const directory = await stat(path, { bigint: true });
        if (!directory.isDirectory()) throw Error("Invalid workspace data directory");
        if (!expected) {
            // Recover a prepared volume even when the first PG confirmation was lost.
            try {
                await createMarker(marker, [id, randomUUID(), directory.ino].join("/"));
            } catch (e) {
                if ((e as NodeJS.ErrnoException).code !== "EEXIST") throw e;
            }
            await syncDirectory(base);
            if (!this.ceph) await syncDirectory(this.root);
        }
        if ((await realpath(marker)) !== marker) throw Error("Invalid volume identity file");
        const [owner, receipt, inode, extra] = (await readFile(marker, "utf8")).split("/");
        if (
            owner !== id ||
            extra !== undefined ||
            inode !== String(directory.ino) ||
            uuid(receipt) !== receipt ||
            (expected && expected !== receipt)
        )
            throw Error("Workspace volume identity mismatch");
        return { workspaceId: id, receipt, path };
    }

    // A private sibling of every volume survives both directory and subvolume deletion.
    // One name per resource makes a conflicting identity a hard failure, never a cache miss.
    async deletion(target: Deletion) {
        await this.check();
        const workspace = uuid(target.workspaceId);
        const key = "allocation" in target ? "allocation-" + uuid(target.allocation) : "volume-" + workspace;
        const path = join(this.root, ".pma-deleted-" + key);
        const value = JSON.stringify([
            this.poolId, this.ceph?.filesystem, this.ceph?.group, workspace,
            ...("allocation" in target
                ? ["allocation", target.backend, target.allocation, target.instance]
                : ["volume", uuid(target.receipt)]),
        ]);
        const file = await open(path, constants.O_RDONLY | constants.O_NOFOLLOW | constants.O_NONBLOCK)
            .catch((error: NodeJS.ErrnoException) => {
                if (error.code !== "ENOENT") throw error;
            });
        if (file) {
            try {
                const meta = await file.stat();
                if (!meta.isFile() || meta.nlink !== 1 || meta.uid !== process.getuid!() || meta.mode & 0o077 ||
                    meta.size !== Buffer.byteLength(value) || await file.readFile("utf8") !== value)
                    throw Error("Invalid deletion evidence");
                // A previous writer might have failed during sync.
                await file.sync();
                await syncDirectory(this.root);
            } finally {
                await file.close();
            }
        }
        return {
            confirmed: Boolean(file),
            record: async () => {
                await this.check();
                await createMarker(path, value);
                await syncDirectory(this.root);
            },
            forget: async () => {
                await this.check();
                await unlink(path);
                await syncDirectory(this.root);
            },
        };
    }

    // Only a reservation without a PG receipt may never have reached initialization.
    async preparedReceipt(workspaceId: string) {
        await this.check();
        return (await this.preparedVolume(uuid(workspaceId)))?.receipt ?? null;
    }

    private async preparedVolume(id: string) {
        const intent = await lstat(join(this.root, ".pma-creating-" + id)).catch((e: NodeJS.ErrnoException) => {
            if (e.code !== "ENOENT") throw e;
        });
        if (intent) throw Error("Unconfirmed workspace creation");
        const evidence = await lstat(join(this.root, ".pma-deleted-volume-" + id)).catch((e: NodeJS.ErrnoException) => {
            if (e.code !== "ENOENT") throw e;
        });
        if (evidence) throw Error("Missing original volume receipt");
        let base: string;
        try {
            base = await this.location(id);
            if (!this.ceph) await lstat(base);
        } catch (e) {
            const error = e as NodeJS.ErrnoException & { stderr?: string };
            if (!this.ceph && error.code === "ENOENT") return null;
            if (this.ceph && error.stderr?.includes("Error ENOENT: subvolume '" + id + "'")) return null;
            throw e;
        }
        if ((await realpath(base)) !== base) throw Error("Unexpected volume");
        const contents = await readFile(join(base, ".pma-volume"), "utf8");
        const receipt = uuid(contents.split("/")[1]);
        return this.openVolume(id, base, receipt);
    }

    async destroy(workspaceId: string, receipt: string | null) {
        receipt ??= await this.preparedReceipt(workspaceId);
        if (!receipt) return;
        const volume = await this.volume(workspaceId, receipt);
        if (this.ceph) await this.subvolume("rm", volume.workspaceId);
        else {
            await rm(join(this.root, volume.workspaceId), { recursive: true });
            await syncDirectory(this.root);
        }
    }
}
