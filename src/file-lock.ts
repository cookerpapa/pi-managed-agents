import { spawn } from "node:child_process";
import { once } from "node:events";
import { constants, promises as fs } from "node:fs";

// flock(1) locks the open description shared with this process and the final file helper.
export async function fileLock(path: string) {
    const fd = await fs.open(
        path,
        constants.O_RDWR | constants.O_CREAT | constants.O_NOFOLLOW | constants.O_NONBLOCK,
        0o600,
    );
    try {
        const meta = await fd.stat();
        if (!meta.isFile() || meta.nlink !== 1 || meta.uid !== process.getuid!() || meta.mode & 0o077)
            throw Error("Invalid workspace lock file");
        const child = spawn("/usr/bin/flock", ["-n", "-E", "75", "3"], {
            stdio: ["ignore", "ignore", "ignore", fd.fd],
            env: {},
        });
        const [code] = await once(child, "close");
        if (code === 0) return fd;
        if (code !== 75) throw Error("Cannot check workspace file lock");
    } catch (error) {
        await fd.close();
        throw error;
    }
    await fd.close();
}
