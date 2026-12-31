import { execFile } from "node:child_process";
import { randomUUID } from "node:crypto";
import { mkdtemp, readFile, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { promisify } from "node:util";
import { expect, it } from "vitest";

it("initializes only the selected storage pool without service configuration", async () => {
    const root = await mkdtemp(join(tmpdir(), "pma-storage-command-"));
    const id = randomUUID();
    const init = (poolId: string) => promisify(execFile)(process.execPath, ["src/main.ts", "init-storage"], {
        env: { PMA_STORAGE_TYPE: "directory", PMA_STORAGE_ROOT: root, PMA_STORAGE_POOL_ID: poolId },
    });
    try {
        await init(id);
        await expect(init(randomUUID())).rejects.toThrow();
        expect(await readFile(join(root, ".pma-pool"), "utf8")).toBe(id);
        await expect(promisify(execFile)(process.execPath, ["src/main.ts", "worker"], { env: {} }))
            .rejects.toThrow("PMA_DATABASE_URL");
    } finally {
        await rm(root, { recursive: true });
    }
});
