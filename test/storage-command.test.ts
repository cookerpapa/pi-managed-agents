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

it.skipIf(!process.env.PMA_TEST_DATABASE_URL)("installs SQL explicitly and verifies the contract without locking business tables", async () => {
    const { Pool } = await import("pg");
    const { checkPostgres } = await import("../src/postgres.ts");
    const url = new URL(process.env.PMA_TEST_DATABASE_URL!);
    const admin = new Pool({ connectionString: url.href });
    const db = "pma_install_" + randomUUID().replaceAll("-", "");
    await admin.query("CREATE DATABASE " + db);
    url.pathname = "/" + db;
    const pool = new Pool({ connectionString: url.href, statement_timeout: 2000 });
    const command = (role: string) => promisify(execFile)(process.execPath, ["src/main.ts", role], {
        env: { PMA_DATABASE_URL: url.href }, timeout: 10000,
    });
    try {
        await expect(command("history-gc")).rejects.toThrow("Database contract mismatch");
        expect((await pool.query("SELECT to_regnamespace('pma_platform') AS ns")).rows[0].ns).toBeNull();
        await command("migrate");
        await command("migrate");
        const lock = await pool.connect();
        try {
            await lock.query("BEGIN");
            await lock.query("LOCK pma_platform.devices IN ACCESS EXCLUSIVE MODE");
            await lock.query("SELECT pg_advisory_xact_lock(795281,1)");
            await checkPostgres(pool);
            await command("history-gc");
        } finally {
            await lock.query("ROLLBACK");
            lock.release();
        }
        await pool.query("CREATE OR REPLACE FUNCTION pma_platform.runtime_contract() RETURNS integer LANGUAGE sql AS $$ SELECT -1 $$");
        await expect(command("scheduler")).rejects.toThrow("Database contract mismatch");
    } finally {
        await pool.end();
        await admin.query("DROP DATABASE " + db);
        await admin.end();
    }
}, 30000);
