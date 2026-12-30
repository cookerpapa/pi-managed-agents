import { expect, it } from "vitest";
import { randomUUID } from "node:crypto";
import { mkdir, mkdtemp, readdir, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { boxliteProvider } from "../src/boxlite.ts";
import { runGuest, verifyMount } from "../src/sandbox-provider.ts";
import { WorkspaceStorage } from "../src/workspace-storage.ts";

const image = process.env.PMA_TEST_BOXLITE_IMAGE;
it.skipIf(!image)("reuses one Guest across callers, serializes edits and never repeats an interrupted command", async () => {
    const root = await mkdtemp(join(process.env.PMA_TEST_VOLUME_PARENT ?? tmpdir(), "guest-"));
    const storage = new WorkspaceStorage({ root, poolId: randomUUID() });
    await storage.initialize();
    const volume = await storage.volume(randomUUID(), null);
    volume.skills = await storage.userSkills(randomUUID(), randomUUID());
    const provider = await boxliteProvider({ home: join(root, "runtime"), image: image! });
    const allocation = randomUUID();
    try {
        const target = { allocation, instance: await provider.create(allocation, volume) };
        try {
            const wrong = await storage.volume(randomUUID(), null);
            await expect(verifyMount(provider, target, { ...volume, path: wrong.path })).rejects.toThrow();
            await expect(verifyMount(provider, target, { ...volume, skills: wrong.path })).rejects.toThrow();
            await verifyMount(provider, target, volume);
            expect(await readdir(volume.path)).toEqual([]);
            expect(await readdir(volume.skills!)).toEqual([]);
            const tool = (name: string, args: Record<string, unknown>, cwd = "/workspace") =>
                runGuest(provider, target, cwd, { name, arguments: args }, Date.now() + 10000);
            const bash = (command: string, cwd?: string) => tool("bash", { command }, cwd);
            const edit = (path: string, oldText: string, newText: string, cwd?: string) =>
                tool("edit", { path, oldText, newText }, cwd);
            await mkdir(join(volume.path, "other"));
            const identity = 'echo "$PPID $PWD"';
            const [a, b] = await Promise.all([bash(identity), bash(identity, "/workspace/other")]);
            const pid = a.text.split(" ")[0];
            expect(pid).toMatch(/^[1-9]\d*$/);
            expect(a.text).toBe(pid + " /workspace\n");
            expect(b.text).toBe(pid + " /workspace/other\n");
            expect((await bash("ln -s code alias")).isError).toBe(false);
            for (let i = 0; i < 8; ++i) {
                expect((await tool("write", { path: "code", content: "left 右" })).isError).toBe(false);
                const edits = await Promise.all([
                    edit("code", "left", "LEFT"),
                    edit(i % 2 ? "../alias" : "../code", "右", "RIGHT", "/workspace/other"),
                ]);
                expect(edits.every(r => !r.isError)).toBe(true);
                expect((await tool("read", { path: "code" })).text).toBe("LEFT RIGHT");
            }
            const conflict = await Promise.all([edit("code", "LEFT", "A"), edit("alias", "LEFT", "B")]);
            expect(conflict.filter(r => r.isError)).toHaveLength(1);
            await verifyMount(provider, target, volume);
            expect((await bash(identity)).text).toBe(a.text);

            // Stop the reader, then resume it from the child. A separate VM process
            // would still be able to read the mounts during this outage.
            const stopped = bash('kill -STOP "$PPID"; touch paused; sleep 3; kill -CONT "$PPID"');
            await expect.poll(() => readdir(volume.path)).toContain("paused");
            await expect(verifyMount(provider, target, volume)).rejects.toThrow();
            expect((await stopped).isError).toBe(false);
            await verifyMount(provider, target, volume);
            expect((await bash(identity)).text).toBe(a.text);

            // Kill only this disposable VM's tool process, after the append and before the reply.
            const crash = 'read -r parent < "/proc/$PPID/comm"; test "$parent" = pma-guest || exit 9; printf x >> counter; kill -KILL "$PPID"';
            await expect(bash(crash)).rejects.toThrow("Guest response unavailable");
            await verifyMount(provider, target, volume);
            expect((await tool("read", { path: "counter" })).text).toBe("x");
            expect((await bash(identity)).text).not.toBe(a.text);
        } finally {
            await provider.destroy(target);
        }
    } finally {
        await provider.close();
        await rm(root, { recursive: true, force: true });
    }
}, 30000);
