import { mkdtemp, rm, symlink, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { expect, it } from "vitest";
import { openProbe } from "./probe.ts";

const guest = process.env.PMA_TEST_DEVICE_GUEST;
it.skipIf(!guest)("serves only pwd and a read-only snapshot through the isolated Debian Guest", async () => {
    const root = await mkdtemp(join(tmpdir(), "device-probe-"));
    const report = join(root, "fixture");
    try {
        await writeFile(report, "test 设备\n");
        const probe = await openProbe(report, guest!);
        try {
            await writeFile(report, "changed");
            const end = Date.now() + 5000;
            await expect(probe.run("pwd", end)).resolves.toEqual({ text: "/device", isError: false });
            await expect(probe.run("read", end)).resolves.toEqual({ text: "test 设备\n", isError: false });
            await expect(probe.run("bash" as "pwd", end)).rejects.toThrow("Unknown device operation");
            await expect(probe.run("read", 0)).resolves.toMatchObject({ isError: true });
        } finally {
            await probe.close();
        }
        await expect(probe.run("read", Date.now() + 5000)).rejects.toThrow();
        const link = join(root, "link");
        await symlink(report, link);
        await expect(openProbe(link, guest!)).rejects.toThrow();
        await expect(openProbe(root, guest!)).rejects.toThrow();
        await writeFile(report, "x".repeat(16385));
        await expect(openProbe(report, guest!)).rejects.toThrow();
        await writeFile(report, Buffer.from([255]));
        await expect(openProbe(report, guest!)).rejects.toThrow();
    } finally {
        await rm(root, { recursive: true, force: true });
    }
}, 15000);
