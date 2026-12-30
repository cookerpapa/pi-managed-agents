import { expect, it } from "vitest";
import { PassThrough } from "node:stream";
import { GuestChannels } from "../src/guest-channel.ts";
import type { GuestRequest } from "../src/sandbox-provider.ts";

const vm = { allocation: "allocation", instance: "vm1" };
function command(path: string, budget = 4000): GuestRequest {
    return { command: { name: "read", arguments: { path } }, cwd: "/workspace",
        deadline: Date.now() + budget, timeoutMs: budget };
}

function reply(id: number, data: object) {
    const json = Buffer.from(JSON.stringify(data));
    const header = Buffer.alloc(13);
    header.writeUInt32BE(json.length + 9);
    header[4] = 2;
    header.writeUInt32BE(id, 5);
    header.writeUInt32BE(json.length, 9);
    return Buffer.concat([header, json]).toString("base64") + "\n";
}

function mock(hello = true, stall?: Promise<void>) {
    const checks: { id: number; name: string }[] = [];
    const calls: Array<{ id: number; path: string }> = [];
    const streams: PassThrough[] = [];
    const closed: number[] = [];
    const guests = new GuestChannels(async (_, args) => {
        const output = new PassThrough();
        output.setEncoding("utf8");
        const index = streams.push(output);
        output.write(Buffer.from("PI-ENV " + args[2] + "\n").toString("base64") + "\n");
        return {
            output,
            async write(data) {
                if (data[4] !== 1) return;
                const id = data.readUInt32BE(5);
                const json = JSON.parse(data.subarray(13).toString());
                if (json.op === "hello") {
                    output.write(reply(id, { protocol: 1, features: hello ? ["pma.tool.v1", "pma.mount.v1"] : ["pma.tool.v1"] }));
                } else if (json.op === "pma.mount") {
                    checks.push({ id, name: json.name });
                } else {
                    calls.push({ id, path: json.command.arguments.path });
                    if (stall && calls.length === 1) await stall;
                }
            },
            async close() {
                output.end();
                closed.push(index);
            },
        };
    });
    return { calls, streams, guests, closed, checks };
}

it("uses the tool channel for fresh mount checks and ignores a late answer", async () => {
    const { guests, checks, streams, calls } = mock();
    const probe = (name: string) => guests.checkMount(vm, { name, skills: true });
    try {
        const late = probe("first");
        await expect(late).rejects.toThrow();
        const valid = probe("second");
        await expect.poll(() => checks.length).toBe(2);
        expect(streams).toHaveLength(1);
        expect(checks.map(x => x.name)).toEqual(["first", "second"]);
        const proof = { workspace: "current", skills: "user" };
        streams[0].write(reply(checks[0].id, { ...proof, workspace: "late" }) + reply(checks[1].id, proof));
        await expect(valid).resolves.toEqual(proof);
        const bad = probe("third");
        await expect.poll(() => checks.length).toBe(3);
        streams[0].write(reply(checks[2].id, { workspace: true }));
        await expect(bad).rejects.toThrow("Invalid Guest mount");
        expect(calls).toEqual([]);
        const tool = guests.execute(vm, command("code"));
        await expect.poll(() => calls.length).toBe(1);
        expect(streams).toHaveLength(1);
        streams[0].write(reply(calls[0].id, { text: "ok" }));
        await expect(tool).resolves.toEqual({ text: "ok" });
    } finally {
        await guests.close();
    }
});

it("pins concurrent tools to a single allocation, handles fragmented, out-of-order responses and retires it", async () => {
    const { calls, streams, guests, closed } = mock();
    try {
        const a = guests.execute(vm, command("a"));
        const b = guests.execute(vm, command("b"));
        await expect.poll(() => calls.length).toBe(2);
        expect(streams).toHaveLength(1);
        await expect(guests.execute({ ...vm, instance: "vm2" }, command("bad"))).rejects.toThrow("instance");
        const packets = [...calls].reverse().map(r => reply(r.id, { text: r.path, isError: false })).join("");
        streams[0].write(packets.slice(0, 5));
        streams[0].write(packets.slice(5));
        expect(await Promise.all([a, b])).toEqual([{ text: "a", isError: false }, { text: "b", isError: false }]);
        await guests.detach({ ...vm, instance: "other" });
        expect(closed).toHaveLength(0);
        await guests.detach(vm);
        expect(closed).toEqual([1]);
    } finally {
        await guests.close();
    }
    await expect(guests.execute(vm, command("late"))).rejects.toThrow("closed");
});

it("drops damaged replies and opens a new process only for a new call", async () => {
    const { calls, streams, guests } = mock();
    try {
        const first = guests.execute(vm, command("first"));
        await expect.poll(() => calls.length).toBe(1);
        const lost = expect(first).rejects.toThrow("unavailable");
        streams[0].write("!".repeat(16385));
        await lost;
        expect(streams).toHaveLength(1);
        const next = guests.execute(vm, command("other"));
        await expect.poll(() => calls.length).toBe(2);
        expect(calls.map(x => x.path)).toEqual(["first", "other"]);
        streams[1].write(reply(calls[1].id, { text: "ok", isError: false }));
        await expect(next).resolves.toMatchObject({ text: "ok" });
    } finally {
        await guests.close();
    }
});

it("refuses expired commands and incompatible guests before sending user data", async () => {
    const { calls, streams, guests } = mock(false);
    try {
        await expect(guests.execute(vm, command("late", -1))).resolves.toMatchObject({ isError: true });
        expect(streams).toHaveLength(0);
        await expect(guests.execute(vm, command("no protocol"))).rejects.toThrow("unavailable");
        await expect(guests.checkMount(vm, { name: "check", skills: true })).rejects.toThrow("Incompatible");
        expect(calls).toEqual([]);
    } finally {
        await guests.close();
    }
});

it("does not deliver a command that expired while waiting for an earlier write", async () => {
    let release!: () => void;
    const { guests, calls, streams } = mock(true, new Promise<void>(resolve => { release = resolve; }));
    try {
        const slow = guests.execute(vm, command("slow", 6000));
        await expect.poll(() => calls.length).toBe(1);
        const waiting = command("delayed", 500);
        const expired = expect(guests.execute(vm, waiting)).rejects.toThrow("unavailable");
        await new Promise(resolve => setTimeout(resolve, 650));
        release();
        streams[0].write(reply(calls[0].id, { text: "done", isError: false }));
        await expect(slow).resolves.toMatchObject({ text: "done" });
        await expired;
        expect(calls.map(c => c.path)).toEqual(["slow"]);
    } finally {
        release();
        await guests.close();
    }
});
