import { spawn } from "node:child_process";
import { randomBytes, randomUUID } from "node:crypto";
import { once } from "node:events";
import { mkdir, mkdtemp, readFile, rm, stat, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import type { Message, ToolCall } from "@earendil-works/pi-ai";
import { fauxAssistantMessage as msg, fauxToolCall as call } from "@earendil-works/pi-ai/providers/faux";
import { getCurrentSystemPrompt } from "@earendil-works/pi-ai/utils/transcript";
import { expect, it } from "vitest";
import { devices } from "../../src/device-control.ts";
import { startDeviceGateway } from "../../src/device-gateway.ts";
import { deviceTools } from "../../src/device-tools.ts";
import { PlatformMailbox } from "../../src/platform-mailbox.ts";
import { openLab } from "./lab.ts";

const base = process.env.PMA_TEST_DATABASE_URL,
    guest = process.env.PMA_TEST_DEVICE_GUEST;
const check = it.skipIf(!base || !guest);
const poll = { timeout: 25_000 };
const round = (...calls: ToolCall[]) => msg(calls, { stopReason: "toolUse" });
const select = (...ids: string[]) => call("select_environments", { ids });
const read = (environment_id?: string) =>
    call("read", { path: "wave.csv", ...(environment_id ? { environment_id } : {}) });
const endpoint = (environment_id: string, path: string) => ({ environment_id, path });
const copy = (from: string, to: string, source: string, destination: string) =>
    call("transfer_file", { source: endpoint(from, source), destination: endpoint(to, destination) });

function results(messages: Message[]) {
    return messages
        .filter((m) => m.role === "toolResult")
        .map((m) => ({
            name: m.toolName,
            ok: !m.isError,
            text: m.content
                .map((c) => (c.type === "text" ? c.text : ""))
                .join("")
                .trim(),
        }));
}

async function twoDevices(clean: AsyncDisposableStack, separate = false) {
    const lab = await openLab(base!, undefined, true);
    clean.defer(lab.close);
    const { pool, grant, errors } = lab;
    const { sessionId } = grant;
    await lab.send("Compare two independent devices", undefined, true);
    const { workspaceId } = grant;
    const network = { routes: {} as Record<string, string>, secret: randomUUID() };
    async function host(gateway: string) {
        const server = await startDeviceGateway({
            pool,
            gateway,
            ...network,
            files: lab.files,
            onError: (e) => errors.push(e),
        });
        clean.defer(() => server.close());
        network.routes[gateway] = "http://127.0.0.1:" + server.port;
        return "ws://127.0.0.1:" + server.port + "/v1/device-link";
    }
    const primary = await host("alpha");
    const secondary = separate ? await host("beta") : primary;
    const action = (input: Record<string, unknown>) => devices(pool, network, grant, input);
    async function list() {
        const response = await action({ action: "list", sessionId });
        if (!("devices" in response)) throw Error("Device catalog unavailable");
        return response;
    }
    const root = await mkdtemp("/tmp/pma-dual-");
    clean.defer(() => rm(root, { recursive: true }));
    async function pair(name: string, url: string, data: string, mode: string) {
        const invitation = await action({ action: "pair", name });
        if (!("token" in invitation)) throw Error("Missing pairing invitation");
        const { id, token } = invitation;
        const dir = join(root, name),
            config = join(root, name + ".json");
        await mkdir(dir, { mode: 0o700 });
        await writeFile(join(dir, "wave.csv"), data);
        const status = async () => (await list()).devices.find((d) => d.id === id)?.status;
        const connect = async (pairing: boolean) => {
            const argv = pairing
                ? ["pair", "--url", url, "--id", id, "--directory", dir, "--development", "--writable"]
                : ["run"];
            const child = spawn(
                process.execPath,
                [
                    process.env.PMA_TEST_DEVICE_CLIENT ??
                        fileURLToPath(new URL("../../src/device-client.ts", import.meta.url)),
                    ...argv,
                    "--guest",
                    guest!,
                    "--config",
                    config,
                ],
                { stdio: ["pipe", "ignore", "inherit"], env: {} },
            );
            const exit = once(child, "exit");
            clean.defer(async () => {
                child.kill("SIGKILL");
                await exit;
            });
            child.stdin.on("error", () => child.kill());
            child.stdin.end(pairing ? token + "\n" : "");
            await expect.poll(status, poll).toBe("online");
            return async () => {
                child.kill("SIGTERM");
                await exit;
                await expect.poll(status, poll).toBe("offline");
            };
        };
        const stop = await connect(true);
        await action({ action: "grant", sessionId, id, mode, workspaceId, crossWorkspace: false, revision: null });
        return { id, dir, stop, reconnect: () => connect(false) };
    }
    const a = await pair("left", primary, "3,5,7", "full");
    const b = await pair("right", secondary, "40,50,60", separate ? "ask" : "full");
    const worker = () => lab.worker((jobs, lease) => [deviceTools(pool, network, jobs, lease, lab.transport)]);
    const state = async () =>
        (await pool.query("SELECT state FROM pma_platform.turns WHERE session_id=$1 ORDER BY created_at DESC LIMIT 1", [sessionId])).rows[0]?.state;
    const followup = () => new PlatformMailbox(pool).accept({ sessionId }, {
        source: "user", senderId: grant.userId, requestKey: randomUUID(), mode: "followUp", content: "New Turn",
    });
    return { a, b, worker, state, errors, action, list, followup };
}

check(
    "routes a batch to selected devices and rejects ambiguous, stale and unselected calls",
    async () => {
        const clean = new AsyncDisposableStack();
        try {
            const { a, b, worker, state, errors, followup } = await twoDevices(clean);
            const { faux } = worker();
            let replies: ReturnType<typeof results> = [];
            let stale = "", recovered = "", detached = "", nextTurn = "";
            const write = () => call("write", { path: "wrong.txt", content: "unrouted" });
            faux.setResponses([
                round(call("list_environments", {})),
                round(select(a.id, b.id)),
                round(read(a.id), read(b.id)),
                round(write()),
                round(select(a.id)),
                round(read(), call("bash", { command: "cat wave.csv" })),
                round(select(b.id), write()), // The entire mixed batch must be rejected.
                round(read()),
                round(select(randomUUID())), // A failed switch must leave the old selection intact.
                round(read()),
                async () => {
                    // A new link before the first beforeTool admission must not inherit the old target.
                    await a.stop();
                    await a.reconnect();
                    return round(write());
                },
                ({messages}) => {
                    stale = getCurrentSystemPrompt(messages);
                    return round(select(a.id));
                },
                ({messages}) => {
                    recovered = getCurrentSystemPrompt(messages);
                    return round(call("edit", { path: "wave.csv", oldText: "3,5,7", newText: "2,4,6" }));
                },
                round(select(a.id, b.id)),
                round(read(a.id), read(b.id)),
                round(select()),
                ({messages}) => {
                    detached = getCurrentSystemPrompt(messages);
                    return round(read(), read(b.id));
                },
                round(select(a.id)),
                ({ messages }) => {
                    replies = results(messages);
                    return msg("End");
                },
            ]);
            await expect.poll(state, poll).toBe("completed");
            expect(replies[0].text).toContain(a.id);
            expect(replies[0].text).toContain(b.id);
            expect(stale).toContain("unavailable");
            expect(recovered).toContain(a.id);
            expect(recovered).not.toContain(b.id);
            expect(detached).toContain('"selected":[]');
            const byName = (name: string) => replies.filter((r) => r.name === name);
            expect(byName("select_environments").map((x) => x.ok)).toEqual([
                true,
                true,
                false,
                false,
                true,
                true,
                true,
                true,
            ]);
            expect(byName("read").map((r) => (r.ok ? r.text : null))).toEqual([
                "3,5,7",
                "40,50,60",
                "3,5,7",
                "3,5,7",
                "3,5,7",
                "2,4,6",
                "40,50,60",
                null,
                null,
            ]);
            expect(byName("bash")[0]).toMatchObject({ ok: true, text: "3,5,7" });
            expect(byName("write").map((x) => x.ok)).toEqual([false, false, false]);
            for (const endpoint of [a, b])
                await expect(stat(join(endpoint.dir, "wrong.txt"))).rejects.toMatchObject({ code: "ENOENT" });
            expect(await readFile(join(b.dir, "wave.csv"), "utf8")).toBe("40,50,60");
            // The next Turn must not inherit the previous selection, even on a warm Worker.
            let next: ReturnType<typeof results> = [];
            faux.setResponses([
                ({messages}) => {
                    nextTurn = getCurrentSystemPrompt(messages);
                    return round(read(a.id));
                },
                ({ messages }) => { next = results(messages); return msg("End"); },
            ]);
            await followup();
            await expect.poll(state, poll).toBe("completed");
            expect(next.at(-1)).toMatchObject({ name: "read", ok: false });
            expect(nextTurn).toContain('"selected":["cloud"]');
            expect(errors).toEqual([]);
        } finally {
            await clean.disposeAsync();
        }
    },
    65000,
);

check(
    "copies between two devices and the cloud without exposing bytes or replacing either file",
    async () => {
        const clean = new AsyncDisposableStack();
        try {
            const { a, b, worker, state, errors } = await twoDevices(clean);
            const data = randomBytes(1024 * 1024 + 39);
            await writeFile(join(a.dir, "input.bin"), data);
            await writeFile(join(a.dir, "empty"), "");
            let replies: ReturnType<typeof results> = [];
            worker().faux.setResponses([
                round(select(a.id)),
                round(copy(a.id, b.id, "input.bin", "not-selected.bin")),
                round(select("cloud", a.id, b.id)),
                round(copy(a.id, b.id, "input.bin", "direct.bin")),
                round(copy(b.id, "cloud", "direct.bin", "work.bin")),
                round(copy("cloud", a.id, "work.bin", "round-trip.bin")),
                round(copy(a.id, b.id, "input.bin", "wave.csv")),
                round(copy(a.id, b.id, "empty", "empty.bin")),
                ({ messages }) => {
                    replies = results(messages);
                    return msg("End");
                },
            ]);
            await expect.poll(state, poll).toBe("completed");
            expect(replies.filter((r) => r.name === "transfer_file").map((x) => x.ok)).toEqual([
                false,
                true,
                true,
                true,
                false,
                true,
            ]);
            expect((await stat(join(b.dir,"empty.bin"))).size).toBe(0);
            expect(replies.map((x) => x.text).join("").length).toBeLessThan(8000);
            await expect(stat(join(b.dir, "not-selected.bin"))).rejects.toMatchObject({ code: "ENOENT" });
            expect((await readFile(join(b.dir, "direct.bin"))).equals(data)).toBe(true);
            expect((await readFile(join(a.dir, "round-trip.bin"))).equals(data)).toBe(true);
            expect(await readFile(join(b.dir, "wave.csv"), "utf8")).toBe("40,50,60");
            expect(errors).toEqual([]);
        } finally {
            await clean.disposeAsync();
        }
    },
    65000,
);

check(
    "requires destination approval across gateways and recovers the original selection on handoff",
    async () => {
        const clean = new AsyncDisposableStack();
        try {
            const { a, b, worker, state, errors, list, action } = await twoDevices(clean, true);
            const first = worker();
            first.faux.setResponses([round(select(a.id, b.id)), round(copy(a.id, b.id, "wave.csv", "copied.csv"))]);
            const pending = async () => (await list()).approvals[0];
            await expect.poll(pending, poll).toMatchObject({ action: "copy" });
            const request = await pending();
            expect(request.summary).toContain("copied.csv");
            await expect(stat(join(b.dir, "copied.csv"))).rejects.toMatchObject({ code: "ENOENT" });
            await expect.poll(() => first.worker.reclaimableSlots, poll).toBe(1);
            expect(await first.worker.stop(3000)).toBe(true);
            await expect.poll(state, poll).toBe("sleeping");
            const decision = { action: "decide", id: request.id, allow: true };
            await action(decision);
            await expect(action(decision)).rejects.toMatchObject({ status: 409 });
            let replies: ReturnType<typeof results> = [];
            worker().faux.setResponses([
                round(read(a.id), read(b.id)),
                ({ messages }) => {
                    replies = results(messages);
                    return msg("End");
                },
            ]);
            await expect.poll(state, poll).toBe("completed");
            expect(replies.find((r) => r.name === "transfer_file")?.ok).toBe(true);
            expect(replies.filter((r) => r.name === "read").map((r) => r.text)).toEqual(["3,5,7", "40,50,60"]);
            expect(await readFile(join(b.dir, "copied.csv"), "utf8")).toBe("3,5,7");
            expect(errors).toEqual([]);
        } finally {
            await clean.disposeAsync();
        }
    },
    75000,
);

check(
    "invalidates a pending copy when the destination reconnects without sending to its replacement",
    async () => {
        const clean = new AsyncDisposableStack();
        try {
            const { a, b, worker, state, errors, list, action } = await twoDevices(clean, true);
            let replies: ReturnType<typeof results> = [];
            worker().faux.setResponses([
                round(select(a.id, b.id)),
                round(copy(a.id, b.id, "wave.csv", "stale.csv")),
                ({ messages }) => {
                    replies = results(messages);
                    return msg("End");
                },
            ]);
            const pending = async () => (await list()).approvals[0];
            await expect.poll(pending, poll).toMatchObject({ action: "copy" });
            const { id } = await pending();
            await b.stop();
            await b.reconnect();
            await expect.poll(state, poll).toBe("completed");
            await expect(action({ action: "decide", id, allow: true })).rejects.toMatchObject({ status: 404 });
            expect(replies.find((r) => r.name === "transfer_file")?.ok).toBe(false);
            await expect(stat(join(b.dir, "stale.csv"))).rejects.toMatchObject({ code: "ENOENT" });
            expect(errors).toEqual([]);
        } finally {
            await clean.disposeAsync();
        }
    },
    60000,
);
