import { spawn } from "node:child_process";
import { randomUUID } from "node:crypto";
import { once } from "node:events";
import { mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import { fauxAssistantMessage as msg, fauxToolCall as call } from "@earendil-works/pi-ai/providers/faux";
import type { Message } from "@earendil-works/pi-ai";
import { createModels, hasApi } from "@earendil-works/pi-ai/models";
import { openaiProvider } from "@earendil-works/pi-ai/providers/openai";
import { openaiDefaults } from "../../src/agent-settings.ts";
import { expect, it, vi } from "vitest";
import { deviceTrial } from "./extension.ts";
import { SessionLeaseLost } from "../../src/session-leases.ts";
import { openLab } from "./lab.ts";

const base = process.env.PMA_TEST_DATABASE_URL;
const guest = process.env.PMA_TEST_DEVICE_GUEST;
const vm = !!process.env.PMA_TEST_BOXLITE_IMAGE;
const poll = { timeout: 15000 };
const tools = { stopReason: "toolUse" as const };

function output(messages: Message[], name: string) {
    return messages.filter(m => m.role === "toolResult")
        .filter(m => m.toolName === name && !m.isError)
        .map(m => m.content.map(c => c.type === "text" ? c.text : "").join(""));
}

async function connect(trial: Awaited<ReturnType<typeof deviceTrial>>, clean: AsyncDisposableStack) {
    const root = await mkdtemp(join(tmpdir(), "device-report-"));
    clean.defer(() => rm(root, { recursive: true }));
    const report = join(root, "report.txt");
    const marker = randomUUID().slice(0, 12);
    await writeFile(report, marker);
    const ticket = trial.link.invite();
    const child = spawn(process.execPath, [fileURLToPath(new URL("./client.ts", import.meta.url)), report, guest!],
        { stdio: ["pipe", "ignore", "inherit"], env: {} });
    const exited = once(child, "exit");
    clean.defer(async () => {
        child.kill("SIGKILL");
        await exited;
    });
    child.stdin.on("error", () => child.kill());
    child.stdin.end(JSON.stringify(ticket));
    await expect.poll(() => !!trial.link.current, poll).toBe(true);
    return { child, marker, send: vi.spyOn(trial.link.current!, "send") };
}

it.skipIf(!base || !guest).each(["drain", "expiry"])("preserves Debian results and the cloud workspace through %s", async mode => {
    const clean = new AsyncDisposableStack();
    try {
        const lab = await openLab(base!);
        clean.defer(lab.close);
        const { pool, grant, errors } = lab;
        const trial = await deviceTrial(pool, grant, e => errors.push(e));
        clean.defer(trial.close);
        const { link } = trial;
        const { child, send, marker } = await connect(trial, clean);
        const completed = async () =>
            (await pool.query("SELECT FROM pma_platform.turns WHERE state='completed'")).rowCount;
        const first = lab.worker(trial.extensions);
        const inspect = (action: string) => call("device_inspect", { deviceId: link.deviceId, action });
        let discovery = "", paths: Message[] = [], resumed: Message[] = [];
        first.faux.setResponses([
            msg(call("list_environments", {}), tools),
            ({ messages }) => {
                discovery = output(messages, "list_environments")[0];
                return msg([inspect("pwd"), ...(vm ? [call("bash", { command: "pwd" })] : [])], tools);
            },
            ({ messages }) => {
                paths = messages;
                // Hold only the disposable device process. The Worker can park with a real request in flight.
                child.kill("SIGSTOP");
                return msg(inspect("read"), tools);
            },
        ]);
        await lab.send("List environments, verify working directories, then read the Debian report");
        await expect.poll(() => send.mock.calls.map(args => args[1]), poll).toEqual(["pwd", "read"]);
        expect(discovery).toContain(grant.workspaceId);
        expect(discovery).toContain(link.deviceId);
        expect(output(paths, "device_inspect")).toEqual(["/device"]);
        if (vm) expect(output(paths, "bash")[0]).toMatch(/^\/workspace\n/);
        await expect.poll(() => first.worker.reclaimableSlots, poll).toBe(1);
        if (mode === "expiry") {
            // Lose authority with a device read in flight. A stale park must not release a fresh lease.
            expect((await pool.query("UPDATE pma_platform.turns SET lease_until=clock_timestamp() WHERE state='running'"))
                .rowCount).toBe(1);
        }
        expect(await first.worker.stop(3000)).toBe(true);
        const state = async () => (await pool.query("SELECT state FROM pma_platform.turns")).rows[0].state;
        if (mode === "drain") await expect.poll(state, poll).toBe("sleeping");
        if (mode === "drain") child.kill("SIGCONT");
        if (mode === "drain" || process.env.PMA_TEST_KAFKA_BROKERS)
            await expect.poll(state, poll).toBe("queued");
        const second = lab.worker(trial.extensions);
        second.faux.setResponses([
            ...(vm ? [msg(call("bash", { command: "pwd" }), tools)] : []),
            ({ messages }) => {
                resumed = messages;
                return msg("Done");
            },
        ]);
        if (mode === "expiry") {
            await expect.poll(() => second.worker.reclaimableSlots, poll).toBe(1);
            expect((await pool.query("SELECT epoch FROM pma_platform.session_fencing")).rows[0].epoch).toBe("2");
            child.kill("SIGCONT");
        }
        await expect.poll(completed, poll).toBe(1);
        expect(output(resumed, "device_inspect")).toEqual(["/device", marker]);
        if (vm) {
            const directories = output(resumed, "bash").map(text => text.split("\n")[0]);
            expect(directories).toEqual(["/workspace", "/workspace"]);
        }
        expect((await pool.query("SELECT workspace_id FROM pma_platform.sessions")).rows[0].workspace_id)
            .toBe(grant.workspaceId);

        // Even another Session owned by the same member in the same workspace cannot use the grant.
        let denied: Message[] = [];
        second.faux.setResponses([
            msg([call("list_environments", {}), inspect("read")], tools),
            ({ messages }) => {
                denied = messages;
                return msg("Denied");
            },
        ]);
        await lab.send("Try the other Session's device", randomUUID());
        await expect.poll(completed, poll).toBe(2);
        const refused = denied.filter(m => m.role === "toolResult");
        expect(refused.map(m => m.isError)).toEqual([true, true]);
        expect(JSON.stringify(refused)).not.toContain(marker);
        expect(send).toHaveBeenCalledTimes(2);
        // In direct storage the old Worker can report its rejected final write.
        if (mode === "expiry" && !process.env.PMA_TEST_KAFKA_BROKERS && errors.length)
            expect(errors).toEqual([new SessionLeaseLost(grant.sessionId)]);
        else expect(errors).toEqual([]);
    } finally {
        await clean.disposeAsync();
    }
}, 90_000);

it.skipIf(!base || !guest)("reports a lost device result, pairs anew and blocks revoked access", async () => {
    const clean = new AsyncDisposableStack();
    try {
        const lab = await openLab(base!);
        clean.defer(lab.close);
        const trial = await deviceTrial(lab.pool, lab.grant, error => lab.errors.push(error));
        clean.defer(trial.close);
        const { link } = trial;
        const original = await connect(trial, clean);
        const { faux } = lab.worker(trial.extensions);
        const read = () => msg(call("device_inspect", { deviceId: link.deviceId, action: "read" }), tools);
        let replacement: Awaited<ReturnType<typeof connect>>;
        let results: Message[] = [];
        faux.setResponses([
            read(),
            async () => {
                replacement = await connect(trial, clean);
                return read();
            },
            () => {
                link.revoke();
                return read();
            },
            ({ messages }) => {
                results = messages;
                return msg("Done");
            },
        ]);
        original.child.kill("SIGSTOP");
        await lab.send("Check the report, then request another after re-pairing");
        await expect.poll(() => original.send.mock.calls.length, poll).toBe(1);
        original.child.kill("SIGKILL");
        await expect.poll(async () => (await lab.pool.query("SELECT state FROM pma_platform.turns")).rows[0].state, poll)
            .toBe("completed");
        const calls = results.filter(m => m.role === "toolResult");
        expect(calls.map(c => c.isError)).toEqual([true, false, true]);
        expect(JSON.stringify(calls[0].content)).toContain("Outcome unknown");
        expect(JSON.stringify(calls[2].content)).toContain("No request sent");
        expect(output(results, "device_inspect")).toEqual([replacement!.marker]);
        expect(replacement!.send).toHaveBeenCalledTimes(1);
        expect(original.send.mock.calls[0][0]).not.toBe(replacement!.send.mock.calls[0][0]);
        expect(lab.errors).toEqual([]);
    } finally {
        await clean.disposeAsync();
    }
}, 60_000);

const modelId = process.env.PMA_TEST_DEVICE_MODEL;
it.skipIf(!base || !guest || !modelId)("discovers the device from a natural-language request", async () => {
    const clean = new AsyncDisposableStack();
    try {
        const baseUrl = process.env.PMA_PROXY_BASE_URL!;
        if (!/^http:\/\/127\.0\.0\.1:\d+\/v1$/.test(baseUrl)) throw Error("Expected a loopback model proxy");
        const { agent } = openaiDefaults(modelId!);
        const upstream = openaiProvider();
        const catalog = upstream.getModels().filter(m => m.id === modelId).map(m => ({ ...m, baseUrl }));
        const apiKey = (await readFile(process.env.PMA_PROXY_API_KEY_FILE!, "utf8")).trim();
        const models = createModels();
        let calls = 0;
        models.setProvider({
            ...upstream, baseUrl, getModels: () => catalog, getAllModels: () => catalog,
            streamSimple(selected, input, options) {
                if (++calls > 6) throw Error("Device trial model budget exceeded");
                if (!hasApi(selected, "openai-responses")) throw Error("Expected an OpenAI Responses model");
                return upstream.streamSimple(selected, input, options);
            },
            auth: { apiKey: { name: "Trial model proxy", async resolve() {
                return { auth: { apiKey }, source: "local proxy key file" };
            } } },
        });
        const lab = await openLab(base!, { agent, models });
        clean.defer(lab.close);
        const trial = await deviceTrial(lab.pool, lab.grant, error => lab.errors.push(error));
        clean.defer(trial.close);
        const { marker, send } = await connect(trial, clean);
        lab.worker(trial.extensions);
        await lab.send("List available environments, find my online Debian computer, and return its working directory and the exact contents of its shared test report. Read only.");
        await expect.poll(async () => (await lab.pool.query("SELECT state FROM pma_platform.turns")).rows[0].state,
            { timeout: 90_000 }).toBe("completed");
        const entries = await lab.pool.query("SELECT record FROM pi_durable.entries WHERE session_id=$1 ORDER BY id", [lab.grant.sessionId]);
        const messages: Message[] = entries.rows.flatMap(row => JSON.parse(row.record).model ?? []);
        const final = messages.filter(m => m.role === "assistant").at(-1);
        const answer = final?.content.flatMap(c => c.type === "text" ? [c.text] : []).join("") ?? "";
        expect(output(messages, "list_environments").some(s => s.includes(trial.link.deviceId))).toBe(true);
        expect(send.mock.calls.map(c => c[1]).sort()).toEqual(["pwd", "read"]);
        expect(answer.includes(marker) && answer.includes("/device")).toBe(true);
        expect(lab.errors.length).toBe(0);
    } finally {
        await clean.disposeAsync();
    }
}, 110_000);
