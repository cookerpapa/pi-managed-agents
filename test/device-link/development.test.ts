import { randomBytes } from "node:crypto";
import { readFile, writeFile, stat } from "node:fs/promises";
import { join } from "node:path";
import { fauxAssistantMessage as msg, fauxToolCall as call } from "@earendil-works/pi-ai/providers/faux";
import { expect, it, vi } from "vitest";
import { WebSocket } from "ws";
import { setup } from "./fixture.ts";

const check = it.skipIf(!process.env.PMA_TEST_DATABASE_URL || !process.env.PMA_TEST_DEVICE_GUEST);
const poll = { timeout: 20000 };
const tool = { stopReason: "toolUse" as const };

check(
    "announces only selected Skill summaries and copies binary files without overwriting either endpoint",
    async () => {
        const clean = new AsyncDisposableStack();
        try {
            const { lab, client, id: deviceId, enable, state, dir } = await setup(clean, undefined, true, true);
            const data = randomBytes(process.env.PMA_TEST_DEVICE_LARGE ? 256 * 1024 * 1024 : 1048576 + 19);
            await writeFile(join(dir, "source"), data);
            await lab.send("Check this development device");
            await enable("auto");
            const { faux } = client();
            const input = { deviceId, path: "source", workspacePath: "report.bin" };
            let answers: string[] = [],
                errors: boolean[] = [];
            faux.setResponses([
                msg(call("list_environments", {}), tool),
                msg(call("device_exec", { deviceId, command: "python3 --version", access: "read" }), tool),
                msg(call("device_upload", input), tool),
                msg(call("device_upload", input), tool),
                msg(call("device_download", { ...input, path: "dest" }), tool),
                msg(call("device_download", { ...input, path: "report.txt" }), tool),
                msg(call("device_read", { deviceId, path: "skills/example/SKILL.md" }), tool),
                ({ messages }) => {
                    for (const m of messages)
                        if (m.role === "toolResult") {
                            answers.push(JSON.stringify(m.content));
                            errors.push(m.isError);
                        }
                    return msg("Done");
                },
            ]);
            await expect.poll(state, poll).toBe("completed");
            expect(errors, answers.join("\n")).toEqual([false, false, false, true, false, true, false]);
            expect(answers[0]).toContain("Device demo");
            expect(answers[0]).not.toContain("private instructions");
            expect(answers[1]).toContain("Python 3");
            expect(answers[2]).toContain("sha256");
            expect(answers[6]).toContain("private instructions");
            expect(answers.join("").length).toBeLessThan(5000);
            expect((await readFile(join(dir, "dest"))).equals(data)).toBe(true);
            expect(await readFile(join(dir, "report.txt"), "utf8")).toBe("test-state");
            expect(lab.errors).toEqual([]);
        } finally {
            await clean.disposeAsync();
        }
    },
    45000,
);

check(
    "recovers one approved running command after a dropped link without issuing it again",
    async () => {
        const clean = new AsyncDisposableStack();
        try {
            const {
                lab,
                client,
                id: deviceId,
                enable,
                state,
                dir,
                list,
                connection,
                action,
            } = await setup(clean, undefined, true, true);
            await lab.send("Try a command");
            await enable("ask");
            const old = await connection();
            const sends = vi.spyOn(WebSocket.prototype, "send");
            clean.defer(() => sends.mockRestore());
            const { faux } = client();
            let answers: string[] = [];
            faux.setResponses([
                msg(
                    call("device_exec", {
                        deviceId,
                        command: "echo once >> pending; sleep 1; echo recovered",
                        access: "write",
                    }),
                    tool,
                ),
                msg(call("list_environments", { deviceId }), tool),
                ({ messages }) => {
                    answers = messages.filter((m) => m.role === "toolResult").map((m) => JSON.stringify(m.content));
                    return msg("Done");
                },
            ]);
            const wait = async () => (await list(true)).approvals[0];
            await expect.poll(wait, poll).toMatchObject({ action: "exec_write" });
            await expect(stat(join(dir, "pending"))).rejects.toMatchObject({ code: "ENOENT" });
            await action({ action: "decide", id: (await wait()).id, allow: true });
            await expect.poll(() => readFile(join(dir, "pending"), "utf8").catch(() => ""), poll).toBe("once\n");
            const runs = () =>
                sends.mock.calls.flatMap(([data], i) =>
                    typeof data === "string" && data.startsWith('{"type":"run"') ? [i] : [],
                );
            await writeFile(
                join(dir, "skills/example/SKILL.md"),
                "---\nname: example\ndescription: Reconnected skill\n---\nHidden",
            );
            const socket = sends.mock.instances[runs()[0]] as unknown as WebSocket;
            socket.terminate();
            await expect
                .poll(async () => {
                    const id = await connection();
                    return id && id !== old;
                }, poll)
                .toBe(true);
            await expect.poll(state, poll).toBe("completed");
            expect(answers[0]).toContain("recovered");
            expect(answers[1]).toContain("Reconnected skill");
            expect(runs()).toHaveLength(1);
            expect(await readFile(join(dir, "pending"), "utf8")).toBe("once\n");
            expect(lab.errors).toEqual([]);
        } finally {
            await clean.disposeAsync();
        }
    },
    45000,
);

check(
    "withholds the reply after a grant changes during reconnection",
    async () => {
        const clean = new AsyncDisposableStack();
        try {
            const { lab, client, id: deviceId, enable, state, dir } = await setup(clean, undefined, true, true);
            await lab.send("Test stale reply");
            await enable("full");
            const sends = vi.spyOn(WebSocket.prototype, "send");
            clean.defer(() => sends.mockRestore());
            const { faux } = client();
            let reply = "";
            faux.setResponses([
                msg(
                    call("device_exec", {
                        deviceId,
                        command: "echo once > pending; sleep 1; echo retired-output",
                        access: "write",
                    }),
                    tool,
                ),
                ({ messages }) => {
                    reply = JSON.stringify(messages.filter((m) => m.role === "toolResult"));
                    return msg("Done");
                },
            ]);
            await expect.poll(() => readFile(join(dir, "pending"), "utf8").catch(() => ""), poll).toBe("once\n");
            const index = sends.mock.calls.findIndex(
                ([data]) => typeof data === "string" && data.startsWith('{"type":"run"'),
            );
            (sends.mock.instances[index] as unknown as WebSocket).terminate();
            await enable("read");
            await expect.poll(state, poll).toBe("completed");
            expect(reply).toContain("result unknown");
            expect(reply).not.toContain("retired-output");
            expect(lab.errors).toEqual([]);
        } finally {
            await clean.disposeAsync();
        }
    },
    45000,
);
