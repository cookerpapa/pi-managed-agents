import { spawn } from "node:child_process";
import { randomUUID } from "node:crypto";
import { once } from "node:events";
import { fauxAssistantMessage as msg, fauxToolCall as call } from "@earendil-works/pi-ai/providers/faux";
import { expect, it } from "vitest";
import { devices } from "../../src/device-control.ts";
import { startDeviceGateway } from "../../src/device-gateway.ts";
import { deviceTools } from "../../src/device-tools.ts";
import { actionName } from "../../src/environment-selection.ts";
import { openLab } from "./lab.ts";

const base = process.env.PMA_TEST_DATABASE_URL;
const classpath = process.env.PMA_TEST_KOTLIN_CLASSPATH;
const poll = { timeout: 15000 };

it.skipIf(!base || !classpath)(
    "pairs a Kotlin provider with the existing device gateway",
    async () => {
        const clean = new AsyncDisposableStack();
        try {
            const lab = await openLab(base!);
            clean.defer(lab.close);
            const { pool, errors, grant } = lab;
            const secret = randomUUID();
            const gateway = await startDeviceGateway({ pool, gateway: "jvm", secret, onError: (e) => errors.push(e) });
            clean.defer(() => gateway.close());
            const network = { secret, routes: { jvm: "http://127.0.0.1:" + gateway.port } };
            const request = (body: Record<string, unknown>) => devices(pool, network, grant, body);
            const pair = await request({ action: "pair", name: "Kotlin test" });
            if (!("token" in pair)) throw Error("Missing ticket");
            const { id, token } = pair;
            const peer = spawn("java", ["-cp", classpath!, "dev.pma.link.LinkProbe"], {
                stdio: ["pipe", "pipe", "ignore"],
                env: { PATH: process.env.PATH },
            });
            const exit = once(peer, "exit");
            clean.defer(async () => {
                if (peer.exitCode === null) peer.kill();
                await exit;
            });
            peer.stdin.on("error", () => peer.kill());
            peer.stdin.write(
                JSON.stringify({
                    endpoint: "ws://127.0.0.1:" + gateway.port + "/v1/device-link",
                    deviceId: id,
                    ticket: token,
                }) + "\n",
            );
            const status = async () => {
                const list = await request({ action: "list", sessionId: grant.sessionId });
                if (!("devices" in list)) throw Error("Missing devices");
                return list.devices[0]?.status;
            };
            await lab.send("Count a test pulse", undefined, true);
            await expect.poll(status, poll).toBe("online");
            await request({
                action: "grant",
                mode: "full",
                id,
                sessionId: grant.sessionId,
                workspaceId: grant.workspaceId,
                crossWorkspace: false,
                revision: null,
            });
            const name = actionName(id, "pulse");
            const { faux } = lab.worker((jobs, lease) => [deviceTools(pool, network, jobs, lease)]);
            let result = "";
            faux.setResponses([
                msg(call("select_environments", { ids: [id] }), { stopReason: "toolUse" }),
                msg(call(name, {}), { stopReason: "toolUse" }),
                ({ messages }) => {
                    const reply = messages.findLast((m) => m.role === "toolResult" && m.toolName === name);
                    if (reply?.role === "toolResult" && !reply.isError && reply.content[0]?.type === "text")
                        result = reply.content[0].text;
                    return msg("Done");
                },
            ]);
            await expect.poll(() => result, poll).toBe("pulse-1");
            peer.stdin.end();
            expect((await exit)[0]).toBe(0);
            await expect.poll(status, poll).toBe("offline");
            expect(errors).toEqual([]);
        } finally {
            await clean.disposeAsync();
        }
    },
    45000,
);
