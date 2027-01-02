import { randomBytes } from "node:crypto";
import { setTimeout as delay } from "node:timers/promises";
import { runDevice } from "../../src/device-sdk.ts";
import { actionName } from "../../src/environment-selection.ts";
import { now } from "./meter.mjs";

const measure = {
    name: "measure",
    description: "Simulate a measurement",
    inputSchema: {
        type: "object",
        properties: { key: { type: "integer" }, ms: { type: "integer", minimum: 0, maximum: 15000 } },
        required: ["key", "ms"],
        additionalProperties: false,
    },
};
const result = { text: "x".repeat(128), isError: false };
const bytes = Buffer.byteLength(JSON.stringify(result));

export async function startDevices(cfg, users, write, fail) {
    const stop = new AbortController(), drain = new AbortController();
    const ready = [];
    const links = users.filter((u) => u.deviceId && u.token).map(({ deviceId, token }) => {
        const { promise, resolve, reject } = Promise.withResolvers();
        ready.push(promise);
        return runDevice({
            url: "ws://127.0.0.1:" + cfg.devicePort + "/v1/device-link",
            id: deviceId,
            pairingToken: token,
            credential: randomBytes(32).toString("base64url"),
            signal: stop.signal,
            onReady: resolve,
        }, {
            listTools: () => [measure],
            async callTool(name, { key, ms }, call) {
                const from = now();
                const signal = AbortSignal.any([call.signal, drain.signal]);
                if (ms && !signal.aborted) {
                    try {
                        await delay(ms, undefined, { signal });
                    } catch (e) {
                        if (!signal.aborted) throw e;
                    }
                }
                write("guest", {
                    from, key, name: actionName(deviceId, name), ms, timeout: call.signal.aborted,
                    bytes, image: false, device: true, draining: drain.signal.aborted,
                });
                return result;
            },
        }).then(() => {
            if (!stop.signal.aborted) throw Error("Simulated device disconnected");
        }).catch((e) => {
            reject(e);
            fail(e);
        });
    });
    async function close() {
        drain.abort();
        stop.abort();
        await Promise.all(links);
    }
    try {
        await Promise.race([
            Promise.all(ready),
            delay(30000, null, { ref: false }).then(() => { throw Error("Device startup timeout"); }),
        ]);
    } catch (e) {
        await close();
        throw e;
    }
    return { drain: () => drain.abort(), close };
}
