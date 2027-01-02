// node examples/instrument.ts wss://example.org/v1/device-link DEVICE_UUID
// Use a fresh pairing for this in-memory demo. A persistent device stores its credential privately.
import { randomBytes } from "node:crypto";
import { createInterface } from "node:readline/promises";
import { runDevice, type DeviceProvider } from "../src/device-sdk.ts";

export const instrument: DeviceProvider = {
    listTools: () => [
        {
            name: "measure",
            description: "Read a simulated voltage on channel 1 or 2",
            inputSchema: {
                type: "object",
                properties: { channel: { type: "integer", enum: [1, 2] } },
                required: ["channel"],
                additionalProperties: false,
            },
        },
    ],
    callTool(_name, { channel }, { signal }) {
        signal.throwIfAborted();
        return { text: channel === 1 ? "23.5 mV" : "15.2 mV", isError: false };
    },
};

if (import.meta.main) {
    const [, , url, id] = process.argv;
    if (!url || !id) throw Error("Expected the device link URL and device ID");
    const reader = createInterface({ input: process.stdin, output: process.stderr });
    const pairingToken = await reader.question("Single-use pairing ticket: ").finally(() => reader.close());
    const controller = new AbortController();
    process.once("SIGINT", () => controller.abort());
    await runDevice(
        {
            url,
            id,
            pairingToken: pairingToken.trim(),
            credential: randomBytes(32).toString("base64url"),
            signal: controller.signal,
            onReady: () => console.error("Connected. Grant access in the Session. Press Ctrl+C to stop."),
        },
        instrument,
    );
}
