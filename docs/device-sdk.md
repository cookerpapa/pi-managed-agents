# Build a device provider

Use the [Node SDK](https://github.com/cookerpapa/pi-managed-agents/blob/main/src/device-sdk.ts) for an instrument, simulator or local application. A provider publishes its tools and handles validated calls. The SDK connects outbound. It needs no inbound listener, database, model key or Kafka client.

If your program already speaks MCP over stdio, use the [existing companion](https://github.com/cookerpapa/pi-managed-agents/blob/main/docs/device-client.md#local-mcp-over-stdio). For Android or another JVM application use [DeviceLink](https://github.com/cookerpapa/pi-managed-agents/tree/main/android). Each speaks the same [device protocol](https://github.com/cookerpapa/pi-managed-agents/blob/main/docs/devices.md#tool-only-devices).

## Try a native instrument

From the repository with Node.js 24, run `npm ci`. In the web app select **设备与审批 → 配对设备 → 接入自定义工具设备**. Substitute your gateway URL and device ID.

~~~sh
node examples/instrument.ts wss://example.org/v1/device-link DEVICE_UUID
~~~

Paste the one-use ticket at the terminal prompt. Review the announced `measure` tool, grant the assistant access and enable environment selection. Ask the assistant to select the instrument and measure channel 2. The simulator should report 15.2 mV. Press Ctrl+C to disconnect. This example retains the credential in memory only. Remove the device and pair again to repeat the demo.

## Embed in another project

Run `node scripts/build-device-sdk.mjs /existing/output/directory` from the checkout. Install the resulting local archive in the device project using `npm install /path/to/pma-device-sdk-0.1.0.tgz`. The package exports ESM and TypeScript declarations. For example, a provider can expose one operation with no arguments.

~~~js
import { runDevice } from "pma-device-sdk";

const provider = {
    listTools() {
        return [{
            name: "measure",
            description: "Read the simulated voltage",
            inputSchema: { type: "object", properties: {}, required: [], additionalProperties: false }
        }];
    },
    callTool(name, args, { signal, deadline, operationId }) {
        signal.throwIfAborted();
        if (name !== "measure" || Date.now() >= deadline) throw Error("Unavailable");
        return { text: "23.5 mV", isError: false };
    }
};

await runDevice({ url, id, credential, pairingToken, signal }, provider);
~~~

The embedding application supplies the options in the last line. Generate a private 32-byte random `credential` encoded as unpadded base64url. Keep that value, gateway and device ID together in secure local storage. Only the first enrollment needs `pairingToken`. Commit your record in `onReady(connectionId)`. Never log secrets. Public links use WSS. Cleartext loopback is for tests.

- Keep the tool declaration stable across reconnects. Review the published actions before granting access. A changed catalog needs new enrollment. Tool-only devices cannot receive generic shell, file or transfer requests.
- The SDK can deliver independent calls concurrently. Serialize access locally when hardware requires it. Recheck the absolute millisecond deadline and abort signal immediately before acting. Use the supplied operation ID for downstream idempotency where supported. Hardware interlocks belong in the controller.
- A dropped socket can leave an already delivered operation running. Only its reply may be collected after a brief interruption in the same client lifetime. An unanswered command can have an unknown outcome. Never retry a physical action just because a reply was lost.
- Return UTF-8 text up to 32 KiB and an error flag. Never include secrets in results. Abort the top-level signal to stop the client. Cancellation is cooperative and cannot undo an external action.
