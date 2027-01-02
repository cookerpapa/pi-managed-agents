import { createInterface } from "node:readline";

const sample = {
    type: "object",
    properties: { channel: { type: "integer" }, label: { type: "string" } },
    required: ["channel", "label"],
    additionalProperties: false,
};
const capture = {
    name: "capture",
    description: "Capture a batch of readings",
    inputSchema: {
        type: "object",
        properties: { samples: { type: "array", items: sample, minItems: 1 } },
        required: ["samples"],
        additionalProperties: false,
    },
};

let count = 0;
for await (const line of createInterface({ input: process.stdin })) {
    const { id, method, params } = JSON.parse(line);
    if (id === undefined) continue;
    const reply = result => console.log(JSON.stringify({ jsonrpc: "2.0", id, result }));
    if (method === "initialize") {
        reply({ protocolVersion: params.protocolVersion, capabilities: { tools: {} }, serverInfo: { name: "test", version: "1" } });
    } else if (method === "tools/list") {
        reply({ tools: [capture] });
    } else if (method === "tools/call" && params.name === capture.name) {
        const samples = params.arguments.samples;
        if (samples[0].label === "disconnect") process.exit(1);
        reply({ content: [{ type: "text", text: "Capture " + ++count + " " + JSON.stringify(samples) }] });
    } else {
        throw Error("Unexpected MCP request");
    }
}
