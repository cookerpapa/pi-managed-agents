import { randomUUID } from "node:crypto";
import { expect, it } from "vitest";
import { acceptsAction, decodeActions } from "../src/device-actions.ts";
import { deviceCommand, policy } from "../src/device-protocol.ts";

const encode = (v: unknown) => Buffer.from(JSON.stringify(v)).toString("base64url");
const schema = {
    type: "object",
    properties: { channel: { type: "integer" }, calibrated: { type: "boolean" } },
    required: ["channel"],
    additionalProperties: false,
};
const capture = { name: "capture", description: "Measure one channel", inputSchema: schema };

it("accepts only bounded, declarative action catalogs and distinguishes an absent header", () => {
    expect(decodeActions(undefined)).toEqual([]);
    expect(decodeActions(encode([capture]))).toEqual([capture]);
    for (const bad of [
        [],
        [capture, capture],
        [{ ...capture, name: "not a name" }],
        [{ ...capture, description: "x\u0000y" }],
        [{ ...capture, description: "\ud800" }],
        [{ ...capture, readOnlyHint: true }],
        ...[
            { ...schema, required: ["missing"] },
            { ...schema, additionalProperties: true },
            { ...schema, properties: { channel: { type: "string", pattern: "foo" } } },
            { ...schema, properties: { channel: { $ref: "#" } } },
            { ...schema, properties: { constructor: { type: "string" } }, required: [] },
            { ...schema, properties: { channel: { type: "object" } } },
        ].map((inputSchema) => [{ ...capture, inputSchema }]),
        Array.from({ length: 9 }, (_, i) => ({ ...capture, name: "tool_" + i })),
        Array.from({ length: 8 }, (_, i) => ({ ...capture, name: "tool_" + i, description: "测".repeat(500) })),
    ])
        expect(decodeActions(encode(bad))).toBeUndefined();
    for (const raw of ["", "bad data", encode([capture]) + "=", Buffer.from([0xff]).toString("base64url")])
        expect(decodeActions(raw)).toBeUndefined();
});

it("checks declared names, parameters and policy even without filesystem access", () => {
    const actions = decodeActions(encode([capture]))!;
    expect(acceptsAction(actions, "capture", { channel: 2 })).toBe(true);
    expect(acceptsAction(actions, "capture", { channel: 2, calibrated: false })).toBe(true);
    expect(acceptsAction(actions, "other", { channel: 2 })).toBe(false);
    for (const args of [
        {},
        { channel: "1" },
        { channel: 1.5 },
        { channel: 2, calibrated: 0 },
        { channel: 2, extra: 3 },
    ])
        expect(acceptsAction(actions, "capture", args)).toBe(false);
    const invoke = (args: unknown) =>
        deviceCommand("device_invoke", { deviceId: randomUUID(), tool: "capture", arguments: args });
    expect(invoke({ channel: 2 })).toMatchObject({
        action: "invoke",
        args: { tool: "capture", arguments: { channel: 2 } },
    });
    for (const args of [
        { text: "x".repeat(32768) },
        { text: "\0" },
        { text: "\ud800" },
        { nested: { k: "value" } },
        { bad: Infinity },
    ])
        expect(invoke(args)).toBeUndefined();
    expect((["read", "ask", "auto", "full"] as const).map((mode) => policy(mode, false, "invoke"))).toEqual([
        "deny",
        "review",
        "allow",
        "allow",
    ]);
});
