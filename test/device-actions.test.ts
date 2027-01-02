import { randomUUID } from "node:crypto";
import type { JsonObject } from "@earendil-works/pi-ai";
import { validateToolArguments } from "@earendil-works/pi-ai/utils/validation";
import { Value } from "typebox/value";
import { expect, it } from "vitest";
import { validActions, acceptsAction, actionList, decodeActions, mcpAction } from "../src/device-actions.ts";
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
    expect(decodeActions(encode([{ ...capture, name: "list_directory_with_sizes" }]))).toBeDefined();
    expect(
        validActions(
            Array.from({ length: 40 }, (_, i) => ({ ...capture, name: "mobile_click_on_screen_at_coordinates_" + i })),
        ),
    ).toBe(true);
    expect(
        validActions(
            Array.from({ length: 600 }, (_, i) => ({ ...capture, name: "tool_" + i, description: "x".repeat(512) })),
        ),
    ).toBe(false);
    for (const bad of [
        [{ ...capture, name: "t".repeat(129) }],
        [],
        [null],
        [{ ...capture, inputSchema: null }],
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
        null,
        [],
        { text: "x".repeat(32768) },
        { text: "\0" },
        { text: "\ud800" },
        { nested: { k: ["bad\0"] } },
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

const entity = {
    type: "object",
    properties: {
        name: { type: "string", minLength: 1, maxLength: 32 },
        observations: { type: "array", minItems: 1, maxItems: 3, items: { type: "string" } },
    },
    required: ["name", "observations"],
};
const create = {
    name: "create_entities",
    description: "Create entities\n" + "😀".repeat(600),
    inputSchema: {
        type: "object",
        $schema: "https://json-schema.org/draft/2020-12/schema",
        properties: {
            entities: { type: "array", items: entity, title: "Entities" },
            mode: { type: "string", enum: ["merge", "add"], default: "add" },
            limit: { type: "integer", exclusiveMinimum: 0, maximum: Number.MAX_SAFE_INTEGER },
        },
        required: ["entities"],
    },
};

it("exposes a closed MCP schema to Pi and checks nested arguments again at the device", () => {
    const action = mcpAction(create);
    const actions = decodeActions(encode([action, capture]))!;
    expect(actions).toEqual([action, capture]);
    expect(Value.Check(actionList, actions)).toBe(true);
    expect(Array.from(action.description)).toHaveLength(512);
    expect(action.description).not.toContain("\n");
    expect(action.inputSchema).not.toHaveProperty("$schema");
    expect(action.inputSchema.properties.mode).toEqual({ type: "string", enum: ["merge", "add"] });
    expect(action.inputSchema.properties.entities).toEqual({
        type: "array",
        items: { ...entity, additionalProperties: false },
    });
    const item = { name: "agent", observations: ["first"] };
    const input = { entities: [item], limit: 3 };
    const { name, description, inputSchema: parameters } = action;
    const parse = (args: JsonObject) =>
        validateToolArguments({ name, description, parameters }, { type: "toolCall", id: "1", name, arguments: args });
    expect(parse(input)).toEqual(input);
    expect(() => parse({ entities: [{ ...item, extra: true }] })).toThrow();
    expect(deviceCommand("device_invoke", { deviceId: randomUUID(), tool: name, arguments: input })).toBeDefined();
    expect(acceptsAction(actions, name, input)).toBe(true);
    for (const bad of [
        { ...input, mode: "delete" },
        { ...input, extra: true },
        { ...input, limit: 0 },
        { ...input, limit: 2.5 },
        { ...input, limit: Number.MAX_SAFE_INTEGER + 1 },
        { entities: [{ ...item, name: "" }] },
        { entities: [{ ...item, name: "x".repeat(33) }] },
        { entities: [{ ...item, observations: [] }] },
        { entities: [{ ...item, observations: ["x", "x", "x", "x"] }] },
        { entities: [{ ...item, observations: ["x", false] }] },
        { entities: [{ ...item, extra: true }] },
        { entities: [{ name: "agent" }] },
    ])
        expect(acceptsAction(actions, name, bad)).toBe(false);
    const list = mcpAction({ name: "list", inputSchema: { type: "object" } });
    expect(list.inputSchema).toEqual({ type: "object", properties: {}, required: [], additionalProperties: false });
    expect(acceptsAction([list], "list", {})).toBe(true);
    expect(acceptsAction([list], "list", { field: "x" })).toBe(false);
});

it("refuses unsupported fields instead of dropping restrictions or accepting them from a raw peer", () => {
    const recursive: Record<string, unknown> = { type: "array" };
    recursive.items = recursive;
    expect(() => mcpAction({ ...capture, inputSchema: { ...schema, properties: { channel: recursive } } })).toThrow();
    expect(() => mcpAction({ ...capture, name: "a".repeat(129) })).toThrow();
    expect(() => mcpAction({ ...capture, inputSchema: { type: "array", items: entity } })).toThrow();
    const properties = Object.fromEntries(Array.from({ length: 17 }, (_, i) => ["a" + i, { type: "string" }]));
    const oversized = { type: "string", enum: ["测".repeat(90000)] };
    for (const field of [
        null,
        { type: "array", items: null },
        { type: "array", items: { $ref: "#" } },
        { type: "array", minItems: 2, maxItems: 1, items: { type: "string" } },
        { type: "array", items: { ...entity, additionalProperties: true } },
        { type: "array", items: { ...entity, required: ["unknown"] } },
        { type: "object", properties },
        { type: "object", properties: { constructor: { type: "number" } } },
        { type: "object", properties: JSON.parse('{"__proto__":{"type":"string"}}') },
        { type: "string", pattern: ".*" },
        { type: "string", enum: Array.from({ length: 33 }, (_, i) => String(i)) },
        { type: "string", enum: ["x", 1] },
        { type: "string", enum: [] },
        { type: "string", anyOf: [{ type: "boolean" }] },
        { type: "number", minimum: "1" },
        { type: "number", maximum: 1, exclusiveMinimum: 1 },
        { type: "number", format: "x" },
        oversized,
    ]) {
        const raw = { ...capture, inputSchema: { ...schema, properties: { channel: field } } };
        expect(() => mcpAction(raw)).toThrow();
        expect(decodeActions(encode([raw]))).toBeUndefined();
    }
    // A raw device cannot omit object closure or sneak annotations into the pinned catalog.
    for (const field of [entity, { type: "boolean", default: true }]) {
        const raw = { ...capture, inputSchema: { ...schema, properties: { channel: field } } };
        expect(decodeActions(encode([raw]))).toBeUndefined();
    }
});

it("bounds argument structure before hashing, including calls without a catalog", () => {
    const nested: unknown[] = [];
    nested.push(nested);
    for (const bad of [
        nested,
        [[[[[["deep"]]]]]],
        Array(1024).fill(1),
        [Infinity],
        [NaN],
        [null],
        ["\ud800"],
        [{ prototype: "x" }],
        [{ constructor: true }],
        JSON.parse('{"__proto__":"bad"}'),
        Object.fromEntries(Array.from({ length: 17 }, (_, i) => ["x" + i, 0])),
    ]) {
        const args = { entries: bad };
        expect(
            deviceCommand("device_invoke", { deviceId: randomUUID(), tool: "list", arguments: args }),
        ).toBeUndefined();
    }
});
