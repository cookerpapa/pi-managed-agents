import { isDeepStrictEqual } from "node:util";
import { Type, type Static } from "typebox";
import { Value } from "typebox/value";

const closed = { additionalProperties: false } as const;
// Model aliases are assigned separately. The service receives its original tool name.
export const actionName = Type.String({ pattern: "^(?!__proto__$|constructor$|prototype$)[A-Za-z0-9_.-]{1,128}$" });
const key = /^(?!constructor$|prototype$)[A-Za-z][A-Za-z0-9_]{0,47}$/;
const maxDepth = 6;
const maxFields = 16;
export const catalogBytes = 256 * 1024;

type Input = {
    type: "object";
    properties: Record<string, Parameter>;
    required: string[];
    additionalProperties: false;
    description?: string;
};
type Parameter =
    | Input
    | { type: "array"; items: Parameter; description?: string; minItems?: number; maxItems?: number }
    | {
          type: "string" | "integer" | "number" | "boolean";
          description?: string;
          enum?: (string | number | boolean)[];
          minLength?: number;
          maxLength?: number;
          minimum?: number;
          maximum?: number;
          exclusiveMinimum?: number;
          exclusiveMaximum?: number;
      };

function record(value: unknown): value is Record<string, unknown> {
    return !!value && typeof value === "object" && Object.getPrototypeOf(value) === Object.prototype;
}

function validString(value: string) {
    return !value.includes("\0") && Buffer.from(value).toString() === value;
}

function scalar(value: unknown): value is string | number | boolean {
    if (typeof value === "string") return validString(value);
    if (typeof value === "boolean") return true;
    return Number.isFinite(value) && (!Number.isInteger(value) || Number.isSafeInteger(value));
}

function check(ok: unknown): asserts ok {
    if (!ok) throw Error("Unsupported device tool definition");
}

function summary(value: unknown) {
    check(typeof value === "string" && value.length && validString(value));
    const line = value.replace(/[\x01-\x1f\x7f]+/g, " ");
    return Array.from(line).slice(0, 512).join("");
}

const annotations = ["type", "description", "title", "$schema", "default", "examples"];
const bounds = ["minimum", "maximum", "exclusiveMinimum", "exclusiveMaximum"] as const;

// Build a fresh schema from known keywords before passing any declaration to Pi or TypeBox.
// Omitted additionalProperties is narrowed to false, including on array elements.
function inputSchema(source: unknown): Input {
    let remaining = 96;
    function parse(node: unknown, depth: number): Parameter {
        check(depth <= maxDepth && --remaining >= 0 && record(node));
        const { type, description } = node;
        const meta = description === undefined ? {} : { description: summary(description) };
        const only = (...fields: string[]) =>
            check(Object.keys(node).every((k) => annotations.includes(k) || fields.includes(k)));
        const lengths = (min: string, max: string) => {
            const limits: Record<string, number> = {};
            for (const k of [min, max]) {
                const n = node[k];
                if (n === undefined) continue;
                check(typeof n === "number" && Number.isSafeInteger(n) && n >= 0);
                limits[k] = n;
            }
            if (min in limits && max in limits) check(limits[min] <= limits[max]);
            return limits;
        };

        if (type === "object" || (depth === 0 && type === undefined)) {
            only("properties", "required", "additionalProperties");
            const { properties = {}, required = [], additionalProperties = false } = node;
            check(additionalProperties === false && record(properties) && Object.keys(properties).length <= maxFields);
            check(
                Array.isArray(required) && required.length <= maxFields && new Set(required).size === required.length,
            );
            check(required.every((k) => typeof k === "string" && Object.hasOwn(properties, k)));
            const fields: Record<string, Parameter> = {};
            for (const [name, field] of Object.entries(properties)) {
                check(key.test(name));
                fields[name] = parse(field, depth + 1);
            }
            return { type: "object", ...meta, properties: fields, required: [...required], ...closed };
        }
        if (type === "array") {
            only("items", "minItems", "maxItems");
            return { type, ...meta, items: parse(node.items, depth + 1), ...lengths("minItems", "maxItems") };
        }
        check(type === "integer" || type === "number" || type === "string" || type === "boolean");
        const field: Parameter = { type, ...meta };
        if (type === "integer" || type === "number") {
            only("enum", ...bounds);
            for (const k of bounds) {
                if (node[k] === undefined) continue;
                check(typeof node[k] === "number" && scalar(node[k]));
                field[k] = node[k];
            }
            const low = Math.max(field.minimum ?? -Infinity, field.exclusiveMinimum ?? -Infinity);
            const high = Math.min(field.maximum ?? Infinity, field.exclusiveMaximum ?? Infinity);
            check(low < high || (low === high && low !== field.exclusiveMinimum && high !== field.exclusiveMaximum));
        } else if (type === "string") {
            only("enum", "minLength", "maxLength");
            Object.assign(field, lengths("minLength", "maxLength"));
        } else only("enum");
        if (node.enum !== undefined) {
            const values = node.enum;
            check(Array.isArray(values) && values.length > 0 && values.length <= 32);
            check(new Set(values).size === values.length && values.every((v) => scalar(v) && Value.Check(field, v)));
            field.enum = [...values];
        }
        return field;
    }

    const input = parse(source, 0);
    check(input.type === "object");
    return input;
}

const action = Type.Object(
    {
        name: actionName,
        description: Type.Refine(
            Type.String({ minLength: 1, maxLength: 512, pattern: "^[^\\x00-\\x1f\\x7f]+$" }),
            validString,
        ),
        inputSchema: Type.Refine(Type.Unsafe<Input>({ type: "object" }), (schema) => {
            try {
                // Only the companion may normalize MCP declarations. Reject anything else on the wire.
                return isDeepStrictEqual(schema, inputSchema(schema));
            } catch {
                return false;
            }
        }),
    },
    closed,
);
export const actionList = Type.Array(action);
export type DeviceAction = Static<typeof action>;

export function mcpAction(tool: { name: string; description?: string; inputSchema: unknown }): DeviceAction {
    const { name, description = name } = tool;
    const item = {
        name,
        description: description === "" ? name : summary(description),
        inputSchema: inputSchema(tool.inputSchema),
    };
    check(Value.Check(action, item) && Buffer.byteLength(JSON.stringify([item])) <= catalogBytes);
    return item;
}

export const actionArguments = Type.Refine(Type.Unsafe<Record<string, unknown>>({ type: "object" }), (args) => {
    let remaining = 1024;
    function valid(value: unknown, depth: number): boolean {
        if (depth > maxDepth || --remaining < 0) return false;
        if (Array.isArray(value)) {
            if (value.length > remaining) return false;
            for (const item of value) if (!valid(item, depth + 1)) return false;
            return true;
        }
        if (!record(value)) return scalar(value);
        const names = Object.keys(value);
        return names.length <= maxFields && names.every((k) => key.test(k) && valid(value[k], depth + 1));
    }
    return record(args) && valid(args, 0) && Buffer.byteLength(JSON.stringify(args)) <= 32768;
});

export function validActions(value: unknown): value is DeviceAction[] {
    return (
        Value.Check(actionList, value) &&
        value.length > 0 &&
        new Set(value.map((t) => t.name)).size === value.length &&
        Buffer.byteLength(JSON.stringify(value)) <= catalogBytes
    );
}

// Omitted for a filesystem share. An invalid declaration must never downgrade to an ordinary device.
export function decodeActions(header: string | string[] | undefined): DeviceAction[] | undefined {
    if (header === undefined) return [];
    if (typeof header !== "string" || !header || header.length > 8192) return;
    try {
        const bytes = Buffer.from(header, "base64url");
        if (bytes.toString("base64url") !== header) return;
        const items = JSON.parse(new TextDecoder("utf-8", { fatal: true }).decode(bytes));
        return validActions(items) ? items : undefined;
    } catch {
        return;
    }
}

export function acceptsAction(actions: readonly DeviceAction[], name: string, args: unknown): boolean {
    const spec = actions.find((t) => t.name === name);
    return !!spec && Value.Check(actionArguments, args) && Value.Check(spec.inputSchema, args);
}
