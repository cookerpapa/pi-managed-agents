import { Type, type Static } from "typebox";
import { Value } from "typebox/value";

const closed = { additionalProperties: false };
export const actionName = Type.String({ pattern: "^(?!constructor$|prototype$)[a-z][a-z0-9_]{0,23}$" });
const key = Type.String({ pattern: "^(?!constructor$|prototype$)[A-Za-z][A-Za-z0-9_]{0,47}$" });
const description = Type.String({ minLength: 1, maxLength: 512, pattern: "^[^\\x00-\\x1f\\x7f]+$" });
const property = Type.Object(
    {
        type: Type.Union([
            Type.Literal("string"),
            Type.Literal("integer"),
            Type.Literal("number"),
            Type.Literal("boolean"),
        ]),
        description: Type.Optional(description),
    },
    closed,
);
const action = Type.Object(
    {
        name: actionName,
        description,
        inputSchema: Type.Object(
            {
                type: Type.Literal("object"),
                properties: Type.Record(key, property, { ...closed, maxProperties: 16 }),
                required: Type.Array(key, { maxItems: 16, uniqueItems: true }),
                additionalProperties: Type.Literal(false),
            },
            closed,
        ),
    },
    closed,
);
export const actionList = Type.Array(action, { maxItems: 8 });
export type DeviceAction = Static<typeof action>;

export const actionArguments = Type.Record(key, Type.Union([Type.String(), Type.Number(), Type.Boolean()]), {
    ...closed,
    maxProperties: 16,
});

// Omitted for a filesystem share. An invalid declaration must never downgrade to an ordinary device.
export function decodeActions(header: string | string[] | undefined): DeviceAction[] | undefined {
    if (header === undefined) return [];
    if (typeof header !== "string" || !header || header.length > 8192) return;
    try {
        const bytes = Buffer.from(header, "base64url");
        if (bytes.toString("base64url") !== header) return;
        const items = JSON.parse(new TextDecoder("utf-8", { fatal: true }).decode(bytes));
        if (!Value.Check(actionList, items) || !items.length || new Set(items.map((t) => t.name)).size !== items.length)
            return;
        for (const { inputSchema, description } of items) {
            if (inputSchema.required.some((k) => !Object.hasOwn(inputSchema.properties, k))) return;
            if (
                Buffer.from(description).toString() !== description ||
                Object.values(inputSchema.properties).some(
                    (p) => p.description && Buffer.from(p.description).toString() !== p.description,
                )
            )
                return;
        }
        return items;
    } catch {
        return;
    }
}

export function acceptsAction(actions: readonly DeviceAction[], name: string, args: unknown): boolean {
    const spec = actions.find((t) => t.name === name);
    return !!spec && Value.Check(actionArguments, args) && Value.Check(spec.inputSchema, args);
}
