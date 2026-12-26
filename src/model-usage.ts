import { isDeepStrictEqual } from "node:util";
import type { Message } from "@confluentinc/kafka-javascript";
import { Type, type Static } from "typebox";
import { Value } from "typebox/value";

const strict = { additionalProperties: false };
export const uuid = Type.String({ pattern: "^[0-9a-fA-F]{8}(-[0-9a-fA-F]{4}){3}-[0-9a-fA-F]{12}$" });
export const modelName = Type.String({ pattern: "^[a-zA-Z0-9_.:/()-]{1,120}$" });
const count = Type.Integer({ minimum: 0, maximum: Number.MAX_SAFE_INTEGER });
const counter = Type.Optional(count);
const counters = Type.Object({
    input: counter, output: counter, total: counter, cached: counter,
    cache_read: counter, cache_write: counter, reasoning: counter,
}, strict);
const common = {
    version: Type.Literal(1), request_id: uuid, trace_id: uuid, session_id: uuid, tenant_id: uuid, user_id: uuid,
    observed_at_ms: count, model: Type.Optional(modelName),
    purpose: Type.Union([Type.Literal("generation"), Type.Literal("compaction"), Type.Literal("unknown")]),
};
const schema = Type.Union([
    Type.Object({
        ...common, type: Type.Literal("model.attempt"), execution_id: uuid,
        provider: Type.Optional(modelName), response_model: Type.Optional(modelName),
        outcome: Type.Union([Type.Literal("failed"), Type.Literal("succeeded")]),
        usage: Type.Union([Type.Null(), counters]),
    }, strict),
    Type.Object({
        ...common, type: Type.Literal("model.interrupted"), usage: Type.Null(),
        outcome: Type.Union([Type.Literal("failed"), Type.Literal("rejected"), Type.Literal("canceled")]),
    }, strict),
]);
type Observation = Static<typeof schema>;

const rate = Type.Number({ minimum: 0, maximum: 1_000_000 });
const rates = { input: rate, output: rate, cached: rate };
const prices = Type.Array(Type.Object({
    provider: modelName, model: modelName, from: Type.String(), ...rates,
    tiers: Type.Optional(Type.Array(Type.Object({ above: count, ...rates }, strict))),
}, strict));
type Revision = Static<typeof prices>[number];

export class UsageError extends Error {}

export function utc(value: string): number {
    const ms = Date.parse(value);
    if (!Number.isFinite(ms) || new Date(ms).toISOString() !== value.replace(/(T\d\d:\d\d:\d\d)Z$/, "$1.000Z"))
        throw new UsageError("Expected a UTC timestamp with seconds and optional milliseconds");
    return ms;
}

export function priceBook(input: unknown): readonly Revision[] {
    if (!Value.Check(prices, input)) throw new UsageError("Invalid model price file");
    const revisions = new Set<string>();
    for (const row of input) {
        const key = JSON.stringify([row.provider, row.model, utc(row.from)]);
        if (revisions.has(key)) throw new UsageError("Duplicate model price revision");
        revisions.add(key);
        let last = -1;
        for (const tier of [row, ...(row.tiers ?? [])]) {
            if ("above" in tier) {
                if (tier.above <= last) throw new UsageError("Unordered price tiers");
                last = tier.above;
            }
            for (const x of [tier.input, tier.output, tier.cached]) {
                if (Math.round(x * 1e6) / 1e6 !== x) throw new UsageError("Prices allow six decimal places");
            }
        }
    }
    return input.slice().sort((a, b) => utc(b.from) - utc(a.from));
}

type Price = Pick<Revision, "from" | "input" | "cached" | "output"> & { above?: number };
type Row = { id: string; event: Observation; price?: Price; pico_usd?: string; disputed: boolean };

function estimate(event: Observation, book: readonly Revision[]): Pick<Row, "price" | "pico_usd"> {
    if (event.type !== "model.attempt" || !event.usage) return {};
    const u = event.usage;
    const cached = u.cache_read ?? u.cached;
    if (u.input === undefined || u.output === undefined || cached === undefined ||
        (u.cached !== undefined && u.cached !== cached) || u.cache_write || cached > u.input ||
        (u.reasoning ?? 0) > u.output || (u.total !== undefined && u.total !== u.input + u.output)) return {};
    const model = event.response_model ?? event.model;
    const revision = book.find(r => r.provider === event.provider && r.model === model && utc(r.from) <= event.observed_at_ms);
    if (!revision) return {};
    const tokens = u.input;
    const tier = revision.tiers?.findLast(t => tokens > t.above);
    const { input, output, cached: read } = tier ?? revision;
    // USD per million tokens with six decimal places is an integer number of picodollars per token.
    const cost = (tokens: number, rate: number) => BigInt(tokens) * BigInt(Math.round(rate * 1e6));
    const total = cost(u.input - cached, input) + cost(cached, read) + cost(u.output, output);
    return { price: { from: revision.from, above: tier?.above, input, output, cached: read }, pico_usd: total.toString() };
}

export type UsageMessage = Pick<Message, "partition" | "offset" | "key" | "value">;

export function usageRows(messages: readonly UsageMessage[], book: readonly Revision[]): Row[] {
    const rows = new Map<string, Row>();
    for (const { key, value, partition, offset } of messages) {
        const invalid = () => new UsageError(`Invalid usage record at partition ${partition}, offset ${offset}`);
        if (!value || value.length > 4096 || !Number.isSafeInteger(offset + 1) || offset < 0) throw invalid();
        let event: unknown;
        try { event = JSON.parse(value.toString()); } catch { throw invalid(); }
        if (!Value.Check(schema, event) || event.request_id !== key?.toString()) throw invalid();
        for (const k of ["request_id", "trace_id", "session_id", "tenant_id", "user_id"] as const)
            event[k] = event[k].toLowerCase();
        if (event.type === "model.attempt") event.execution_id = event.execution_id.toLowerCase();
        if (event.usage && !event.usage.total && !event.usage.input && !event.usage.output) event.usage = null;
        const id = event.type === "model.attempt" ? "a:" + event.execution_id : "i:" + event.request_id;
        const prior = rows.get(id);
        if (!prior) rows.set(id, { id, event, ...estimate(event, book), disputed: false });
        else if (!isDeepStrictEqual(prior.event, event)) prior.disputed = true;
    }
    return [...rows.values()];
}
