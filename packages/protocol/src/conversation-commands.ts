import { Type, type Static } from "typebox";
import { Value } from "typebox/value";
import {
  UuidSchema,
  UtcTimestampSchema,
  NonNegativeSafeIntegerSchema as Count,
} from "./protocol-primitives.ts";
import { MAX_AGENT_INPUT_CHARACTERS, assertUserInputBudget } from "./agent-input-budget.ts";

const object = { additionalProperties: false };
export const UsageTokensSchema = Type.Object(
  {
    input: Count,
    output: Count,
    cacheRead: Count,
    cacheWrite: Count,
    total: Count,
  },
  object,
);
export type UsageTokens = Static<typeof UsageTokensSchema>;
export const emptyUsageTokens = (): UsageTokens => ({
  input: 0,
  output: 0,
  cacheRead: 0,
  cacheWrite: 0,
  total: 0,
});
export function addUsageTokens(target: UsageTokens, value: UsageTokens): void {
  for (const key of Object.keys(target) as Array<keyof UsageTokens>) {
    target[key] += value[key];
    if (!Number.isSafeInteger(target[key]) || target[key] < 0)
      throw new Error("Token total is invalid");
  }
}
export const ConversationStatusResourceSchema = Type.Object(
  {
    sessionId: UuidSchema,
    observedAt: UtcTimestampSchema,
    model: Type.Object({ provider: Type.String(), modelId: Type.String() }, object),
    context: Type.Object(
      {
        estimatedTokens: Type.Union([Count, Type.Null()]),
        window: Type.Union([Count, Type.Null()]),
        compactThreshold: Type.Union([Count, Type.Null()]),
        method: Type.Union([
          Type.Literal("latest_usage"),
          Type.Literal("structural"),
          Type.Literal("unavailable"),
        ]),
      },
      object,
    ),
  },
  object,
);
export type ConversationStatusResource = Static<typeof ConversationStatusResourceSchema>;
export function parseConversationStatusResource(value: unknown): ConversationStatusResource {
  if (!Value.Check(ConversationStatusResourceSchema, value))
    throw new TypeError("Invalid conversation status");
  return value;
}
export const CompactRequestSchema = Type.Object(
  {
    instructions: Type.Optional(Type.String({ maxLength: MAX_AGENT_INPUT_CHARACTERS })),
  },
  object,
);
export type CompactRequest = Static<typeof CompactRequestSchema>;
export function parseCompactRequest(value: unknown): CompactRequest {
  if (!Value.Check(CompactRequestSchema, value)) throw new TypeError("Invalid compact request");
  assertUserInputBudget(value.instructions ?? "");
  return value.instructions?.trim() ? { instructions: value.instructions.trim() } : {};
}
export const CompactStateSchema = Type.Union([
  Type.Literal("queued"),
  Type.Literal("summarizing"),
  Type.Literal("awaiting_placement"),
  Type.Literal("applied"),
  Type.Literal("no_op"),
  Type.Literal("stale"),
  Type.Literal("cancelled"),
  Type.Literal("failed"),
]);
export const ConversationCompactResourceSchema = Type.Object(
  {
    commandId: UuidSchema,
    initialOperation: Type.Boolean(),
    sessionId: UuidSchema,
    runId: Type.Optional(Type.Union([UuidSchema, Type.Null()])),
    turnId: Type.Union([UuidSchema, Type.Null()]),
    state: CompactStateSchema,
    mailboxPosition: Type.Optional(Type.String({ pattern: "^[1-9][0-9]*$" })),
    acceptedAt: UtcTimestampSchema,
    nativeSequence: Count,
    replayed: Type.Boolean(),
    error: Type.Optional(Type.String({ maxLength: 1000 })),
  },
  object,
);
export type ConversationCompactResource = Static<typeof ConversationCompactResourceSchema>;
export const parseConversationCompactResource = (value: unknown): ConversationCompactResource => {
  if (
    !Value.Check(ConversationCompactResourceSchema, value) ||
    (value.runId !== undefined && (value.runId === null) !== (value.turnId === null)) ||
    (value.turnId === null &&
      (!["queued", "cancelled"].includes(value.state) || value.nativeSequence !== 0))
  )
    throw new TypeError("Invalid compaction resource");
  return value;
};
/** Command receipts, history snapshots and live observations may arrive out of order. */
export function newerCompactObservation(
  previous: ConversationCompactResource,
  next: ConversationCompactResource,
): boolean {
  if (previous.sessionId !== next.sessionId) return false;
  if (previous.commandId !== next.commandId) {
    if (previous.mailboxPosition && next.mailboxPosition)
      return BigInt(next.mailboxPosition) > BigInt(previous.mailboxPosition);
    return Date.parse(next.acceptedAt) >= Date.parse(previous.acceptedAt);
  }
  const final = ["applied", "no_op", "stale", "cancelled", "failed"].includes(previous.state);
  if (final && next.state !== previous.state) return false;
  if (next.nativeSequence !== previous.nativeSequence)
    return next.nativeSequence > previous.nativeSequence;
  if (previous.state === "awaiting_placement" && next.state === "summarizing") return false;
  if (previous.state !== "queued" && next.state === "queued") return false;
  return previous.turnId === null || next.turnId !== null;
}
export const NativeCompactCommandSchema = Type.Object(
  {
    tenantId: UuidSchema,
    sessionId: UuidSchema,
    runId: UuidSchema,
    executionReference: Type.String({ minLength: 1, maxLength: 512 }),
    commandId: UuidSchema,
    fingerprint: Type.String({ pattern: "^[a-f0-9]{64}$" }),
    requestedAt: UtcTimestampSchema,
    instructions: Type.Optional(Type.String({ maxLength: MAX_AGENT_INPUT_CHARACTERS })),
  },
  object,
);
export type NativeCompactCommand = Static<typeof NativeCompactCommandSchema>;
export const NativeCompactResultSchema = Type.Object(
  {
    commandId: UuidSchema,
    replayed: Type.Boolean(),
    taskId: Count,
    nativeSequence: Count,
    requestedAt: UtcTimestampSchema,
    state: CompactStateSchema,
  },
  object,
);
export type NativeCompactResult = Static<typeof NativeCompactResultSchema>;
