import { Type, type Static } from "typebox";
import { Value } from "typebox/value";
import { UuidSchema } from "./protocol-primitives.ts";

export const RESOURCE_RETENTION_PATH = "/internal/v1/resource-retention";
export const TOOL_RETENTION_REUSE_MAX_MS = 10 * 60_000;
export const RESOURCE_RETENTION_BATCH_SIZE = 256;
export const PhysicalResourceUseSchema = Type.Object(
  {
    kind: Type.Union([Type.Literal("workspace"), Type.Literal("terminal")]),
    tenantId: UuidSchema,
    id: UuidSchema,
    observedAt: Type.Integer({ minimum: 1, maximum: Number.MAX_SAFE_INTEGER }),
  },
  { additionalProperties: false },
);
export type PhysicalResourceUse = Static<typeof PhysicalResourceUseSchema>;
const request = Type.Object(
  { uses: Type.Array(PhysicalResourceUseSchema, { maxItems: RESOURCE_RETENTION_BATCH_SIZE }) },
  { additionalProperties: false },
);
export function parseResourceRetention(value: unknown): { uses: PhysicalResourceUse[] } {
  if (!Value.Check(request, value)) throw new Error("Invalid resource retention request");
  return value;
}

// A successful response is per physical allocation so that a cache cannot
// mistake a closed or unknown target for a renewed one.
export const TOOL_RETENTION_PATH = "/internal/v1/resource-retention/tool";
const target = Type.Object(
  { tenantId: UuidSchema, id: UuidSchema },
  { additionalProperties: false },
);
export type ToolRetentionTarget = Static<typeof target>;
const targets = Type.Array(target, { minItems: 1, maxItems: RESOURCE_RETENTION_BATCH_SIZE });
export function parseToolRetentionTargets(value: unknown): ToolRetentionTarget[] {
  if (!Value.Check(targets, value)) throw Error("Invalid tool retention targets");
  return value;
}
const coverage = Type.Array(
  Type.Object(
    {
      ...target.properties,
      reuseMs: Type.Integer({ minimum: 0, maximum: TOOL_RETENTION_REUSE_MAX_MS }),
    },
    { additionalProperties: false },
  ),
  { maxItems: RESOURCE_RETENTION_BATCH_SIZE },
);
export type ToolRetentionCoverage = Static<typeof coverage>;
export function parseToolRetentionCoverage(value: unknown): ToolRetentionCoverage {
  if (!Value.Check(coverage, value)) throw Error("Invalid tool retention coverage");
  return value;
}
