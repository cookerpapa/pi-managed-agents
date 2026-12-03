import { Type, type Static } from "typebox";
import { Value } from "typebox/value";
import { PositiveSafeIntegerSchema, UuidSchema } from "./protocol-primitives.ts";
import { parseExecutionLogPosition } from "./execution-position.ts";
import { parseToolReplyRecovery } from "./tool-recovery.ts";
import {
  MAX_TOOL_OUTPUT_BYTES,
  MIN_TOOL_EXECUTION_TIMEOUT_MS,
  MAX_TOOL_EXECUTION_TIMEOUT_MS,
} from "./tool-sandbox.ts";

export const GRANTED_WORKSPACE_TOOL_PATH = "/internal/v1/session/granted-workspace-tool";
const strict = { additionalProperties: false };
const scope = Type.Object(
  {
    tenantId: UuidSchema,
    sessionId: UuidSchema,
    piSessionId: UuidSchema,
    turnId: UuidSchema,
    runId: UuidSchema,
    writerId: UuidSchema,
    fencingToken: PositiveSafeIntegerSchema,
  },
  strict,
);
const identity = {
  scope,
  taskId: PositiveSafeIntegerSchema,
  conversationId: PositiveSafeIntegerSchema,
  operationId: UuidSchema,
};
const reply = Type.Object(
  {
    topic: Type.String(),
    partition: Type.Literal(0),
    offset: Type.String(),
    deadlineAt: PositiveSafeIntegerSchema,
    toolCallId: Type.String(),
    toolName: Type.Union([
      Type.Literal("bash"),
      Type.Literal("read"),
      Type.Literal("write"),
      Type.Literal("edit"),
    ]),
  },
  strict,
);
const grantSchema = Type.Object(
  {
    source: Type.Object(
      { topic: Type.String(), partition: Type.Integer(), offset: Type.String() },
      strict,
    ),
    operation: Type.Union([
      Type.Object(
        {
          ...identity,
          action: Type.Literal("execute"),
          previousWorkspaceInstance: Type.Optional(Type.String({ pattern: "^[a-f0-9]{64}$" })),
          args: Type.Record(Type.String(), Type.Unknown()),
          reply,
          timeoutMs: Type.Integer({
            minimum: MIN_TOOL_EXECUTION_TIMEOUT_MS,
            maximum: MAX_TOOL_EXECUTION_TIMEOUT_MS,
          }),
          maximumOutputBytes: Type.Integer({ minimum: 1024, maximum: MAX_TOOL_OUTPUT_BYTES }),
        },
        strict,
      ),
      Type.Object({ ...identity, action: Type.Literal("cancel") }, strict),
    ]),
  },
  strict,
);
export type GrantedWorkspaceTool = Static<typeof grantSchema>;
export function parseGrantedWorkspaceTool(value: unknown): GrantedWorkspaceTool {
  if (!Value.Check(grantSchema, value)) throw Error("Invalid granted workspace tool");
  parseExecutionLogPosition(value.source);
  const op = value.operation;
  if (
    op.scope.piSessionId !== op.scope.sessionId ||
    op.scope.runId !== op.scope.turnId ||
    op.conversationId !== 1
  )
    throw Error("Invalid independent Session identity");
  if (op.action === "execute") parseToolReplyRecovery(op.reply);
  return value;
}
export const EXECUTE_GRANTED_WORKSPACE_TOOL_PATH = "/internal/v1/execution/granted-workspace-tool";
