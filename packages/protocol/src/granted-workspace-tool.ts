import { executionWorkId } from "./execution-reference.ts";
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

const strict = { additionalProperties: false };
const scope = Type.Object(
  {
    tenantId: UuidSchema,
    sessionId: UuidSchema,
    turnId: UuidSchema,
    writerId: UuidSchema,
    fencingToken: PositiveSafeIntegerSchema,
  },
  strict,
);
export type SessionTurnScope = Static<typeof scope>;
type ToolScope = import("./tool-command.ts").AcceptedToolCommand["scope"];

/** Only independent Sessions have one public/physical owner and one work ID. */
export function sessionTurnScope(identity: ToolScope): SessionTurnScope {
  if (executionWorkId(identity) !== identity.turnId || identity.piSessionId !== identity.sessionId)
    throw Error("Distinct Session or Turn identities on an independent publication");
  const { tenantId, sessionId, turnId, writerId, fencingToken } = identity;
  return { tenantId, sessionId, turnId, writerId, fencingToken };
}
export function readSessionTurnScope(value: unknown): SessionTurnScope & { piSessionId: string } {
  if (!Value.Check(scope, value)) throw Error("Invalid independent Turn scope");
  return { ...value, piSessionId: value.sessionId };
}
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
    confirmedHandoff: Type.Optional(Type.Literal(true)),
    source: Type.Object(
      {
        topic: Type.String(),
        partition: Type.Integer(),
        offset: Type.String(),
        observation: Type.Optional(
          Type.Object(
            {
              tenantId: UuidSchema,
              sessionId: UuidSchema,
              sourceId: Type.String(),
              ordinal: Type.Integer(),
              term: Type.String(),
            },
            strict,
          ),
        ),
      },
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
  const { observation } = parseExecutionLogPosition(value.source);
  const op = value.operation;
  if (
    op.conversationId !== 1 ||
    (value.confirmedHandoff && (!observation || op.action !== "execute")) ||
    (observation &&
      (observation.tenantId !== op.scope.tenantId || observation.sessionId !== op.scope.sessionId))
  )
    throw Error("Invalid independent Session identity");
  if (op.action === "execute") parseToolReplyRecovery(op.reply);
  return value;
}
export const EXECUTE_GRANTED_WORKSPACE_TOOL_PATH = "/internal/v1/execution/granted-workspace-tool";
