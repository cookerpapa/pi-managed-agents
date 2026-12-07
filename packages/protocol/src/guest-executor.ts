import { parseExecutionLogPosition, type ExecutionLogPosition } from "./execution-position.ts";

/** Portable fixed-Guest control. Tool output uses the separate HTTPS callback. */
export const GUEST_EXECUTOR_VERSION = 1;
export const GUEST_EXECUTOR_MAX_INPUT = 1024 * 1024 + 64 * 1024;
export const GUEST_EXECUTOR_MAX_OUTPUT = 8192;
export type GuestPosition = ExecutionLogPosition;
export type GuestSubmit = {
  version: 1;
  action: "submit";
  bootId: string;
  operationId: string;
  scopeId: string;
  writerId: string;
  source: GuestPosition;
  timeoutMs: number;
  payload: Record<string, unknown>;
};
export type GuestCancel = {
  version: 1;
  action: "cancel";
  bootId: string;
  scopeId: string;
  writerId: string;
  source: GuestPosition;
  operationId?: string;
};
export type GuestExecutorRequest =
  | GuestSubmit
  | GuestCancel
  | { version: 1; action: "info" }
  | { version: 1; action: "probe"; bootId: string; probeId: string; delivery?: unknown };
export const guestUuid = (v: unknown): v is string =>
  typeof v === "string" && /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/.test(v);
export function checkedGuestPosition(v: GuestPosition): bigint {
  try {
    return BigInt(parseExecutionLogPosition(v).offset);
  } catch {
    throw new Error("invalid_execution_position");
  }
}
