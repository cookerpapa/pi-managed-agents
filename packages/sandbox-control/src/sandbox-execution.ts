import { executionWorkId } from "@pi-cloud/protocol";
import type { ToolExecutionAttachment, ToolSandboxAssignment } from "@pi-cloud/protocol";
import { createHash } from "node:crypto";

export function executionTargetId(target: SandboxExecutionTarget): string {
  return createHash("sha256")
    .update(JSON.stringify([target.apiUrl, target.nodeId, target.sandboxId, target.bootId]))
    .digest("hex");
}

/** Immutable fixed guest transport metadata. It grants no lifecycle authority. */
export type SandboxExecutionTarget = Readonly<{
  apiUrl: string;
  sandboxId: string;
  nodeId: string;
  bootId: string;
}>;
export type SandboxExecutionDescriptor = Readonly<{
  version: 2;
  target: SandboxExecutionTarget;
  attachment: ToolExecutionAttachment;
  /** Encrypted immutable data-channel state; never VM lifecycle ownership. */
  dataCapsule?: string;
}>;

export type SandboxBindingSnapshot = Readonly<{
  assignment: ToolSandboxAssignment;
  physicalActivationId: string;
  /** Assigned by matched resource registration for managed elastic compute. */
  toolDrivenRetention?: true;
  continuity?: "cold_restore" | "warm_reuse";
  turnContextSha256: string;
  executionContextSha256: string;
  allowedTools: readonly import("@pi-cloud/protocol").CloudToolName[];
  sandboxProfileKey: import("@pi-cloud/protocol").DevelopmentEnvironmentProfileKey;
  developmentEnvironmentId?: string;
  computeSessionId?: string;
}>;

export function sameToolAssignment(
  left: ToolSandboxAssignment,
  right: ToolSandboxAssignment,
): boolean {
  return (
    left.tenantId === right.tenantId &&
    left.projectId === right.projectId &&
    left.workspaceId === right.workspaceId &&
    left.supervisorId === right.supervisorId &&
    left.bootId === right.bootId &&
    left.sandboxId === right.sandboxId &&
    executionWorkId(left) === executionWorkId(right) &&
    left.sessionId === right.sessionId &&
    left.turnId === right.turnId &&
    left.executionReference === right.executionReference
  );
}
