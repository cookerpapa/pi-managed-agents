import { createHash } from "node:crypto";
import type {
  AcceptedToolCommand,
  GrantedWorkspaceTool,
  ToolEnvironmentRequest,
} from "@pi-cloud/protocol";
import {
  executionWorkId,
  readSessionTurnScope,
  parseExecutionReference,
  parseToolSandboxOperationRequest,
} from "@pi-cloud/protocol";
import type { SandboxExecutionTarget } from "./sandbox-execution.ts";
import type { SandboxBinding } from "./sandbox-bindings.ts";
import type { SandboxToolExecutor } from "./tool-executor.ts";

// The binding key lives exclusively on the execution side. Management maps it
// to a physical allocation; a cancel can reconstruct it without touching create.
export function workspaceToolBindingId(scope: AcceptedToolCommand["scope"]) {
  const bytes = createHash("sha256")
    .update(
      JSON.stringify([
        "pma.workspace-tool",
        scope.tenantId,
        scope.sessionId,
        scope.turnId,
        scope.writerId,
      ]),
    )
    .digest();
  bytes[6] = (bytes[6]! & 15) | 128;
  bytes[8] = (bytes[8]! & 63) | 128;
  const h = bytes.subarray(0, 16).toString("hex");
  return [h.slice(0, 8), h.slice(8, 12), h.slice(12, 16), h.slice(16, 20), h.slice(20)].join("-");
}
type Scope = AcceptedToolCommand["scope"];
type Execute = Extract<GrantedWorkspaceTool["operation"], { action: "execute" }>;
type Original = (
  scope: Scope,
  id: string,
  executing?: boolean,
) => Promise<SandboxBinding | undefined>;
export type GrantedWorkspacePorts = {
  original: Original;
  environment: (op: Execute, id: string) => Promise<ToolEnvironmentRequest>;
  ensure: (
    scope: Scope,
    request: ToolEnvironmentRequest,
    current: () => boolean,
    signal: AbortSignal,
  ) => Promise<SandboxBinding>;
  executor: Pick<SandboxToolExecutor, "submit" | "cancel" | "ownsOperation">;
  failed: (op: Execute, error: unknown, submittedTo?: SandboxBinding) => Promise<void>;
};
const maxPending = 4096,
  maxBytes = 32 * 1024 * 1024;
export class GrantedWorkspaceExecution {
  readonly #work = new Map<string, { abort: AbortController; done: Promise<void> }>();
  readonly #tails = new Map<string, Promise<void>>();
  readonly #cancels = new Map<string, Promise<void>>();
  // Only cancellation uses this bounded map. A later execute still checks
  // admission and reachability through the authoritative binding.
  readonly #cancelTargets = new Map<string, SandboxExecutionTarget>();
  #rememberCancelTarget(key: string, target: SandboxExecutionTarget) {
    this.#cancelTargets.delete(key);
    this.#cancelTargets.set(key, target);
    if (this.#cancelTargets.size > maxPending)
      this.#cancelTargets.delete(this.#cancelTargets.keys().next().value!);
  }
  #bytes = 0;
  #closed = false;
  constructor(readonly ports: GrantedWorkspacePorts) {}
  offer({ source, operation }: GrantedWorkspaceTool, bytes: number): boolean {
    const op = { ...operation, scope: readSessionTurnScope(operation.scope) };
    const key = JSON.stringify([
      op.scope.tenantId,
      op.scope.turnId,
      op.scope.writerId,
      op.operationId,
    ]);
    const id = workspaceToolBindingId(op.scope);
    if (this.#closed) return false;
    if (op.action === "cancel") {
      this.#work.get(key)?.abort.abort();
      if (this.#cancels.has(key)) return true;
      if (this.#cancels.size >= maxPending) return false;
      const done = (async () => {
        let target = this.#cancelTargets.get(key);
        if (!target) {
          const original = await this.ports.original(op.scope, id);
          if (!original || !belongs(original, op.scope, id)) return;
          target = original.descriptor.target;
          if (
            !(await this.ports.executor.ownsOperation?.(
              target,
              id,
              op.scope.writerId,
              op.operationId,
            ))
          )
            return;
        }
        this.#rememberCancelTarget(key, target);
        await this.ports.executor.cancel(target, {
          source,
          executionScopeId: id,
          writerId: op.scope.writerId,
          operationId: op.operationId,
        });
      })()
        .catch(() => console.warn("workspace_tool.cancel_unconfirmed"))
        .finally(() => this.#cancels.delete(key));
      this.#cancels.set(key, done);
      return true;
    }
    if (this.#work.has(key) || this.#cancelTargets.has(key)) return true;
    if (
      this.#work.size >= maxPending ||
      this.#bytes + bytes > maxBytes ||
      Date.now() >= op.reply.deadlineAt
    )
      return false;
    const abort = new AbortController();
    const current = () =>
      !this.#closed && !abort.signal.aborted && Date.now() < op.reply.deadlineAt;
    this.#bytes += bytes;
    const writerKey = JSON.stringify([op.scope.tenantId, op.scope.turnId, op.scope.writerId]);
    const previous = this.#tails.get(writerKey);
    const done = (async () => {
      let submittedTo: SandboxBinding | undefined;
      try {
        await previous;
        if (!current()) return;
        let binding = await this.ports.original(op.scope, id, true);
        if (!current()) return;
        if (!binding) {
          const env = await this.ports.environment(op, id);
          if (!current()) return;
          if (!env.allowedTools.some((name) => name === op.reply.toolName))
            throw Error("Tool not granted");
          binding = await this.ports.ensure(op.scope, env, current, abort.signal);
        }
        if (!current()) return;
        if (
          !belongs(binding, op.scope, id) ||
          binding.dispatchClosed ||
          !binding.snapshot.allowedTools.some((name) => name === op.reply.toolName)
        )
          throw Error("Original workspace binding unavailable");
        const request = parseToolSandboxOperationRequest({
          operation: "tool.execute",
          type: "tool_sandbox.operation",
          toolBrokerProtocolVersion: 1,
          activationId: id,
          toolName: op.reply.toolName,
          toolCallId: op.reply.toolCallId,
          operationId: op.operationId,
          args: op.args,
          timeoutMs: op.timeoutMs,
          maximumOutputBytes: op.maximumOutputBytes,
        });
        this.#rememberCancelTarget(key, binding.descriptor.target);
        submittedTo = binding;
        await this.ports.executor.submit(
          binding,
          {
            kind: "tool_command",
            scope: op.scope,
            toolCallId: "task:" + op.taskId,
            replyTopic: op.reply.topic,
            replyRecovery: op.reply,
            occurredAt: new Date().toISOString(),
            request,
          },
          source,
          current,
          op.previousWorkspaceInstance,
        );
      } catch (error) {
        if (current()) await this.ports.failed(op, error, submittedTo);
      }
    })()
      .catch(() => console.warn("workspace_tool.handoff_unconfirmed"))
      .finally(() => {
        if (this.#tails.get(writerKey) === done) this.#tails.delete(writerKey);
        this.#work.delete(key);
        this.#bytes -= bytes;
      });
    this.#tails.set(writerKey, done);
    this.#work.set(key, { abort, done });
    return true;
  }
  async close() {
    this.#closed = true;
    for (const { abort } of this.#work.values()) abort.abort();
    await Promise.all(
      [...this.#work.values()].map((p) => p.done).concat([...this.#cancels.values()]),
    );
    this.#cancelTargets.clear();
  }
}
function belongs(b: SandboxBinding, s: Scope, id: string) {
  const a = b.snapshot.assignment,
    x = parseExecutionReference(a.executionReference);
  return (
    b.bindingId === id &&
    a.tenantId === s.tenantId &&
    a.sessionId === s.sessionId &&
    executionWorkId(a) === s.turnId &&
    a.turnId === s.turnId &&
    x.runId === s.turnId &&
    x.leaseId === s.writerId &&
    x.fencingToken === s.fencingToken
  );
}
