import { createHash } from "node:crypto";
import type {
  AcceptedToolCommand,
  GrantedWorkspaceTool,
  ToolEnvironmentRequest,
  ToolExecutionFailureData,
} from "@pi-cloud/protocol";
import {
  executionWorkId,
  readSessionTurnScope,
  parseToolSandboxOperationRequest,
} from "@pi-cloud/protocol";
import { executionTargetId, type SandboxExecutionTarget } from "./sandbox-execution.ts";
import type { SandboxBinding } from "./sandbox-bindings.ts";
import type { SandboxToolExecutor } from "./tool-executor.ts";
import { GuestExecutionRejected } from "./guest-runtime-client.ts";
import type { workspaceHandoffStore } from "./workspace-handoff-store.ts";

// The binding key lives exclusively on the execution side. Management maps it
// to a physical allocation; a cancel can reconstruct it without touching create.
export function workspaceToolBindingId(scope: AcceptedToolCommand["scope"]) {
  const bytes = createHash("sha256")
    .update(JSON.stringify(["pma.workspace-tool", scope.tenantId, scope.turnId]))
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
  handoffs?: ReturnType<typeof workspaceHandoffStore>;
  refusal?: (op: Execute, error: unknown) => Promise<ToolExecutionFailureData>;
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
  offer(grant: GrantedWorkspaceTool, bytes: number): boolean {
    const pending = this.#enqueue(grant, bytes);
    if (!pending) return false;
    void pending.catch(() =>
      console.warn(
        grant.operation.action === "cancel"
          ? "workspace_tool.cancel_unconfirmed"
          : "workspace_tool.handoff_unconfirmed",
      ),
    );
    return true;
  }

  // The observer waits through admission at the fixed Guest. A normal
  // execution can keep running after this promise resolves.
  async handoff(grant: GrantedWorkspaceTool, bytes: number): Promise<void> {
    const pending = this.#enqueue(grant, bytes);
    if (pending) {
      await pending;
    } else if (grant.operation.action === "execute") {
      if (grant.confirmedHandoff) throw new Error("Workspace handoff could not start");
      await this.ports.failed(
        { ...grant.operation, scope: readSessionTurnScope(grant.operation.scope) },
        new Error("Workspace handoff was not admitted"),
      );
    } else {
      throw new Error("Workspace cancellation was not admitted");
    }
  }

  #enqueue(
    { source, operation, confirmedHandoff }: GrantedWorkspaceTool,
    bytes: number,
  ): Promise<void> | undefined {
    const op = { ...operation, scope: readSessionTurnScope(operation.scope) };
    const { observation } = source;
    if (
      observation &&
      (observation.tenantId !== op.scope.tenantId || observation.sessionId !== op.scope.sessionId)
    )
      throw new Error("Workspace handoff belongs to another Session");
    const key = JSON.stringify([
      op.scope.tenantId,
      op.scope.turnId,
      op.scope.writerId,
      op.operationId,
    ]);
    const id = workspaceToolBindingId(op.scope);
    if (this.#closed) return;
    if (op.action === "cancel") {
      this.#work.get(key)?.abort.abort();
      const cancelling = this.#cancels.get(key);
      if (cancelling) return cancelling;
      if (this.#cancels.size >= maxPending) return;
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
      })().finally(() => this.#cancels.delete(key));
      this.#cancels.set(key, done);
      return done;
    }
    const work = this.#work.get(key);
    if (work) return work.done;
    if (confirmedHandoff && (!observation || !this.ports.handoffs))
      throw new Error("Confirmed Workspace handoff is unavailable");
    const observed = confirmedHandoff ? { source, operation: op } : undefined;
    if (!observed && this.#cancelTargets.has(key)) return Promise.resolve();
    if (
      this.#work.size >= maxPending ||
      this.#bytes + bytes > maxBytes ||
      Date.now() >= op.reply.deadlineAt
    )
      return;
    const abort = new AbortController();
    const current = () =>
      !this.#closed && !abort.signal.aborted && Date.now() < op.reply.deadlineAt;
    const canPrepare = () => {
      const active = current();
      if (!active && observation) throw Error("Workspace handoff ended before admission");
      return active;
    };
    this.#bytes += bytes;
    const previous = this.#tails.get(id);
    const done = (async () => {
      let submittedTo: SandboxBinding | undefined;
      let pinned: string | undefined;
      try {
        await previous?.catch(() => {});
        if (!canPrepare()) return;
        const pending = observed ? await this.ports.handoffs!.pending(observed) : undefined;
        if (observed && !pending) throw new Error("Workspace handoff is no longer pending");
        let binding = await this.ports.original(op.scope, id, true);
        if (!canPrepare()) return;
        if (!binding) {
          if (pending?.guest_key) throw new Error("The original Guest binding is unavailable");
          const env = await this.ports.environment(op, id);
          if (!canPrepare()) return;
          if (!env.allowedTools.some((name) => name === op.reply.toolName))
            throw Error("Tool not granted");
          binding = await this.ports.ensure(op.scope, env, current, abort.signal);
        }
        if (!canPrepare()) return;
        if (
          !belongs(binding, op.scope, id) ||
          binding.dispatchClosed ||
          !binding.snapshot.allowedTools.some((name) => name === op.reply.toolName)
        )
          throw Error("Original workspace binding unavailable");
        const target = binding.descriptor.target;
        const guestKey = JSON.stringify([
          binding.bindingId,
          binding.snapshot.physicalActivationId,
          executionTargetId(target),
          target.bootId,
        ]);
        if (pending?.guest_key && pending.guest_key !== guestKey)
          throw new Error("Workspace handoff cannot change Guest");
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
          observed
            ? async () => {
                if (!(await this.ports.handoffs!.pin(observed, guestKey)))
                  throw new Error("Workspace handoff could not pin its Guest");
                pinned = guestKey;
              }
            : undefined,
        );
      } catch (error) {
        if (observed) {
          if (
            !pinned ||
            (error instanceof GuestExecutionRejected && error.code === "execution_not_started")
          ) {
            const failure = (await this.ports.refusal?.(op, error)) ?? {
              code: "tool_execution_not_started",
              effect: "not_started",
              message: "The Workspace tool was not started.",
            };
            await this.ports.handoffs!.refuse(observed, failure, pinned);
          }
          throw error;
        }
        if (current()) await this.ports.failed(op, error, submittedTo);
        else if (observation) throw error;
      }
    })().finally(() => {
      if (this.#tails.get(id) === done) this.#tails.delete(id);
      this.#work.delete(key);
      this.#bytes -= bytes;
    });
    this.#tails.set(id, done);
    this.#work.set(key, { abort, done });
    return done;
  }
  async close() {
    this.#closed = true;
    for (const { abort } of this.#work.values()) abort.abort();
    await Promise.allSettled(
      [...this.#work.values()].map((p) => p.done).concat([...this.#cancels.values()]),
    );
    this.#cancelTargets.clear();
  }
}
function belongs(b: SandboxBinding, s: Scope, id: string) {
  const a = b.snapshot.assignment;
  return (
    b.bindingId === id &&
    a.tenantId === s.tenantId &&
    a.sessionId === s.sessionId &&
    executionWorkId(a) === s.turnId &&
    a.turnId === s.turnId
  );
}
