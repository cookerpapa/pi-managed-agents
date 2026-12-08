import { parsePackedToolResultPayload } from "@pi-cloud/protocol";
import { setTimeout as delay } from "node:timers/promises";

function failure(text) {
  return { isError: true, result: { content: [{ type: "text", text }] } };
}

export class ObservedToolExecution {
  #pending = new Set();
  #shutdown = new AbortController();

  constructor({ host, publish, onError, maximum = 1024 }) {
    Object.assign(this, { host, publish, onError, maximum });
  }

  async handoff(fact) {
    if (fact.kind === "workspace") {
      const command =
        fact.command.operation.action === "execute"
          ? { ...fact.command, confirmedHandoff: true }
          : fact.command;
      if (!(await this.host.workspace(command))) throw Error("Workspace handoff unconfirmed");
      return;
    }
    if (fact.kind !== "hosted-tool") throw Error("Unsupported observed tool");
    const { command } = fact;
    const deadline = command.replyRecovery?.deadlineAt ?? Date.now() + 300_000;
    const remaining = deadline - Date.now();
    if (remaining <= 0 || this.#pending.size >= this.maximum) {
      await this.#reply(
        command,
        failure("tool_unavailable: The invocation could not start within its dispatch budget."),
        deadline,
      );
      return;
    }
    const signal = AbortSignal.any([
      this.#shutdown.signal,
      AbortSignal.timeout(Math.min(remaining, 300_000)),
    ]);
    const sent = Promise.withResolvers();
    const work = (async () => {
      let outcome;
      try {
        outcome = await this.host.execute(command, signal, sent.resolve);
      } catch {
        outcome = failure(
          "tool_result_unknown: The tool result could not be confirmed. Inspect effects before repeating the operation.",
        );
      }
      await this.#reply(command, outcome, deadline);
    })()
      .catch(this.onError)
      .finally(() => {
        this.#pending.delete(work);
        sent.resolve();
      });
    this.#pending.add(work);
    // A known pre-send refusal releases the loop after its reply. Once the
    // network or trusted handler has begun, the final result is independent.
    await sent.promise;
  }

  async #reply(command, outcome, deadline) {
    const result = parsePackedToolResultPayload(
      "packed" in outcome
        ? outcome.packed
        : {
            toolName: command.replyMode === "hostcall" ? "subagent-control" : command.toolName,
            toolCallId: command.nativeCallId,
            isError: outcome.isError ?? false,
            result: outcome.result,
          },
    );
    const reply = {
      kind: "tool_result",
      operationId: command.operationId,
      sequence: 1,
      result,
    };
    return this.#publish(command.replyTopic, reply, deadline);
  }

  async workspaceFailure(fact, failure) {
    const { operation } = fact.command;
    return this.#publish(
      operation.reply.topic,
      {
        kind: "execution_failure",
        operationId: operation.operationId,
        sequence: 1,
        toolName: operation.reply.toolName,
        toolCallId: operation.reply.toolCallId,
        failure,
      },
      operation.reply.deadlineAt,
    );
  }

  async #publish(topic, reply, deadline) {
    for (;;) {
      try {
        await this.publish(topic, reply);
        return;
      } catch (error) {
        const remaining = deadline - Date.now();
        if (remaining <= 0 || this.#shutdown.signal.aborted) throw error;
        await delay(Math.min(remaining, 1000), undefined, { signal: this.#shutdown.signal });
        if (Date.now() >= deadline) throw error;
      }
    }
  }

  async close() {
    this.#shutdown.abort(Error("Session observation service closed"));
    await Promise.allSettled(this.#pending);
  }
}
