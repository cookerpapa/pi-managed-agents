import { parsePackedToolResultPayload } from "@pi-cloud/protocol";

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
      if (!(await this.host.workspace(fact.command))) throw Error("Workspace handoff unconfirmed");
      return;
    }
    if (fact.kind !== "hosted-tool") throw Error("Unsupported observed tool");
    const { command } = fact;
    const remaining = command.replyRecovery
      ? command.replyRecovery.deadlineAt - Date.now()
      : 300_000;
    if (remaining <= 0 || this.#pending.size >= this.maximum) {
      await this.#reply(
        command,
        failure("tool_unavailable: The invocation could not start within its dispatch budget."),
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
      await this.#reply(command, outcome);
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

  async #reply(command, outcome) {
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
    await this.publish(command.replyTopic, {
      kind: "tool_result",
      operationId: command.operationId,
      sequence: 1,
      result,
    });
  }

  async close() {
    this.#shutdown.abort(Error("Session observation service closed"));
    await Promise.allSettled(this.#pending);
  }
}
