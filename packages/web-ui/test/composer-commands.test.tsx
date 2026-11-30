import { expect, it } from "vitest";
import { renderToStaticMarkup } from "react-dom/server";
import { parseComposerCommand, composerCommandSuggestions } from "../src/composer-commands.ts";
import { ConversationTurn } from "../src/ConversationTurn.tsx";
import {
  createInitialSessionView,
  sessionViewReducer,
  type TurnView,
} from "@pi-cloud/session-client";
import { parseConversationCompactResource } from "@pi-cloud/protocol";
import { CompactStatus, ConversationStatus } from "../src/ConversationStatus.tsx";

it("intercepts only complete command tokens and preserves instructions", () => {
  expect(parseComposerCommand("/usage")).toBeUndefined();
  expect(parseComposerCommand("/status")).toEqual({ kind: "status" });
  expect(parseComposerCommand("/status extra")).toEqual({ kind: "invalid", command: "status" });
  expect(parseComposerCommand(" /compact 保留 API\n和待办 ")).toEqual({
    kind: "compact",
    instructions: "保留 API\n和待办",
  });
  expect(parseComposerCommand("/usage extra")).toBeUndefined();
  for (const text of [
    "/home/user/project",
    "/compact/file",
    "请解释 /compact",
    "```\n/compact\n```",
    "/compactly",
  ])
    expect(parseComposerCommand(text)).toBeUndefined();
  expect(composerCommandSuggestions("/")).toEqual(["status", "compact"]);
  expect(composerCommandSuggestions("/com")).toEqual(["compact"]);
  expect(composerCommandSuggestions("/compact keep this")).toEqual([]);
});
it("renders a compact operation without a user or assistant message bubble", () => {
  const turn: TurnView = {
    runId: "run",
    turnId: "turn",
    mailboxPosition: 1,
    prompt: "",
    acceptedAt: null,
    status: "completed",
    items: [],
    startedSequence: 1,
    terminalSequence: 3,
    stopReason: "compact_no_op",
    failure: null,
    cancellation: null,
    operation: { kind: "compact", state: "no_op" },
  };
  const markup = renderToStaticMarkup(<ConversationTurn turn={turn} />);
  expect(markup).toContain("/compact");
  expect(markup).not.toContain("product-user-message");
  expect(markup).not.toContain("product-assistant-message");
});
it("does not create another displayed Run for an active compact receipt", () => {
  const state = createInitialSessionView();
  expect(
    sessionViewReducer(state, {
      type: "compact.accepted",
      compact: {
        commandId: "command",
        sessionId: "session",
        runId: "run",
        turnId: "turn",
        initialOperation: false,
        state: "summarizing",
        acceptedAt: new Date().toISOString(),
        nativeSequence: 1,
        replayed: false,
      },
    }),
  ).toBe(state);
});
it("shows the context estimate and window for the selected conversation", () => {
  const status = renderToStaticMarkup(
    <ConversationStatus
      loading={false}
      error={false}
      onRefresh={() => {}}
      onClose={() => {}}
      value={{
        sessionId: "session",
        observedAt: new Date().toISOString(),
        model: { provider: "p", modelId: "m" },
        context: {
          estimatedTokens: 200,
          window: 1000,
          compactThreshold: 900,
          method: "structural",
        },
      }}
    />,
  );
  expect(status).toContain("1,000");
  expect(status).toContain("200");
  expect(status).not.toContain("CLIProxyAPI");
});

it("shows a pending command before the claim and only creates a maintenance Turn once it has an identity", () => {
  const id = "10000000-0000-4000-8000-000000000001",
    sessionId = "10000000-0000-4000-8000-000000000002",
    turnId = "10000000-0000-4000-8000-000000000003";
  const command = parseConversationCompactResource({
    commandId: id,
    sessionId,
    initialOperation: true,
    turnId: null,
    runId: null,
    state: "queued",
    acceptedAt: "2026-11-30T12:00:00.000Z",
    nativeSequence: 0,
    replayed: false,
  });
  const state = {
    ...createInitialSessionView(),
    session: { sessionId } as NonNullable<ReturnType<typeof createInitialSessionView>["session"]>,
  };
  expect(
    sessionViewReducer(state, { type: "compact.accepted", compact: command }).turns,
  ).toHaveLength(0);
  expect(renderToStaticMarkup(<CompactStatus state={command.state} />)).toContain("/compact");
  expect(() => parseConversationCompactResource({ ...command, turnId })).toThrow();
  expect(() => parseConversationCompactResource({ ...command, state: "applied" })).toThrow();
  const applied = sessionViewReducer(state, {
    type: "compact.accepted",
    compact: { ...command, turnId, runId: turnId, state: "no_op" },
  });
  expect(applied.turns).toHaveLength(1);
  expect(applied.turns[0]).toMatchObject({
    turnId,
    runId: turnId,
    prompt: "",
    operation: { kind: "compact", state: "no_op" },
  });
});
