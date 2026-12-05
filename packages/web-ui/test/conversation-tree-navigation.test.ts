import { describe, expect, it } from "vitest";
import { selectConversationNavigationTarget } from "../src/ConversationTreeNavigator.tsx";

describe("conversation tree navigation targets", () => {
  it("matches a positioned entry only within its visible Flow", () => {
    const old = { row: "other flow" },
      right = { row: "selected flow" };
    const entries = new Map([["7", old]]),
      target = { entryId: "7", position: "window/source/7" };
    expect(
      selectConversationNavigationTarget(entries, new Map([[target.position, right]]), target),
    ).toBe(right);
    expect(selectConversationNavigationTarget(entries, new Map(), target)).toBeUndefined();
  });
  it("prefers an inherited Pi entry anchor over the Child Turn fallback", () => {
    const inherited = { kind: "inherited" };
    const childTurn = { kind: "turn" };
    expect(
      selectConversationNavigationTarget(
        new Map([["entry-1", inherited]]),
        new Map([["turn-1", childTurn]]),
        { entryId: "entry-1", turnId: "turn-1" },
      ),
    ).toBe(inherited);
  });

  it("does not jump to another visible fragment of a long Run", () => {
    const childTurn = { kind: "turn" };
    expect(
      selectConversationNavigationTarget(new Map(), new Map([["turn-1", childTurn]]), {
        entryId: "entry-missing",
        turnId: "turn-1",
      }),
    ).toBeUndefined();
  });
});
