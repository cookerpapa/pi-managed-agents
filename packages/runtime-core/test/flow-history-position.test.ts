import { expect, it } from "vitest";
import { encodeFlowPosition, decodeFlowPosition } from "../src/flow-history-position.ts";
it("identifies a row reached via a JSONB schedule projection and via message pagination with the same cursor", () => {
  const session = "20000000-0000-4000-8000-000000000001",
    source = "30000000-0000-4000-8000-000000000001";
  const page = {
    version: 3 as const,
    session,
    window: session,
    source,
    kind: "message" as const,
    seq: "13",
    ordinal: 2,
  };
  const viaSchedule = {
    version: 3 as const,
    kind: "message" as const,
    session,
    seq: "13",
    source,
    window: session,
    ordinal: 2,
  };
  expect(encodeFlowPosition(viaSchedule)).toBe(encodeFlowPosition(page));
  expect(decodeFlowPosition(encodeFlowPosition(page), session)).toEqual(page);
});
