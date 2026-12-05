import { expect, it } from "vitest";
import { encodeFlowPosition, decodeFlowPosition } from "../src/flow-history-position.ts";
it("identifies a row reached via a JSONB schedule projection and via message pagination with the same cursor", () => {
  const session = "20000000-0000-4000-8000-000000000001",
    source = "30000000-0000-4000-8000-000000000001";
  const page = {
    version: 4 as const,
    session,
    window: session,
    source,
    topic: "pma.segment.test",
    partition: 1,
    offset: "13",
    slot: 2,
  };
  const viaSchedule = {
    version: 4 as const,
    topic: "pma.segment.test",
    partition: 1,
    session,
    offset: "13",
    source,
    window: session,
    slot: 2,
  };
  expect(encodeFlowPosition(viaSchedule)).toBe(encodeFlowPosition(page));
  expect(decodeFlowPosition(encodeFlowPosition(page), session)).toEqual(page);
});

it("keeps a native row and interrupted text in distinct slots and enforces the Session scope", () => {
  const session = "20000000-0000-4000-8000-000000000001",
    source = "30000000-0000-4000-8000-000000000003";
  const row = {
    version: 4 as const,
    session,
    window: session,
    source,
    topic: "pma.segment.test",
    partition: 2,
    offset: "101",
    slot: 0,
  };
  for (const slot of [0, 1, 2147483647]) {
    const token = encodeFlowPosition({ ...row, slot });
    expect(decodeFlowPosition(token, session)).toEqual({ ...row, slot });
    expect(() => decodeFlowPosition(token, source)).toThrow();
  }
  for (const invalid of [
    { slot: -1 },
    { slot: 2147483648 },
    { offset: "-1" },
    { partition: -1 },
    { version: 3 },
  ]) {
    const token = Buffer.from(JSON.stringify({ ...row, ...invalid })).toString("base64url");
    expect(() => decodeFlowPosition(token, session)).toThrow();
  }
});
