import { afterEach, expect, it, vi } from "vitest";
import { projectorClientId } from "../../../packages/runtime-core/src/projector-address.ts";
import { pullProjectionBounds } from "./projection-bounds.mjs";

afterEach(() => vi.unstubAllGlobals());

it("keeps only bounds from the current PG boot and the unchanged Kafka owner", async () => {
  const topic = "test-session-topic";
  const a = projectorClientId("http://projector-a/");
  const b = projectorClientId("http://projector-b/");
  const stable = { partition: 1, assignment: "current-a", throughControlOffset: "102" };
  const snapshot = (host) =>
    host === "projector-a"
      ? { databaseStart: "100", partitions: [{ partition: 0 }, stable, { partition: 3 }] }
      : { databaseStart: "99", partitions: [{ partition: 2 }] };
  const request = vi.fn(async (url, options) => {
    expect(url.pathname).toBe("/internal/session/seal-bounds");
    expect(options.redirect).toBe("error");
    return Response.json({ topic, ...snapshot(url.hostname) });
  });
  vi.stubGlobal("fetch", request);
  const log = {
    partitionOwners: vi
      .fn()
      .mockResolvedValueOnce(
        new Map([
          [0, a],
          [1, a],
          [2, b],
        ]),
      )
      .mockResolvedValueOnce(
        new Map([
          [0, b],
          [1, a],
          [2, b],
          [3, a],
        ]),
      ),
  };
  const pool = { query: vi.fn().mockResolvedValue({ rows: [{ started: "100" }] }) };
  const bound = await pullProjectionBounds({
    log,
    pool,
    topic,
    token: "fixture-token",
    signal: new AbortController().signal,
  });
  expect(bound).toEqual({ topic, databaseStart: "100", partitions: [stable] });
  expect(request).toHaveBeenCalledTimes(2);
  expect(log.partitionOwners.mock.calls).toEqual([[topic + "-projector"], [topic + "-projector"]]);
});
