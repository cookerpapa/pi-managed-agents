import { it, expect, vi } from "vitest";
import { randomUUID } from "node:crypto";
import { ToolRetentionCache } from "../src/tool-retention-cache.ts";
import type { ToolRetentionTarget } from "@pi-cloud/protocol";

it("coalesces an admission burst by allocation and renews only after confirmed headroom", async () => {
  const tenantId = randomUUID(),
    x = { tenantId, id: randomUUID() },
    y = { tenantId, id: randomUUID() };
  let now = 0;
  const confirm = vi.fn(async (targets: ToolRetentionTarget[]) =>
    targets.map((t) => ({ ...t, reuseMs: 60000 - (now % 60000) })),
  );
  const cache = new ToolRetentionCache(confirm, () => now);
  await expect(Promise.all([cache.admit(x), cache.admit(y), cache.admit(x)])).resolves.toEqual([
    true,
    true,
    true,
  ]);
  expect(confirm).toHaveBeenCalledTimes(1);
  expect(confirm.mock.calls[0]?.[0]).toEqual([x, y]);
  for (const time of [15000, 16000, 17000, 60000]) {
    now = time;
    expect(await cache.admit(x)).toBe(true);
  }
  expect(confirm).toHaveBeenCalledTimes(1);
  now = 75000;
  expect(await cache.admit(x)).toBe(true);
  expect(confirm).toHaveBeenCalledTimes(2);
});

it("rechecks callers that arrived after the acknowledged coverage, and keeps no proof on error or eviction", async () => {
  const x = { tenantId: randomUUID(), id: randomUUID() },
    y = { ...x, id: randomUUID() };
  let now = 0;
  const reply = Promise.withResolvers<{ tenantId: string; id: string; reuseMs: number }[]>();
  const confirm = vi
    .fn(async (targets: ToolRetentionTarget[]) => targets.map((t) => ({ ...t, reuseMs: 1000 })))
    .mockImplementationOnce(() => reply.promise);
  const cache = new ToolRetentionCache(confirm, () => now, 1);
  const first = cache.admit(x);
  await Promise.resolve();
  now = 1500;
  const second = cache.admit(x);
  reply.resolve([{ ...x, reuseMs: 1000 }]);
  expect(await first).toBe(true);
  expect(await second).toBe(true);
  expect(confirm).toHaveBeenCalledTimes(2);
  await cache.admit(y);
  confirm.mockRejectedValueOnce(Error("lost acknowledgement"));
  await expect(cache.admit(x)).rejects.toThrow("lost acknowledgement");
  confirm.mockResolvedValueOnce([]);
  expect(await cache.admit(x)).toBe(false);
  expect(await cache.admit(x)).toBe(true);
  expect(confirm).toHaveBeenCalledTimes(6);
});
