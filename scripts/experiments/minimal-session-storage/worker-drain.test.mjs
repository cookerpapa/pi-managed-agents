import { it, expect, vi } from "vitest";
import { WorkerDrain } from "../../serving/independent-session/worker-drain.mjs";
it("drains healthy siblings and retires a wedged boot by the deadline", async () => {
  vi.useFakeTimers();
  try {
    for (const siblingDone of [true, false]) {
      const quarantine = vi.fn(),
        terminate = vi.fn();
      const drain = new WorkerDrain({ abortGraceMs: 100, drainMs: 1000, quarantine, terminate });
      const hung = new AbortController(),
        healthy = new AbortController(),
        short = new AbortController();
      drain.track("hung", hung.signal);
      const finish = drain.track("healthy", healthy.signal);
      const clean = drain.track("short", short.signal);
      short.abort();
      clean();
      await vi.advanceTimersByTimeAsync(5000);
      expect(quarantine).not.toHaveBeenCalled();
      hung.abort();
      await vi.advanceTimersByTimeAsync(100);
      expect(quarantine).toHaveBeenCalledTimes(1);
      await vi.advanceTimersByTimeAsync(999);
      expect(terminate).not.toHaveBeenCalled();
      if (siblingDone) finish();
      else await vi.advanceTimersByTimeAsync(1);
      expect(terminate).toHaveBeenCalledTimes(1);
      finish();
    }
  } finally {
    vi.useRealTimers();
  }
});
