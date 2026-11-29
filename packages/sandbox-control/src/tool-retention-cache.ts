import {
  RESOURCE_RETENTION_BATCH_SIZE,
  type ToolRetentionTarget,
  type ToolRetentionCoverage,
} from "@pi-cloud/protocol";

type Pending = {
  target: ToolRetentionTarget;
  started: number;
  result: Promise<boolean>;
  resolve(value: boolean): void;
  reject(error: unknown): void;
};
const key = (t: ToolRetentionTarget) => t.tenantId + "/" + t.id;

// Cache only the headroom above a full retention window. Measuring from before
// the RPC makes transit time conservative even when the two hosts' clocks differ.
export class ToolRetentionCache {
  readonly #covered = new Map<string, number>();
  readonly #pending = new Map<string, Pending>();
  readonly #queue = new Set<Pending>();
  #scheduled = false;
  constructor(
    readonly confirm: (targets: ToolRetentionTarget[]) => Promise<ToolRetentionCoverage>,
    readonly now = () => performance.now(),
    readonly capacity = 4096,
  ) {}
  async admit(target: ToolRetentionTarget): Promise<boolean> {
    const id = key(target),
      at = this.now();
    for (;;) {
      const until = this.#covered.get(id);
      if (until !== undefined) {
        this.#covered.delete(id);
        if (until >= at) {
          this.#covered.set(id, until);
          return true;
        }
      }
      let work = this.#pending.get(id);
      if (!work) {
        if (this.#pending.size >= this.capacity)
          throw Error("Tool retention admission at capacity");
        const { promise, resolve, reject } = Promise.withResolvers<boolean>();
        work = { target, started: Infinity, result: promise, resolve, reject };
        this.#pending.set(id, work);
        this.#queue.add(work);
        if (!this.#scheduled) {
          this.#scheduled = true;
          queueMicrotask(() => this.#flush());
        }
      }
      if (!(await work.result)) return false;
      if (at <= work.started) return true;
    }
  }
  #flush() {
    this.#scheduled = false;
    const queued = [...this.#queue];
    this.#queue.clear();
    for (let i = 0; i < queued.length; i += RESOURCE_RETENTION_BATCH_SIZE)
      void this.#batch(queued.slice(i, i + RESOURCE_RETENTION_BATCH_SIZE));
  }
  async #batch(batch: Pending[]) {
    try {
      const start = this.now();
      for (const p of batch) p.started = start;
      const confirmed = new Map(
        (await this.confirm(batch.map((p) => p.target))).map((r) => [key(r), r.reuseMs]),
      );
      for (const p of batch) {
        const id = key(p.target),
          ms = confirmed.get(id);
        if (ms !== undefined) {
          this.#covered.delete(id);
          if (this.#covered.size >= this.capacity)
            this.#covered.delete(this.#covered.keys().next().value!);
          this.#covered.set(id, start + ms);
        }
        p.resolve(ms !== undefined);
      }
    } catch (error) {
      for (const p of batch) p.reject(error);
    } finally {
      for (const p of batch) this.#pending.delete(key(p.target));
    }
  }
}
