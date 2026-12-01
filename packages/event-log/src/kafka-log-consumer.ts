import { KafkaPartitionReader } from "./kafka-partition-reader.ts";
import { KafkaPublicationWriter } from "./kafka-publication-writer.ts";
import kafkaNative from "@confluentinc/kafka-javascript";
import type { KafkaJS as KafkaTypes } from "@confluentinc/kafka-javascript";
import { operationalLog } from "@pi-cloud/observability";
const { KafkaJS, CODES } = kafkaNative;

export type KafkaPartitionBounds = Readonly<{ partition: number; low: bigint; high: bigint }>;

export type KafkaLogRecord<T> = Readonly<{
  fact: T;
  topic: string;
  partition: number;
  offset: bigint;
}>;

export type KafkaLogConsumerOptions<T> = {
  decode(value: string | Buffer): T;
  brokers: readonly string[];
  clientId: string;
  groupId: string;
  topic: string;
  commitMessages?: boolean;
  /** Drain immediately available native records in one bounded callback. */
  batchRead?: boolean;
  nativeQueuePartitions?: number;
  /** Synchronously materialize a ready prefix before any per-record handler
   * or progress acknowledgement. Return its length, ending at the first
   * externally observable barrier. A retry first isolates the failing record.
   * With effectPrefixLimit, the callback may await one grant after projecting
   * its admissible prefix and return that exact length. Individual handlers
   * still run; offsets covered by the grant cannot gain a second permission. */
  prepareReady?(
    records: readonly KafkaLogRecord<T>[],
    current: () => boolean,
    grantPrefix?: (count: number) => Promise<number>,
  ): Promise<number>;
  /** Opt-in. Grant a projected prefix once, returning the first newly granted index.
   * On revocation or a fully covered replay the returned index equals the count. */
  effectPrefixLimit?: number;
  /** Boot-local callback delivery only; never a durable projection recovery cursor. */
  resumeFromMemory?: boolean;
  /** Include completed delivery as well as the durable projection recovery floor. */
  groupRecovery?: boolean;
  /** Preserve a monotonic effect-dispatch boundary even when projection replay rewinds. */
  orderedEffects?: boolean;
  /** Owner discovery uses the composition's existing Admin metadata adapter. */
  readPartitionOwners?(): Promise<ReadonlyMap<number, string>>;
  /** This group uses incremental native assignments from its first member. */
  cooperative?: boolean;
  independentSessionLog?: boolean;
  onReset?(): void;
  onRevoked?(partitions?: readonly number[]): void;
  onAssigned?(partitions: readonly number[], current: () => boolean): Promise<void>;
  replayOffsets?(
    bounds: readonly KafkaPartitionBounds[],
    partitionCount: number,
  ): Promise<ReadonlyMap<number, bigint | Error>>;
  handler(
    record: KafkaLogRecord<T>,
    current?: () => boolean,
    commitBeforeEffect?: () => Promise<boolean>,
  ): Promise<void>;
};

/** Bounded native/adapter prefetch preserves partition-ordered delivery.
 * A failed record pauses/seeks ONLY its partition and returns the batch worker. */
export class KafkaLogConsumer<T> {
  readonly #options: KafkaLogConsumerOptions<T>;
  readonly #kafka: KafkaTypes.Kafka;
  #admin: KafkaTypes.Admin;
  #adminReady: Promise<void> | undefined;
  #run: Promise<void> | undefined;
  #wake: (() => void) | undefined;
  #closing = false;
  #ready = false;
  #epoch = 0;
  #rebalanceId = 0;
  readonly #terms = new Map<number, number>();
  #failure: unknown;
  readonly #processedOffsets = new Map<number, bigint>();
  readonly #committedOffsets = new Map<number, bigint>();
  readonly #initialTargets = new Map<number, bigint>();
  readonly #retries = new Map<number, { since: number; count: number; timer: NodeJS.Timeout }>();
  readonly #inflight = new Set<Promise<void>>();
  readonly #assigned = new Set<number>();
  readonly #blocked = new Map<number, Error>();
  #memberCache: { until: number; owners: Map<number, string> } | undefined;
  #membersLoading: Promise<ReadonlyMap<number, string>> | undefined;
  #reader: KafkaPartitionReader | undefined;
  readonly #publicationWriters = new Set<KafkaPublicationWriter>();

  constructor(options: KafkaLogConsumerOptions<T>) {
    if (
      options.effectPrefixLimit !== undefined &&
      (!options.orderedEffects ||
        !options.prepareReady ||
        !Number.isInteger(options.effectPrefixLimit) ||
        options.effectPrefixLimit < 1 ||
        options.effectPrefixLimit > 128)
    )
      throw new Error("Effect prefixes require ordered preparation with a limit of 1 to 128");
    if (options.orderedEffects && !options.groupRecovery)
      throw new Error("Ordered effects require durable group progress");
    if (
      options.resumeFromMemory &&
      (options.commitMessages !== false ||
        options.groupRecovery ||
        options.orderedEffects ||
        options.replayOffsets)
    )
      throw new Error(
        "Memory resume requires an uncommitted callback consumer without durable replay",
      );
    this.#options = options;
    this.#kafka = new KafkaJS.Kafka({
      kafkaJS: {
        brokers: [...options.brokers],
        clientId: options.clientId,
        logLevel: KafkaJS.logLevel.NOTHING,
      },
    });
    this.#admin = this.#kafka.admin();
  }

  async #bounds(): Promise<KafkaPartitionBounds[]> {
    if (!this.#adminReady) {
      const admin = this.#admin;
      this.#adminReady = admin.connect().catch(async (error) => {
        await admin.disconnect().catch(() => undefined);
        this.#admin = this.#kafka.admin();
        this.#adminReady = undefined;
        throw error;
      });
    }
    await this.#adminReady;
    // CreateTopics is acknowledged by the controller before every broker has
    // the new partition metadata. A fresh deployment must not fail in that gap.
    const deadline = Date.now() + 5000;
    let offsets: Awaited<ReturnType<KafkaTypes.Admin["fetchTopicOffsets"]>>;
    for (;;) {
      try {
        offsets = await this.#admin.fetchTopicOffsets(this.#options.topic, { isolationLevel: 1 });
        // librdkafka can return -1 sentinels while a newly created Topic is
        // propagating. They are not offsets: assigning -1 would mean END and
        // could silently skip accepted records.
        if (
          !offsets.length ||
          offsets.some((p) => {
            const low = BigInt(p.low ?? -1),
              high = BigInt(p.high ?? p.offset);
            return low < 0n || high < low;
          })
        )
          throw Object.assign(new Error("Kafka Topic bounds are not available yet"), {
            code: CODES.ERRORS.ERR_LEADER_NOT_AVAILABLE,
          });
        break;
      } catch (error) {
        const code = (error as { code?: number }).code;
        if (
          this.#closing ||
          Date.now() >= deadline ||
          (code !== CODES.ERRORS.ERR_UNKNOWN_TOPIC_OR_PART &&
            code !== CODES.ERRORS.ERR_LEADER_NOT_AVAILABLE &&
            code !== CODES.ERRORS.ERR__NOENT)
        )
          throw error;
        await new Promise((resolve) => setTimeout(resolve, 100));
      }
    }
    return offsets.map((p) => ({
      partition: p.partition,
      low: BigInt(p.low ?? 0),
      high: BigInt(p.high ?? p.offset),
    }));
  }

  async captureEndOffsets(): Promise<readonly bigint[]> {
    const bounds = await this.#bounds();
    const result: bigint[] = [];
    for (const b of bounds) {
      result[b.partition] = b.high;
      if (!this.#processedOffsets.has(b.partition)) this.#processedOffsets.set(b.partition, b.low);
    }
    return result;
  }

  async start(): Promise<void> {
    if (this.#run) throw new Error("Kafka consumer can only start once");
    this.#run = this.#runForever();
  }

  /** Re-read the external recovery store after its connection or durable head changes. */
  reloadRecoveryState(): void {
    if (this.#closing || !this.#options.groupRecovery || !this.#options.replayOffsets) return;
    this.#wake?.();
  }

  async #runForever(): Promise<void> {
    while (!this.#closing) {
      let restart!: () => void;
      let retired = false;
      const interrupted = new Promise<void>((resolve) => {
        restart = resolve;
        this.#wake = () => {
          if (!retired) {
            retired = true;
            this.#ready = false;
            this.#epoch++;
          }
          resolve();
        };
      });
      // The bounded reader reports background failure through this port. Never
      // leave an apparently connected consumer serving after its poller exits.
      const logger: KafkaTypes.Logger = {
        info() {},
        warn() {},
        debug() {},
        setLogLevel() {},
        namespace() {
          return this;
        },
        error: (message) => {
          if (retired || this.#closing) return;
          retired = true;
          this.#ready = false;
          this.#failure = new Error(String(message));
          operationalLog({
            service: "pi-cloud-kafka-consumer",
            level: "error",
            event: "consumer.failed",
            attributes: {
              reason: ["KafkaPausedPartitionDeliveryError", "LibrdKafkaError", "Error"].includes(
                String(message),
              )
                ? String(message)
                : "KafkaReaderError",
            },
          });
          restart();
        },
      };
      const consumer = new KafkaPartitionReader({
        brokers: this.#options.brokers,
        clientId: this.#options.clientId,
        groupId: this.#options.groupId,
        topic: this.#options.topic,
        cooperative: this.#options.cooperative === true,
        independentSessionLog: this.#options.independentSessionLog === true,
        batchRead: this.#options.batchRead === true,
        ...(this.#options.nativeQueuePartitions
          ? { nativeQueuePartitions: this.#options.nativeQueuePartitions }
          : {}),
        readyPrefixes: this.#options.prepareReady !== undefined,
        ...(this.#options.effectPrefixLimit
          ? { readyPrefixLimit: this.#options.effectPrefixLimit }
          : {}),
        logger,
        onPosition: (partition, offset) => {
          if (
            retired ||
            this.#closing ||
            !this.#ready ||
            !this.#assigned.has(partition) ||
            this.#blocked.has(partition) ||
            this.#retries.has(partition)
          )
            return;
          if (offset > (this.#processedOffsets.get(partition) ?? -1n))
            this.#processedOffsets.set(partition, offset);
        },
        rebalance: async (
          error: { code: number },
          assignments: Array<{ topic: string; partition: number; offset?: number }>,
          functions: {
            assign(value: Array<{ topic: string; partition: number; offset?: number }>): void;
            unassign(value: Array<{ topic: string; partition: number; offset?: number }>): void;
          },
        ) => {
          if (retired || this.#closing) {
            functions.unassign(assignments);
            return;
          }
          const cooperative = this.#options.cooperative === true;
          const assigning = error.code === CODES.ERRORS.ERR__ASSIGN_PARTITIONS;
          const rebalance = ++this.#rebalanceId;
          if (!cooperative) this.#epoch++;
          this.#memberCache = undefined;
          const retiredPartitions = cooperative
            ? assigning
              ? []
              : assignments.map((a) => a.partition)
            : [...new Set([...this.#assigned, ...this.#blocked.keys(), ...this.#terms.keys()])];
          if (!cooperative) this.#ready = false;
          for (const p of retiredPartitions) {
            this.#assigned.delete(p);
            this.#terms.delete(p);
            this.#blocked.delete(p);
            const retry = this.#retries.get(p);
            if (retry) clearTimeout(retry.timer);
            this.#retries.delete(p);
          }
          if (retiredPartitions.length || !cooperative)
            this.#options.onRevoked?.(cooperative ? retiredPartitions : undefined);
          const publicationRetirement = this.#retirePublicationWriters(
            cooperative ? retiredPartitions : undefined,
          );
          if (!assigning) {
            if (!cooperative) this.#options.onReset?.();
            functions.unassign(assignments);
            await publicationRetirement;
            return;
          }
          try {
            const currentAssignment = () =>
              !retired && !this.#closing && rebalance === this.#rebalanceId;
            await publicationRetirement;
            if (!cooperative) await Promise.allSettled([...this.#inflight]);
            if (!currentAssignment()) return;
            if (!cooperative) this.#options.onReset?.();
            for (const a of assignments) this.#terms.set(a.partition, rebalance);
            await this.#options.onAssigned?.(
              assignments.map((a) => a.partition),
              currentAssignment,
            );
            if (!currentAssignment()) return;
            const allBounds = await this.#bounds();
            if (!currentAssignment()) return;
            const bounds = allBounds.filter((b) =>
              assignments.some((a) => a.partition === b.partition),
            );
            const committed = this.#options.groupRecovery
              ? await this.#admin.fetchOffsets({
                  groupId: this.#options.groupId,
                  topics: [this.#options.topic],
                  requireStableOffsets: true,
                })
              : [];
            if (!currentAssignment()) return;
            const groupOffsets = new Map(
              committed.flatMap((t) =>
                t.partitions.map((p) => [p.partition, BigInt(p.offset)] as const),
              ),
            );
            for (const bound of bounds)
              this.#committedOffsets.set(bound.partition, groupOffsets.get(bound.partition) ?? -1n);
            consumer.seedCommitted(
              new Map(
                bounds.map((b) => [
                  b.partition,
                  (groupOffsets.get(b.partition) ?? -1n) < b.low
                    ? b.low
                    : groupOffsets.get(b.partition)!,
                ]),
              ),
            );
            const offsets: Map<number, bigint | Error> = this.#options.groupRecovery
              ? new Map(
                  bounds.map((b) => {
                    const saved = groupOffsets.get(b.partition) ?? -1n;
                    // Safe reclamation has already closed/projected this prefix.
                    // Completed group delivery can lag that reclaimed position.
                    const offset = saved < b.low ? b.low : saved;
                    return [
                      b.partition,
                      offset > b.high
                        ? new Error("Kafka group delivery position is outside retention")
                        : offset,
                    ] as const;
                  }),
                )
              : this.#options.resumeFromMemory
                ? new Map(
                    bounds.map((b) => {
                      const saved = this.#processedOffsets.get(b.partition) ?? b.low;
                      return [
                        b.partition,
                        saved > b.high
                          ? new Error("Kafka local delivery position is outside retention")
                          : saved < b.low
                            ? b.low
                            : saved,
                      ] as const;
                    }),
                  )
                : this.#options.replayOffsets
                  ? new Map(await this.#options.replayOffsets(bounds, allBounds.length))
                  : new Map(bounds.map((b) => [b.partition, b.low]));
            if (this.#options.groupRecovery && this.#options.replayOffsets) {
              const recovery = await this.#options.replayOffsets(bounds, allBounds.length);
              if (!currentAssignment()) return;
              for (const [partition, floor] of recovery) {
                const delivery = offsets.get(partition)!;
                offsets.set(
                  partition,
                  floor instanceof Error
                    ? floor
                    : delivery instanceof Error
                      ? delivery
                      : floor < delivery
                        ? floor
                        : delivery,
                );
              }
            }
            for (const b of bounds) {
              const offset = offsets.get(b.partition)!;
              if (offset instanceof Error) this.#blocked.set(b.partition, offset);
              // An impossible volatile cursor must survive reassignment. Erasing
              // it here would silently accept a reset/truncated Topic next time.
              if (!(offset instanceof Error) || !this.#options.resumeFromMemory)
                this.#processedOffsets.set(b.partition, offset instanceof Error ? b.low : offset);
              this.#initialTargets.set(b.partition, b.high);
            }
            if (!currentAssignment()) return;
            functions.assign(
              assignments.map((a) => ({
                ...a,
                offset: Number(
                  this.#blocked.has(a.partition)
                    ? bounds.find((b) => b.partition === a.partition)!.high
                    : offsets.get(a.partition),
                ),
              })),
            );
            const blocked = assignments
              .filter((a) => this.#blocked.has(a.partition))
              .map((a) => a.partition);
            if (blocked.length)
              consumer.pause([{ topic: this.#options.topic, partitions: blocked }]);
            for (const a of assignments)
              if (!this.#blocked.has(a.partition)) this.#assigned.add(a.partition);
            this.#failure = undefined;
            this.#ready = true;
          } catch (failure) {
            if (retired || this.#closing || rebalance !== this.#rebalanceId) return;
            // The native callback otherwise falls back to default assignment.
            // Never consume from an unverified recovery position after an error.
            functions.assign([]);
            this.#failure = failure;
            restart();
          }
        },
      });
      const progressing = new Map<number, Promise<void>>();
      const progressTimer = setInterval(() => {
        if (
          !this.#ready ||
          retired ||
          this.#closing ||
          (this.#options.commitMessages === false && !this.#options.orderedEffects)
        )
          return;
        const epoch = this.#epoch;
        for (const partition of this.#assigned) {
          if (progressing.has(partition)) continue;
          const task = this.#commitProgress(consumer, partition, epoch)
            .catch(() => {
              if (epoch === this.#epoch && !retired && !this.#closing)
                logger.error("Kafka progress commit failed");
            })
            .finally(() => {
              if (progressing.get(partition) === task) progressing.delete(partition);
            });
          progressing.set(partition, task);
        }
      }, 1000);
      progressTimer.unref();
      this.#reader = consumer;
      try {
        const partitions = (await this.#bounds()).length;
        await consumer.connect();
        await consumer.subscribe({ topics: [this.#options.topic] });
        await consumer.run({
          partitionsConsumedConcurrently: Math.max(1, partitions),
          eachBatchAutoResolve: false,
          eachBatch: (payload) => {
            const task = this.#batch(consumer, payload, this.#epoch);
            this.#inflight.add(task);
            void task.finally(() => this.#inflight.delete(task)).catch(() => undefined);
            return task;
          },
        });
        await interrupted;
      } catch (error) {
        this.#failure = error;
      } finally {
        clearInterval(progressTimer);
        retired = true;
        this.#ready = false;
        this.#epoch++;
        this.#memberCache = undefined;
        this.#terms.clear();
        this.#assigned.clear();
        this.#blocked.clear();
        this.#options.onRevoked?.();
        this.#options.onReset?.();
        for (const retry of this.#retries.values()) clearTimeout(retry.timer);
        this.#retries.clear();
        // Retire partition producers, including initialization. The reader
        // also joins group transactions borrowed by external Session seal
        // writers before disconnecting its native consumer.
        await this.#retirePublicationWriters();
        await consumer.disconnect().catch(() => undefined);
        await Promise.allSettled(progressing.values());
        if (this.#reader === consumer) this.#reader = undefined;
      }
      if (!this.#closing) await new Promise((resolve) => setTimeout(resolve, 250));
    }
  }

  async #commitProgress(
    consumer: KafkaPartitionReader,
    partition: number,
    epoch: number,
  ): Promise<void> {
    const term = this.#terms.get(partition);
    const offset = this.#processedOffsets.get(partition);
    if (offset === undefined || offset <= (this.#committedOffsets.get(partition) ?? -1n)) return;
    await consumer.commitOffset({
      topic: this.#options.topic,
      partition,
      offset: offset.toString(),
    });
    if (epoch !== this.#epoch || this.#closing || this.#terms.get(partition) !== term) return;
    if (offset > (this.#committedOffsets.get(partition) ?? -1n))
      this.#committedOffsets.set(partition, offset);
  }

  async #preparePrefix(
    ready: readonly KafkaLogRecord<T>[],
    current: () => boolean,
    grantThrough: (next: bigint) => Promise<boolean>,
  ) {
    const prepare = this.#options.prepareReady!;
    if (!this.#options.effectPrefixLimit) return prepare(ready, current);
    let open = true,
      requested = 0,
      pending: Promise<number> | undefined;
    const grantPrefix = (count: number) => {
      if (!open || requested || !Number.isInteger(count) || count < 1 || count > ready.length)
        throw new Error("Invalid dispatch prefix");
      for (let j = 1; j < count; j++)
        if (ready[j]!.offset !== ready[j - 1]!.offset + 1n)
          throw new Error("Noncontiguous dispatch prefix");
      requested = count;
      const before = this.#committedOffsets.get(ready[0]!.partition) ?? -1n;
      let first = 0;
      while (first < count && ready[first]!.offset < before) first++;
      pending = grantThrough(ready[count - 1]!.offset + 1n).then((granted) =>
        granted ? first : count,
      );
      void pending.catch(() => {}); // Always joined below, even if preparation throws.
      return pending;
    };
    let length: number;
    try {
      length = await prepare(ready, current, grantPrefix);
    } finally {
      open = false;
      await pending;
    }
    if (requested && length !== requested)
      throw new Error("Prepared length differs from granted prefix");
    return length;
  }

  async #batch(
    consumer: KafkaPartitionReader,
    payload: KafkaTypes.EachBatchPayload,
    epoch: number,
  ): Promise<void> {
    const { batch } = payload;
    if (this.#closing || epoch !== this.#epoch || payload.isStale() || !this.#ready) return;
    if (this.#blocked.has(batch.partition)) {
      consumer.pause([{ topic: batch.topic, partitions: [batch.partition] }]);
      consumer.seek({
        topic: batch.topic,
        partition: batch.partition,
        offset: batch.messages[0]!.offset,
      });
      return;
    }
    const current = () =>
      !this.#closing && epoch === this.#epoch && this.#ready && !payload.isStale();
    const decoded: KafkaLogRecord<T>[] = [];
    const at = (index: number) => {
      if (decoded[index]) return decoded[index]!;
      const m = batch.messages[index]!;
      if (m.value === null) throw new Error("AcceptedFact cannot be a Kafka tombstone");
      return (decoded[index] = {
        fact: this.#options.decode(m.value),
        topic: batch.topic,
        partition: batch.partition,
        offset: BigInt(m.offset),
      });
    };
    const grantThrough = async (next: bigint) => {
      if (!current()) return false;
      if (next <= (this.#committedOffsets.get(batch.partition) ?? -1n)) return false;
      await consumer.commitOffset({
        topic: batch.topic,
        partition: batch.partition,
        offset: next.toString(),
      });
      if (!current()) return false;
      this.#committedOffsets.set(batch.partition, next);
      return true;
    };
    let prepared = 0;
    for (const [i, message] of batch.messages.entries()) {
      if (this.#closing || epoch !== this.#epoch || payload.isStale() || !this.#ready) return;
      try {
        const record = at(i);
        if (this.#options.prepareReady && i === prepared) {
          const ready = [record];
          if (!this.#retries.has(batch.partition))
            for (
              let j = i + 1;
              j < batch.messages.length &&
              ready.length < (this.#options.effectPrefixLimit ?? Infinity);
              j++
            ) {
              // Settle the valid prefix before an undecodable successor stalls.
              try {
                ready.push(at(j));
              } catch {
                break;
              }
            }
          const length = await this.#preparePrefix(ready, current, grantThrough);
          if (!current()) return;
          if (!Number.isInteger(length) || length < 1 || length > ready.length)
            throw new Error("Invalid projected prefix length");
          prepared += length;
        }
        await this.#options.handler(
          record,
          current,
          this.#options.orderedEffects
            ? () => grantThrough(BigInt(message.offset) + 1n)
            : undefined,
        );
        if (epoch !== this.#epoch || payload.isStale()) return;
        payload.resolveOffset(message.offset);
        this.#processedOffsets.set(batch.partition, BigInt(message.offset) + 1n);
        const retry = this.#retries.get(batch.partition);
        if (retry) {
          clearTimeout(retry.timer);
          this.#retries.delete(batch.partition);
        }
      } catch (error) {
        if (this.#closing || epoch !== this.#epoch || payload.isStale()) return;
        const previous = this.#retries.get(batch.partition);
        const since = previous?.since ?? Date.now(),
          count = (previous?.count ?? 0) + 1;
        if (!previous)
          operationalLog({
            service: "pi-cloud-kafka-consumer",
            level: "error",
            event: "partition.stalled",
            attributes: { topic: batch.topic, partition: batch.partition },
          });
        consumer.pause([{ topic: batch.topic, partitions: [batch.partition] }]);
        consumer.seek({ topic: batch.topic, partition: batch.partition, offset: message.offset });
        const timer = setTimeout(
          () => {
            if (!this.#closing && epoch === this.#epoch)
              consumer.resume([{ topic: batch.topic, partitions: [batch.partition] }]);
          },
          Math.min(1000, 25 * 2 ** Math.min(count - 1, 6)),
        );
        timer.unref();
        this.#retries.set(batch.partition, { since, count, timer });
        break;
      }
    }
    // Ordinary progress is checkpointed by progressTimer. A successful handler
    // need not wait for that periodic RPC before its next ordered record.
  }

  statistics() {
    return (
      this.#reader?.statistics() ?? {
        records: 0,
        estimatedBytes: 0,
        queuedRecords: 0,
        peakRecords: 0,
        peakEstimatedBytes: 0,
        activePartitions: 0,
        pausedPartitions: 0,
        pendingOffsetCommits: 0,
      }
    );
  }

  checkHealth(): void {
    if (
      !this.#ready ||
      this.#failure !== undefined ||
      this.#blocked.size > 0 ||
      [...this.#retries.values()].some((r) => Date.now() - r.since > 5000)
    )
      throw new Error("Kafka AcceptedFact consumer is unhealthy");
  }

  async waitUntilAssigned(timeoutMs = 120_000): Promise<void> {
    const deadline = Date.now() + timeoutMs;
    while (!this.#closing && Date.now() < deadline) {
      if (this.#ready && this.#blocked.size === 0 && this.#assigned.size > 0) return;
      await new Promise((resolve) => setTimeout(resolve, 10));
    }
    throw new Error("Kafka consumer group assignment is unavailable", { cause: this.#failure });
  }

  async waitUntilInitialReplay(offsets: readonly bigint[], timeoutMs = 120_000): Promise<void> {
    const end = Date.now() + timeoutMs;
    while (!this.#closing && Date.now() < end) {
      if (
        this.#ready &&
        this.#blocked.size === 0 &&
        offsets.every((v, p) => (this.#processedOffsets.get(p) ?? 0n) >= v)
      )
        return;
      await new Promise((resolve) => setTimeout(resolve, 10));
    }
    throw new Error("Kafka replay did not reach its startup boundary");
  }

  async waitForAssignedReplay(timeoutMs = 120_000): Promise<void> {
    const until = Date.now() + timeoutMs;
    while (!this.#closing && Date.now() < until) {
      if (
        this.#ready &&
        !this.#blocked.size &&
        [...this.#assigned].every((p) => this.initialReplayComplete(p))
      )
        return;
      await new Promise((resolve) => setTimeout(resolve, 10));
    }
    throw new Error("Assigned Session partitions did not reach their startup boundaries");
  }

  initialReplayComplete(partition: number, through?: bigint): boolean {
    const target = this.#initialTargets.get(partition);
    return (
      this.ownsPartition(partition) &&
      !this.#blocked.has(partition) &&
      target !== undefined &&
      (this.#processedOffsets.get(partition) ?? 0n) >= target &&
      (through === undefined || (this.#processedOffsets.get(partition) ?? 0n) > through)
    );
  }
  async waitForPartition(partition: number, timeoutMs = 120_000, through?: bigint): Promise<void> {
    const end = Date.now() + timeoutMs;
    while (!this.#closing && Date.now() < end) {
      if (this.#blocked.has(partition)) throw this.#blocked.get(partition)!;
      if (this.initialReplayComplete(partition, through)) return;
      await new Promise((resolve) => setTimeout(resolve, 10));
    }
    throw new Error("Session partition replay is unavailable");
  }

  ownsPartition(partition: number): boolean {
    return this.#ready && this.#assigned.has(partition);
  }

  /** Fence an auxiliary materialization with this member, reusing only the
   * already confirmed dispatch offset. Never advance it for a cache write. */
  async commitSideOutput(
    partition: number,
    producer: import("@confluentinc/kafka-javascript").Producer,
    send: () => Promise<void>,
  ) {
    const reader = this.#reader;
    if (!reader || !this.ownsPartition(partition))
      throw Error("Side output partition is unavailable");
    await reader.commitPublication(partition, producer, send);
  }

  async openPublicationWriter(
    partition: number,
    current: () => boolean,
  ): Promise<KafkaPublicationWriter> {
    const reader = this.#reader,
      term = this.#terms.get(partition);
    if (!reader || term === undefined || !current())
      throw new Error("Publication consumer assignment is unavailable");
    const writer = new KafkaPublicationWriter({
      brokers: this.#options.brokers,
      clientId: this.#options.clientId,
      topic: this.#options.topic,
      partition,
      reader,
      current: () => current() && this.#reader === reader && term === this.#terms.get(partition),
    });
    this.#publicationWriters.add(writer);
    try {
      await writer.start();
      return writer;
    } catch (error) {
      await writer.close();
      this.#publicationWriters.delete(writer);
      throw error;
    }
  }

  async #retirePublicationWriters(partitions?: readonly number[]): Promise<void> {
    const writers = [...this.#publicationWriters].filter(
      (w) => !partitions || partitions.includes(w.partition),
    );
    await Promise.allSettled(writers.map((writer) => writer.close()));
    for (const writer of writers) this.#publicationWriters.delete(writer);
  }

  async partitionOwners(): Promise<ReadonlyMap<number, string>> {
    if (this.#closing) throw new Error("Session Projector is closing");
    if (this.#memberCache && this.#memberCache.until >= Date.now()) return this.#memberCache.owners;
    if (!this.#membersLoading) {
      const epoch = this.#rebalanceId;
      const loading = (async () => {
        if (!this.#options.readPartitionOwners)
          throw new Error("Kafka group metadata reader is unavailable");
        const owners = new Map(await this.#options.readPartitionOwners());
        if (epoch !== this.#rebalanceId || this.#closing)
          throw new Error("Projector ownership changed");
        this.#memberCache = { owners, until: Date.now() + 1000 };
        return owners;
      })().finally(() => {
        if (this.#membersLoading === loading) this.#membersLoading = undefined;
      });
      this.#membersLoading = loading;
    }
    return this.#membersLoading;
  }
  async ownerClientId(partition: number): Promise<string | undefined> {
    return (await this.partitionOwners()).get(partition);
  }

  async close(): Promise<void> {
    this.#closing = true;
    this.#epoch++;
    this.#wake?.();
    await this.#run;
    if (this.#adminReady) await this.#admin.disconnect();
  }
}
