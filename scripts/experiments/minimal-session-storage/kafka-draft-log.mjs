// A compacted topic in the same broker cluster. Retired owners cannot publish a
// delayed checkpoint: Kafka fences the producer and validates group membership.
import assert from "node:assert/strict";
import { createHash, randomUUID } from "node:crypto";
import kafka from "@confluentinc/kafka-javascript";
import { ExecutionLogTopic } from "../../../packages/runtime-core/src/execution-log-topic.ts";
import { DraftChangelog } from "./draft-changelog.mjs";

const call = (f) => new Promise((ok, fail) => f((e, v) => (e ? fail(e) : ok(v))));
export class KafkaDraftLog {
  stats = { transactions: 0, chunkBytes: 0, tombstones: 0, restorationBytes: 0 };
  static async start(source, { brokers, partitions, replicas, topic }) {
    const sourceId = await source.identity();
    const name = "pma.session-drafts.v1." + createHash("sha256").update(sourceId).digest("hex");
    const journal = new ExecutionLogTopic({
      brokers,
      topic: name,
      partitions,
      replicas,
      clientId: "session-draft-bootstrap",
      compacted: true,
    });
    try {
      await journal.start();
      return new KafkaDraftLog(source, journal, { brokers, sourceId, name, topic });
    } catch (e) {
      await journal.close();
      throw e;
    }
  }
  constructor(source, journal, config) {
    Object.assign(this, { source, journal, ...config });
  }
  async verify() {
    assert.equal(await this.source.identity(), this.sourceId, "Session source incarnation changed");
  }
  async open({ partition, current, commit, onError, sourceLow, canWrite, confirmRetirement }) {
    const producer = new kafka.Producer({
      "metadata.broker.list": this.brokers.join(","),
      "transactional.id": this.name + "-" + partition,
      "allow.auto.create.topics": false,
      "enable.idempotence": true,
      acks: -1,
      "transaction.timeout.ms": 30000,
      "queue.buffering.max.kbytes": 8192,
      "queue.buffering.max.messages": 32768,
      "retry.backoff.ms": 10,
    });
    producer.on("event.error", () => {});
    let connected = false;
    const close = async () => {
      if (connected) {
        connected = false;
        await call((cb) => producer.disconnect(cb));
      }
    };
    try {
      assert(current());
      await call((cb) => producer.connect({ timeout: 10000 }, cb));
      connected = true;
      assert(current());
      await call((cb) => producer.initTransactions(15000, cb));
      producer.setPollInterval(5);
      assert(current());
      const identity = JSON.stringify([this.sourceId, this.topic, partition]);
      return await DraftChangelog.open(
        identity,
        {
          close,
          canWrite,
          confirmRetirement,
          scan: (end, visit) => this.scan(partition, end, current, visit),
          write: async (edits) => {
            await commit(partition, producer, async () => {
              assert(current());
              await call((cb) => producer.beginTransaction(cb));
              for (const [key, value] of edits) {
                while (current()) {
                  try {
                    producer.produce(this.name, partition, value, Buffer.from(key));
                    break;
                  } catch (e) {
                    if (e.code !== kafka.CODES.ERRORS.ERR__QUEUE_FULL) throw e;
                    await call((cb) => producer.flush(10000, cb));
                  }
                }
                assert(current());
              }
            });
            this.stats.transactions++;
            for (const [key, value] of edits) {
              if (value === null) this.stats.tombstones++;
              else if (key !== "coverage") this.stats.chunkBytes += value.length;
            }
          },
        },
        current,
        onError,
        sourceLow,
      );
    } catch (e) {
      await close();
      throw e;
    }
  }
  async scan(partition, end, current, visit) {
    const tap = new kafka.KafkaConsumer(
      {
        "metadata.broker.list": this.brokers.join(","),
        "group.id": "pma-draft-restore-" + randomUUID(),
        "enable.auto.commit": false,
        "enable.auto.offset.store": false,
        "auto.offset.reset": "error",
        "isolation.level": "read_committed",
        "enable.partition.eof": true,
        "allow.auto.create.topics": false,
        "fetch.wait.max.ms": 20,
      },
      {},
    );
    let eof = -1;
    tap.on("event.error", () => {});
    tap.on("partition.eof", (p) => {
      eof = Math.max(eof, p.offset);
    });
    await call((cb) => tap.connect({ timeout: 10000 }, cb));
    try {
      const { lowOffset, highOffset } = await call((cb) =>
        tap.queryWatermarkOffsets(this.name, partition, 10000, cb),
      );
      const stop = end ?? BigInt(highOffset);
      assert(
        Number.isSafeInteger(highOffset) && stop <= BigInt(highOffset),
        "Draft log changed during restore",
      );
      if (BigInt(lowOffset) >= stop) return stop;
      tap.assign([{ topic: this.name, partition, offset: lowOffset }]);
      tap.setDefaultConsumeTimeout(100);
      let lastProgress = Date.now();
      while (BigInt(eof) < stop) {
        assert(current(), "Draft assignment revoked");
        const records = await call((cb) => tap.consume(128, cb));
        for (const r of records) {
          assert(Number.isSafeInteger(r.offset));
          if (BigInt(r.offset) >= stop) return stop;
          assert(r.key, "Unkeyed draft log record");
          this.stats.restorationBytes += r.key.length + (r.value?.length ?? 0);
          visit(r.key.toString(), r.value, BigInt(r.offset));
        }
        if (records.length) lastProgress = Date.now();
        assert(Date.now() - lastProgress < 20000, "Draft log restore stalled");
      }
      return stop;
    } finally {
      await call((cb) => tap.disconnect(cb));
    }
  }
  close() {
    return this.journal.close();
  }
}
