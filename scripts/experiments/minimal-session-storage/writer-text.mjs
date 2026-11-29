// This tail is owned by one admitted writer. Coverage is per visible text
// block: a concurrent user Entry or a result from another Tool cannot settle it.
import { randomUUID } from "node:crypto";
import { resolveDurableText, SESSION_LOG_KAFKA_BATCH_BYTES } from "@pi-cloud/protocol";
import native from "@confluentinc/kafka-javascript";

export class WriterText {
  constructor(limit = 4 * 1024 * 1024) {
    this.limit = limit;
    this.blocks = new Map();
    this.bytes = 0;
  }
  accept(fact, offset) {
    for (const display of fact.display)
      for (const d of display.events) {
        if (d.event.type !== "assistant.text.delta") continue;
        const { eventId, seq, payload } = d.event;
        const id = payload.messageId;
        if (!id) throw Error("Published text has no message identity");
        if (
          this.last &&
          (this.last.offset > offset || (this.last.offset === offset && this.last.seq >= seq))
        )
          continue;
        this.last = { offset, seq };
        let block = this.blocks.get(id);
        if (block && seq <= block.seq) continue;
        if (payload.settledMessageId || payload.replace) {
          this.bytes -= block?.bytes ?? 0;
          this.blocks.delete(id);
          block = undefined;
        }
        if (payload.settledMessageId) continue;
        const {
          payload: { text },
        } = resolveDurableText(fact.commit, d, () => {
          throw Error("Streaming text depends on an earlier native document");
        });
        if (!text) continue;
        if (!block) this.blocks.set(id, (block = { first: offset, parts: [], bytes: 0 }));
        block.seq = seq;
        block.eventId = eventId;
        block.phase = payload.phase;
        if (!block.parts) continue;
        const bytes = Buffer.byteLength(text);
        if (this.bytes + bytes > this.limit) {
          this.bytes -= block.bytes;
          block.parts = undefined;
          block.bytes = 0;
        } else {
          const tail = block.parts.length - 1;
          if (tail >= 0 && block.parts[tail].length + text.length <= 8192)
            block.parts[tail] += text;
          else block.parts.push(text);
          block.bytes += bytes;
          this.bytes += bytes;
        }
      }
  }
  async freeze(replay) {
    if (!this.blocks.size) return [];
    const missing = [...this.blocks.values()].filter((b) => !b.parts);
    let recovered;
    if (missing.length) {
      const restored = new WriterText(Infinity);
      const first = missing.reduce((v, b) => (b.first < v ? b.first : v), missing[0].first);
      await replay(first, this.last.offset, (f, pos) => restored.accept(f, pos));
      for (const [id, b] of this.blocks)
        if (!b.parts) {
          const rebuilt = restored.blocks.get(id);
          if (!rebuilt?.parts || rebuilt.eventId !== b.eventId || rebuilt.first !== b.first)
            throw Error("Incomplete interrupted text in retained Session log");
          recovered = restored.blocks;
        }
    }
    return [...this.blocks].map(([messageId, b]) => ({
      messageId,
      ...(b.phase ? { phase: b.phase } : {}),
      text: (b.parts ?? recovered.get(messageId).parts).join(""),
      firstOffset: String(b.first),
      through: b.seq,
    }));
  }
}

export async function readWriterText(
  brokers,
  topic,
  partition,
  scope,
  first,
  last,
  current,
  decode,
  accept,
) {
  const tap = new native.KafkaConsumer(
    {
      "metadata.broker.list": brokers.join(","),
      "group.id": "pma-text-read-" + randomUUID(),
      "enable.auto.commit": false,
      "enable.auto.offset.store": false,
      "auto.offset.reset": "error",
      "isolation.level": "read_committed",
      "fetch.message.max.bytes": SESSION_LOG_KAFKA_BATCH_BYTES,
      "fetch.max.bytes": SESSION_LOG_KAFKA_BATCH_BYTES + 4096,
      "allow.auto.create.topics": false,
    },
    {},
  );
  await new Promise((ok, fail) => tap.connect({ timeout: 10000 }, (e) => (e ? fail(e) : ok())));
  try {
    tap.setDefaultConsumeTimeout(100);
    tap.assign([{ topic, partition, offset: Number(first) }]);
    let idle = Date.now();
    let sawFirst = false;
    while (current() && Date.now() - idle < 15000) {
      const records = await new Promise((ok, fail) =>
        tap.consume(64, (e, batch) => (e ? fail(e) : ok(batch))),
      );
      for (const r of records) {
        const offset = BigInt(r.offset);
        if (offset > last || (offset > first && !sawFirst))
          throw Error("Required draft prefix expired");
        sawFirst ||= offset === first;
        const f = decode(r.value).fact;
        if (
          f.kind === "durable_commit" &&
          f.scope.writerId === scope.writerId &&
          f.scope.runId === scope.runId &&
          f.scope.sessionId === scope.sessionId &&
          f.scope.tenantId === scope.tenantId &&
          f.scope.fencingToken === scope.fencingToken
        )
          accept(f, offset);
        if (offset === last) return;
        idle = Date.now();
      }
    }
    throw Error("Interrupted-text replay did not reach its bound");
  } finally {
    await new Promise((ok) => tap.disconnect(ok));
  }
}
