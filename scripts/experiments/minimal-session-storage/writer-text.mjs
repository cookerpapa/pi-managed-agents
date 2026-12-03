import { executionWorkId } from "@pi-cloud/protocol";
// This tail is owned by one admitted writer. Coverage is per visible text
// block: a concurrent user Entry or a result from another Tool cannot settle it.
import { randomUUID, createHash } from "node:crypto";
import { resolveDurableText, SESSION_LOG_KAFKA_BATCH_BYTES } from "@pi-cloud/protocol";
import native from "@confluentinc/kafka-javascript";

export class WriterText {
  constructor(limit = 4 * 1024 * 1024) {
    this.limit = limit;
    this.blocks = new Map();
    this.bytes = 0;
  }
  accept(fact, offset, change) {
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
        if (payload.settledMessageId) {
          change?.({ id, clear: true, settled: true });
          continue;
        }
        const {
          payload: { text },
        } = resolveDurableText(fact.commit, d, () => {
          throw Error("Streaming text depends on an earlier native document");
        });
        if (text || payload.replace)
          change?.({ id, clear: !!payload.replace, text, eventId, seq, phase: payload.phase });
        if (!text) continue;
        if (!block) {
          const saved = this.seeds?.get(id);
          block = { first: offset, parts: [], bytes: 0 };
          // While replaying native state verify the accepted prefix without
          // building a second copy of a remotely recovered text block.
          if (saved?.first === offset && saved.contentHash) {
            block.verifier = createHash("sha256");
            block.saved = saved;
            block.parts = undefined;
          }
          this.blocks.set(id, block);
        }
        block.lastOffset = offset;
        block.seq = seq;
        block.eventId = eventId;
        block.phase = payload.phase;
        if (block.verifier) {
          block.verifier.update(text, "utf16le");
          if (offset >= block.saved.lastOffset && seq >= block.saved.seq) {
            if (
              offset === block.saved.lastOffset &&
              seq === block.saved.seq &&
              eventId === block.saved.eventId &&
              block.verifier.digest("hex") === block.saved.contentHash &&
              block.phase === block.saved.phase
            ) {
              block.verifiedSeed = block.saved;
              if (block.saved.parts && this.bytes + block.saved.bytes <= this.limit) {
                block.parts = [...block.saved.parts];
                block.bytes = block.saved.bytes;
                this.bytes += block.bytes;
              }
            }
            delete block.verifier;
            delete block.saved;
          }
          continue;
        }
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
  // Compaction can return surviving keys in a different order from chunk
  // indices. The journal verifies the complete key set before exposing a block.
  loadChunk(id, index, part) {
    const first = BigInt(part.first),
      last = BigInt(part.last);
    let b = this.blocks.get(id);
    if (!b) this.blocks.set(id, (b = { first, parts: [], bytes: 0 }));
    if (first < b.first) b.first = first;
    if (
      b.lastOffset === undefined ||
      last > b.lastOffset ||
      (last === b.lastOffset && part.displaySeq >= b.seq)
    )
      Object.assign(b, {
        lastOffset: last,
        seq: part.displaySeq,
        eventId: part.eventId,
        phase: part.phase,
      });
    if (
      !this.last ||
      last > this.last.offset ||
      (last === this.last.offset && part.displaySeq > this.last.seq)
    )
      this.last = { offset: last, seq: part.displaySeq };
    (b.restoreHash ??= createHash("sha256")).update(part.text, "utf16le");
    if (!b.parts) return;
    const size = Buffer.byteLength(part.text);
    if (this.bytes + size > this.limit) {
      this.bytes -= b.bytes;
      b.parts = undefined;
      b.bytes = 0;
      return;
    }
    b.parts[index] = part.text;
    b.bytes += size;
    this.bytes += size;
  }
  adoptBlock(id, snapshot) {
    const actual = this.blocks.get(id),
      saved = snapshot.blocks.get(id);
    if (
      !actual ||
      !saved ||
      actual.first !== saved.first ||
      actual.lastOffset !== saved.lastOffset ||
      actual.seq !== saved.seq ||
      actual.eventId !== saved.eventId ||
      actual.phase !== saved.phase
    )
      return false;
    if (
      actual.verifiedSeed !== saved &&
      (!actual.parts || !saved.parts || actual.parts.join("") !== saved.parts.join(""))
    )
      return false;
    delete actual.verifiedSeed;
    if (saved.parts && this.bytes - actual.bytes + saved.bytes <= this.limit) {
      this.bytes += saved.bytes - actual.bytes;
      this.blocks.set(id, saved);
    }
    return true;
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
          executionWorkId(f.scope) === executionWorkId(scope) &&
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
