// Compacted values are bounded text chunks. The marker authenticates the set
// of current key/value pairs in the same transaction (including removals).
import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { WriterText } from "./writer-text.mjs";

const chunkChars = 16384;
const markerKey = "coverage";
const emptyHash = () => Buffer.alloc(32);
const leaf = (key, value) => createHash("sha256").update(key).update("\0").update(value).digest();
const xor = (root, digest) => {
  for (let n = 0; n < root.length; n++) root[n] ^= digest[n];
};
const writerKey = (o) =>
  JSON.stringify([o.tenant, o.session, o.flow_id, o.turn, o.writer, o.epoch]);
const chunkKey = (writer, id, i) => JSON.stringify([writer, id, i]);
const natural = (s) => typeof s === "string" && /^(0|[1-9][0-9]{0,18})$/.test(s);
const hashOf = (map) => {
  const root = emptyHash();
  for (const item of map.values()) xor(root, item.hash);
  return root;
};

export class DraftChangelog {
  #writers = new Map(); // Block lengths and the last (possibly partial) chunk.
  #leaves = new Map();
  #root = emptyHash();
  #pending = new Map();
  #bytes = 0;
  #timer;
  #timerDue = Infinity;
  #flight;
  #closed = false;
  #failure;
  #through = -1n;
  #dirty = false;
  #retired = false;
  #seeds = new Map();
  durableThrough = null;
  durableChunks = 0;
  restoredThrough = null;
  restoredBlocks = 0;
  adoptedBlocks = 0;
  duplicateRange = null;
  repaired = false;
  constructor(identity, wire, current, onError) {
    Object.assign(this, { identity, wire, current, onError });
  }
  static async open(identity, wire, current, onError, sourceLow = 0n) {
    const log = new DraftChangelog(identity, wire, current, onError);
    try {
      await log.#read(sourceLow);
      return log;
    } catch (e) {
      await log.close();
      throw e;
    }
  }
  async #read(sourceLow) {
    const index = new Map();
    let marker;
    const high = await this.wire.scan(undefined, (key, value, offset) => {
      if (key === markerKey) {
        marker = value;
        return;
      }
      if (value === null) index.delete(key);
      else index.set(key, { offset, hash: leaf(key, value) });
    });
    try {
      if (marker === undefined && !index.size) return;
      assert(marker, "Draft changelog has no coverage marker");
      marker = JSON.parse(marker);

      const root = hashOf(index);
      assert(
        marker.version === 1 &&
          marker.identity === this.identity &&
          natural(marker.through) &&
          marker.keys === index.size &&
          marker.digest === root.toString("hex"),
        "Incomplete draft changelog checkpoint",
      );
      this.#root = root;
      for (const [key, v] of index) this.#leaves.set(key, v.hash);
      let found = 0;
      if (index.size)
        await this.wire.scan(high, (key, value, offset) => {
          const expected = index.get(key);
          if (!expected || expected.offset !== offset) return;
          assert(
            value && leaf(key, value).equals(expected.hash),
            "Draft chunk changed during restoration",
          );
          const [writer, id, i] = JSON.parse(key),
            owner = JSON.parse(writer),
            part = JSON.parse(value);
          assert(
            Array.isArray(owner) &&
              owner.length === 6 &&
              typeof id === "string" &&
              Number.isSafeInteger(i) &&
              i >= 0 &&
              i < index.size &&
              typeof part.text === "string" &&
              part.text.length > 0 &&
              part.text.length <= chunkChars &&
              natural(part.writerFirst) &&
              natural(part.first) &&
              BigInt(part.writerFirst) <= BigInt(part.first) &&
              natural(part.last) &&
              BigInt(part.first) <= BigInt(part.last) &&
              BigInt(part.last) <= BigInt(marker.through) &&
              Number.isSafeInteger(part.displaySeq) &&
              typeof part.eventId === "string",
            "Invalid draft chunk",
          );
          const b = this.#block(writer, id);
          assert.equal(i, b.loaded, "Draft chunk order changed");
          b.loaded++;
          if (i >= b.count) {
            b.count = i + 1;
            b.tail = part;
          }
          let draft = this.#seeds.get(writer);
          if (!draft) {
            draft = new WriterText();
            this.#seeds.set(writer, draft);
          }
          const first = BigInt(part.writerFirst);
          assert(
            draft.firstSource === undefined || draft.firstSource === first,
            "Changed writer source floor",
          );
          draft.firstSource = first;
          draft.loadChunk(id, i, part);
          found++;
        });
      assert(found === index.size, "Compacted draft checkpoint changed during restoration");
      for (const blocks of this.#writers.values())
        for (const b of blocks.values()) {
          assert(b.loaded === b.count, "Missing draft chunk");
          this.restoredBlocks++;
        }
      for (const text of this.#seeds.values())
        for (const b of text.blocks.values()) {
          b.contentHash = b.restoreHash.digest("hex");
          delete b.restoreHash;
        }
      if (marker.duplicateRange) {
        const { after, through } = marker.duplicateRange;
        assert(
          natural(after) &&
            natural(through) &&
            BigInt(after) < BigInt(through) &&
            BigInt(through) <= BigInt(marker.through),
          "Invalid duplicate seal range",
        );
        this.duplicateRange = { after, through };
      }
      this.durableChunks = index.size;
      this.restoredThrough = this.durableThrough = this.#through = BigInt(marker.through);
    } catch (error) {
      if (
        sourceLow !== 0n ||
        !this.current() ||
        !(error instanceof assert.AssertionError || error instanceof SyntaxError)
      )
        throw error;
      // All source records are still available. Discard this cache atomically
      // with the first new prefix, never publish a partial higher checkpoint.
      this.repaired = true;
      this.restoredBlocks = 0;
      this.duplicateRange = null;
      this.#writers.clear();
      this.#seeds.clear();
      this.#leaves.clear();
      this.#root = emptyHash();
      if (index.size) this.#retired = true;
      for (const key of index.keys()) this.#set(key, null);
    }
  }
  seedFor(owner) {
    return this.#seeds.get(writerKey(owner))?.blocks;
  }
  seedWriters() {
    return [...this.#seeds.entries()].map(([key, text]) => ({
      identity: JSON.parse(key),
      first: text.firstSource,
    }));
  }
  #block(writer, id) {
    let blocks = this.#writers.get(writer);
    if (!blocks) {
      blocks = new Map();
      this.#writers.set(writer, blocks);
    }
    let block = blocks.get(id);
    if (!block) {
      block = { count: 0, loaded: 0 };
      blocks.set(id, block);
    }
    return block;
  }
  #set(key, value) {
    const old = this.#leaves.get(key);
    if (old) xor(this.#root, old);
    if (value !== null) {
      const hash = leaf(key, value);
      xor(this.#root, hash);
      this.#leaves.set(key, hash);
    } else this.#leaves.delete(key);
    const pending = this.#pending.get(key);
    if (pending !== undefined) this.#bytes -= Buffer.byteLength(key) + (pending?.length ?? 0);
    this.#pending.delete(key);
    this.#pending.set(key, value);
    this.#bytes += Buffer.byteLength(key) + (value?.length ?? 0);
  }
  #clear(writer, id, stable = true) {
    const blocks = this.#writers.get(writer),
      block = blocks?.get(id);
    if (!block) return;
    if (stable) this.#retired = true;
    for (let i = 0; i < block.count; i++) {
      const key = chunkKey(writer, id, i);
      this.#changed.delete(key);
      if (this.#leaves.has(key)) {
        this.#set(key, null);
      }
    }
    blocks.delete(id);
    if (!blocks.size) this.#writers.delete(writer);
  }
  #append(writer, e, offset) {
    const block = this.#block(writer, e.id);
    for (let pos = 0; pos < e.text.length;) {
      if (!block.tail || block.tail.text.length === chunkChars) {
        block.count++;
        block.tail = { text: "", first: String(offset) };
      }
      let n = Math.min(e.text.length - pos, chunkChars - block.tail.text.length);
      if (
        pos + n < e.text.length &&
        /[\uD800-\uDBFF]/.test(e.text[pos + n - 1]) &&
        /[\uDC00-\uDFFF]/.test(e.text[pos + n])
      ) {
        if (n === 1) {
          block.tail = null;
          continue;
        }
        n--;
      }
      block.tail.text += e.text.slice(pos, pos + n);
      pos += n;
      Object.assign(block.tail, {
        last: String(offset),
        displaySeq: e.seq,
        eventId: e.eventId,
        phase: e.phase,
        writerFirst: String(e.writerFirst),
      });
      // Encode only a dirty tail once per flush, not on every token.
      const key = chunkKey(writer, e.id, block.count - 1);
      this.#changed.set(key, block.tail);
      this.#changedBytes += n * 2;
    }
  }
  #changed = new Map();
  #changedBytes = 0;
  #sealChanges() {
    for (const [key, part] of this.#changed) this.#set(key, Buffer.from(JSON.stringify(part)));
    this.#changed.clear();
    this.#changedBytes = 0;
  }
  // Native execution still replays the source prefix. Reconcile at precisely S,
  // so an asynchronously lost PG seal can freeze the earlier text first.
  async reconcile(owners, originalText) {
    for (const owner of owners) {
      const key = writerKey(owner),
        saved = this.#seeds.get(key);
      const ids = new Set(owner.text.blocks.keys());
      for (const id of [...(this.#writers.get(key)?.keys() ?? [])])
        if (!ids.has(id)) this.#clear(key, id);
      let full;
      for (const [id, actual] of owner.text.blocks) {
        if (saved && owner.text.adoptBlock(id, saved)) {
          this.adoptedBlocks++;
          continue;
        }
        this.#clear(key, id);
        const text =
          actual.parts?.join("") ??
          (full ??= await originalText(owner)).find((b) => b.messageId === id)?.text;
        assert(typeof text === "string", "Cannot recover shared draft from retained source");
        this.#append(
          key,
          {
            id,
            seq: actual.seq,
            eventId: actual.eventId,
            phase: actual.phase,
            writerFirst: owner.firstOffset,
            text,
          },
          actual.first,
        );
        const block = this.#writers.get(key).get(id);
        block.tail.last = String(actual.lastOffset);
      }
      owner.text.seeds = undefined;
      for (const b of owner.text.blocks.values()) {
        delete b.saved;
        delete b.verifier;
        delete b.verifiedSeed;
      }
      this.#seeds.delete(key);
    }
    // The accepted source/PG fence no longer admits these saved writers.
    for (const [key] of this.#seeds)
      for (const id of [...this.#writers.get(key).keys()]) this.#clear(key, id);
    this.#seeds.clear();
    this.#dirty = this.#pending.size > 0 || this.#changed.size > 0;
    if (this.#dirty) this.#schedule();
  }
  async record(offset, edits, duplicateOf) {
    if (this.#closed || offset <= this.#through) return;
    if (this.#failure) throw this.#failure;
    for (const e of edits) {
      const key = writerKey(e.owner);
      if (e.kind === "close") {
        for (const id of [...(this.#writers.get(key)?.keys() ?? [])]) this.#clear(key, id);
      } else {
        if (e.clear) this.#clear(key, e.id, e.settled === true);
        if (e.text) this.#append(key, { ...e, writerFirst: e.owner.firstOffset }, offset);
      }
    }
    if (duplicateOf !== undefined && this.#through >= duplicateOf) {
      const old = this.duplicateRange;
      this.duplicateRange = {
        after: old && BigInt(old.through) === this.#through ? old.after : String(this.#through),
        through: String(offset),
      };
    }
    this.#through = offset;
    this.#dirty = true;
    // One pending buffer plus one transaction in flight per partition.
    if (
      this.#bytes + this.#changedBytes >= 512 * 1024 ||
      this.#pending.size + this.#changed.size >= 1024
    )
      await this.flush();
    else
      this.#schedule(
        this.#pending.size || this.#changed.size || duplicateOf !== undefined ? 200 : 2000,
      );
  }
  #schedule(wait = 200) {
    const due = performance.now() + wait;
    if (this.#closed || due >= this.#timerDue) return;
    clearTimeout(this.#timer);
    this.#timerDue = due;
    this.#timer = setTimeout(() => {
      this.#timer = undefined;
      this.#timerDue = Infinity;
      void this.flush().catch(() => {});
    }, wait);
    this.#timer.unref();
  }
  async flush() {
    if (this.#flight) {
      await this.#flight;
      if (this.#dirty && !this.#closed) return this.flush();
      return;
    }
    if (this.#failure) throw this.#failure;
    if (this.#closed || !this.current() || !this.#dirty) return;
    if (this.wire.canWrite && !this.wire.canWrite()) {
      this.#schedule();
      return;
    }
    this.#sealChanges();
    const edits = this.#pending,
      chunks = this.#leaves.size,
      through = this.#through;
    this.#pending = new Map();
    this.#bytes = 0;
    this.#dirty = false;
    edits.set(
      markerKey,
      Buffer.from(
        JSON.stringify({
          version: 1,
          identity: this.identity,
          through: String(through),
          keys: this.#leaves.size,
          digest: this.#root.toString("hex"),
          duplicateRange: this.duplicateRange,
        }),
      ),
    );
    const retire = this.#retired;
    this.#retired = false;
    this.#flight = (async () => {
      if (retire) await this.wire.confirmRetirement();
      if (!this.current() || this.#closed) throw Error("Draft owner revoked before write");
      await this.wire.write(edits);
    })()
      .then(() => {
        if (!this.#closed && this.current()) {
          this.durableThrough = through;
          this.durableChunks = chunks;
        }
      })
      .catch((e) => {
        this.#failure = e;
        if (!this.#closed && this.current()) this.onError(e);
        throw e;
      })
      .finally(() => {
        this.#flight = undefined;
      });
    await this.#flight;
  }
  async close() {
    this.#closed = true;
    clearTimeout(this.#timer);
    await this.#flight?.catch(() => {});
    await this.wire.close();
  }
}
