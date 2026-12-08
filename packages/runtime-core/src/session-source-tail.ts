// A bounded suffix for event delivery. PG + Kafka remain the recovery sources.
import type { SessionEventWake } from "./session-event-hub.ts";
export type SourcePosition = { topic: string; partition: number; offset: string; ordinal: number };
export type SourceRecordPosition = Omit<SourcePosition, "ordinal">;

export function compareSourceRecords(a: SourceRecordPosition, b: SourceRecordPosition): number {
  if (a.topic !== b.topic || a.partition !== b.partition)
    throw Error("Cannot compare positions across Session log partitions");
  const x = BigInt(a.offset),
    y = BigInt(b.offset);
  return x < y ? -1 : x > y ? 1 : 0;
}

export function cursorSourceRecord(cursor: string): SourceRecordPosition | undefined {
  const parts = cursor.split("/");
  if (parts.length !== 8 || !/^[0-9]{1,19}$/.test(parts[5]!)) return;
  const partition = Number(parts[4]);
  if (!parts[3] || !Number.isSafeInteger(partition) || partition < 0) return;
  return { topic: parts[3], partition, offset: parts[5]! };
}

type Entry = { session: string; wake: SessionEventWake; bytes: number };

/** Compare positions only within the same tenant, Session, Flow, topic and partition. */
export function compareSessionCursors(a: string, b: string): number | undefined {
  const x = a.split("/"),
    y = b.split("/");
  if (x.length !== 8 || y.length !== 8 || x.slice(0, 5).join("/") !== y.slice(0, 5).join("/"))
    return;
  if (!/^[0-9]{1,19}$/.test(x[5]!) || !/^[0-9]{1,19}$/.test(y[5]!)) return;
  const left = BigInt(x[5]!),
    right = BigInt(y[5]!);
  if (left !== right) return left < right ? -1 : 1;
  const ordinal = Number(x[6]) - Number(y[6]);
  if (!Number.isSafeInteger(ordinal) || (!ordinal && x[7] !== y[7])) return;
  return ordinal;
}

export class SessionSourceTail {
  readonly #entries = new Map<string, Entry>();
  readonly #sessions = new Map<string, Set<string>>();
  #bytes = 0;
  constructor(
    readonly maxBytes = 16 * 1024 * 1024,
    readonly maxEntries = 8192,
  ) {}
  record(tenant: string, wake: SessionEventWake, at: SourcePosition): string {
    const event = wake.event!;
    const key = tenant + "/" + event.sessionId;
    const cursor = [
      key,
      wake.historyFlow ?? "",
      at.topic,
      at.partition,
      at.offset,
      at.ordinal,
      event.seq,
    ].join("/");
    if (this.#entries.has(cursor)) return cursor;
    const bytes = Buffer.byteLength(JSON.stringify(event)) + cursor.length + 128;
    if (bytes > this.maxBytes) return cursor;
    const keys = this.#sessions.get(key) ?? new Set<string>();
    this.#sessions.set(key, keys);
    keys.add(cursor);
    this.#entries.set(cursor, { session: key, wake: { ...wake, cursor }, bytes });
    this.#bytes += bytes;
    while (this.#bytes > this.maxBytes || this.#entries.size > this.maxEntries)
      this.#delete(this.#entries.keys().next().value!);
    return cursor;
  }
  after(
    tenant: string,
    session: string,
    flow: string | undefined,
    cursor: string,
    through: number,
  ): SessionEventWake[] | undefined {
    const key = tenant + "/" + session,
      from = this.#entries.get(cursor);
    if (!from || from.session !== key || from.wake.historyFlow !== flow) return;
    let seq = from.wake.event!.seq;
    if (seq > through) return;
    const result: SessionEventWake[] = [];
    for (const id of this.#sessions.get(key)!) {
      const wake = this.#entries.get(id)!.wake;
      if (wake.historyFlow !== flow || wake.event!.seq <= seq) continue;
      if (wake.event!.seq !== seq + 1 || wake.event!.seq > through) return;
      result.push(wake);
      seq++;
    }
    return seq === through ? result : undefined;
  }
  latest(
    tenant: string,
    session: string,
    flow: string | undefined,
    through: number,
  ): string | undefined {
    const keys = this.#sessions.get(tenant + "/" + session);
    if (!keys) return;
    let last: string | undefined;
    for (const id of keys) last = id;
    if (!last) return;
    const wake = this.#entries.get(last)!.wake;
    return wake.historyFlow === flow && wake.event!.seq === through ? last : undefined;
  }
  clear(matches?: (session: string) => boolean): void {
    if (!matches) {
      this.#entries.clear();
      this.#sessions.clear();
      this.#bytes = 0;
      return;
    }
    for (const [id, e] of this.#entries) if (matches(e.wake.event!.sessionId)) this.#delete(id);
  }
  #delete(id: string) {
    const e = this.#entries.get(id)!;
    this.#entries.delete(id);
    this.#bytes -= e.bytes;
    const keys = this.#sessions.get(e.session)!;
    keys.delete(id);
    if (!keys.size) this.#sessions.delete(e.session);
  }
}
