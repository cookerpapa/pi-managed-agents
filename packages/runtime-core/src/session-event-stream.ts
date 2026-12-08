import { conversationOnWire, displaySections, packSessionTimeline } from "@pi-cloud/protocol";
import {
  compareSessionCursors,
  compareSourceRecords,
  cursorSourceRecord,
  type SourceRecordPosition,
} from "./session-source-tail.ts";
import type {
  ConversationCompactResource,
  ConversationDetailResource,
  SessionViewSnapshotResource,
} from "@pi-cloud/protocol";
import type { ServerResponse } from "node:http";
import type { LiveSessionTailSnapshot } from "./session-live-view.ts";
import {
  SessionEventHub,
  type SessionEventSubscription,
  type SessionEventWake,
} from "./session-event-hub.ts";
import { SESSION_STREAM_SEND_TIMEOUT_MS } from "@pi-cloud/protocol";
import { sessionJsonFrames } from "./session-stream-framing.ts";
import { projectConversationTurnTranscript } from "./conversation-turn-projection.ts";
import { setImmediate as yieldToIo } from "node:timers/promises";
import { ToolProgressView } from "./tool-progress-view.ts";
import { RunObservationView } from "./run-observation-view.ts";

const DEFAULT_HEARTBEAT_INTERVAL_MS = 15_000;

export type SessionEventStreamOptions = Readonly<{
  heartbeatIntervalMs?: number;
  sendTimeoutMs?: number;
}>;

export type { LiveSessionTailSnapshot };

export interface LiveSessionTailSource {
  waitForCursor?(tenant: string, session: string, cursor: string): Promise<void>;
  owner?(tenantId: string, sessionId: string): Promise<string | undefined>;
  waitForSession?(tenantId: string, sessionId: string): Promise<void>;
  capture?(
    tenantId: string,
    sessionId: string,
    after: string | undefined,
    signal?: AbortSignal,
  ): Promise<{
    tail: LiveSessionTailSnapshot;
    replay?: SessionEventWake[];
    cursor?: string;
    release(): void;
  }>;
  sourceTail?: import("./session-source-tail.ts").SessionSourceTail;
  snapshot(tenantId: string, sessionId: string): LiveSessionTailSnapshot;
}

export type CanonicalSessionView = Readonly<{
  requiresPlacementSnapshot?: boolean;
  historyFlow?: string;
  work?: import("@pi-cloud/protocol").SessionWorkStatus;
  compact?: ConversationCompactResource | null;
  conversation: ConversationDetailResource;
  canonicalThroughSequence: number;
  canonicalSource?: SourceRecordPosition | null;
}>;

async function writeChunk(
  response: ServerResponse,
  chunk: string,
  timeoutMs: number,
): Promise<boolean> {
  if (response.destroyed || response.writableEnded) return false;
  if (response.write(chunk)) return true;
  return new Promise<boolean>((resolve) => {
    const settle = (writable: boolean): void => {
      clearTimeout(timer);
      response.off("drain", onDrain);
      response.off("close", onClose);
      response.off("error", onError);
      resolve(writable);
    };
    const onDrain = (): void => settle(true);
    const onClose = (): void => settle(false);
    const onError = (): void => settle(false);
    const timer = setTimeout(() => {
      response.destroy();
      settle(false);
    }, timeoutMs);
    timer.unref();
    response.once("drain", onDrain);
    response.once("close", onClose);
    response.once("error", onError);
  });
}

export class OpenSessionEventStream {
  readonly #positioned: boolean;
  readonly #subscription: SessionEventSubscription;
  readonly #release: (() => void) | undefined;
  readonly #prefix: SessionEventWake[];
  readonly #resume: boolean;
  readonly #resumeCursor: string | undefined;
  readonly #snapshotCursor: string | undefined;
  #snapshot: SessionViewSnapshotResource | undefined;
  readonly #highWaterMark: number;
  readonly #historyFlow: string | undefined;
  readonly #canonicalSource: SourceRecordPosition | undefined;
  readonly #establishSequenceFromSource: boolean;
  readonly #heartbeatIntervalMs: number;
  readonly #sendTimeoutMs: number;
  readonly #progress: ToolProgressView;
  readonly #observations: RunObservationView;

  constructor(options: {
    historyFlow?: string;
    subscription: SessionEventSubscription;
    release?: () => void;
    replay?: SessionEventWake[];
    snapshotCursor?: string;
    resumeCursor?: string;
    snapshot: SessionViewSnapshotResource;
    canonicalSource?: SourceRecordPosition;
    establishSequenceFromSource?: boolean;
    highWaterMark: number;
    heartbeatIntervalMs: number;
    sendTimeoutMs?: number;
  }) {
    this.#historyFlow = options.historyFlow;
    this.#subscription = options.subscription;
    this.#release = options.release;
    this.#prefix = options.replay ?? [];
    this.#resume = options.replay !== undefined;
    this.#canonicalSource = this.#resume ? undefined : options.canonicalSource;
    this.#establishSequenceFromSource = !this.#resume && !!options.establishSequenceFromSource;
    this.#snapshotCursor = options.snapshotCursor;
    this.#resumeCursor = options.resumeCursor;
    this.#snapshot = options.snapshot;
    this.#positioned = !!options.snapshot.conversation.timeline;
    this.#progress = new ToolProgressView(options.snapshot.conversation);
    this.#observations = new RunObservationView(options.snapshot.conversation);
    this.#highWaterMark = options.highWaterMark;
    this.#heartbeatIntervalMs = options.heartbeatIntervalMs;
    this.#sendTimeoutMs = options.sendTimeoutMs ?? SESSION_STREAM_SEND_TIMEOUT_MS;
  }

  async #sendValue(
    response: ServerResponse,
    value: unknown,
    kind: "snapshot" | "event",
    eventType?: string,
    cursor?: string,
  ) {
    let parts = 0;
    for (const frame of sessionJsonFrames(value, kind, eventType, cursor)) {
      if (!(await writeChunk(response, frame, this.#sendTimeoutMs))) return false;
      if (++parts % 16 === 0) await yieldToIo();
    }
    return true;
  }
  async #sendSnapshot(response: ServerResponse) {
    const snapshot = this.#snapshot;
    this.#snapshot = undefined;
    return this.#sendValue(
      response,
      { ...snapshot, conversation: conversationOnWire(snapshot!.conversation) },
      "snapshot",
      undefined,
      this.#snapshotCursor,
    );
  }

  async pipe(response: ServerResponse): Promise<void> {
    let lastSentSequence = this.#highWaterMark;
    let establishSequenceFromSource = this.#establishSequenceFromSource;
    let deliveredCursor = this.#resumeCursor ?? this.#snapshotCursor;
    let lastQueueVersion = -1n;
    const close = (): void => this.#subscription.close();
    response.once("close", close);
    try {
      if (this.#resume) {
        const compact = this.#snapshot?.compact,
          work = this.#snapshot?.work;
        this.#snapshot = undefined;
        if (
          !(await writeChunk(response, "event: stream.resume\ndata: {}\n\n", this.#sendTimeoutMs))
        )
          return;
        if (
          work &&
          !(await this.#sendValue(
            response,
            { type: "session.work", work },
            "event",
            "session.work",
          ))
        )
          return;
        if (
          compact &&
          !(await this.#sendValue(
            response,
            { type: "compact.updated", command: compact },
            "event",
            "compact.updated",
          ))
        )
          return;
      } else if (!(await this.#sendSnapshot(response))) return;
      let pendingIndex = 0,
        signalReady = this.#resume;
      while (!response.destroyed && !response.writableEnded) {
        if (signalReady && pendingIndex === this.#prefix.length) {
          signalReady = false;
          if (
            !(await writeChunk(response, "event: stream.ready\ndata: {}\n\n", this.#sendTimeoutMs))
          )
            return;
        }
        const item =
          pendingIndex < this.#prefix.length
            ? this.#prefix[pendingIndex++]
            : await this.#subscription.next(this.#heartbeatIntervalMs);
        if (item === "heartbeat") {
          if (!(await writeChunk(response, ": keepalive\n\n", this.#sendTimeoutMs))) return;
          continue;
        }
        if (item === undefined) return;
        if (item.ready) {
          if (
            !(await writeChunk(response, "event: stream.ready\ndata: {}\n\n", this.#sendTimeoutMs))
          )
            return;
          continue;
        }
        if (item.historyFlow !== undefined && item.historyFlow !== this.#historyFlow) return;
        if (item.work) {
          if (
            !(await this.#sendValue(
              response,
              { type: "session.work", work: item.work },
              "event",
              "session.work",
            ))
          )
            return;
          continue;
        }
        if (item.compact) {
          if (
            !(await this.#sendValue(
              response,
              { type: "compact.updated", command: item.compact },
              "event",
              "compact.updated",
            ))
          )
            return;
          continue;
        }
        if (item.placement) {
          const { turnId, ...placement } = item.placement;
          if (
            !(await this.#sendValue(
              response,
              this.#positioned ? { ...placement, openingInputId: turnId } : item.placement,
              "event",
              this.#positioned ? "session.input.placed" : "input.placed",
            ))
          )
            return;
          continue;
        }
        if (item.inputQueue) {
          const version = BigInt(item.inputQueue.viewVersion);
          if (version <= lastQueueVersion) continue;
          if (
            !(await this.#sendValue(
              response,
              { type: "input.queue", queue: item.inputQueue },
              "event",
              "input.queue",
            ))
          )
            return;
          lastQueueVersion = version;
          continue;
        }
        if (item.observation) {
          if (
            this.#observations.accept(item.observation) &&
            !(await writeChunk(
              response,
              `event: ${item.observation.type}\ndata: ${JSON.stringify(item.observation)}\n\n`,
              this.#sendTimeoutMs,
            ))
          )
            return;
          continue;
        }
        if (item.progress) {
          if (!this.#progress.accept(item.progress)) {
            this.#subscription.forgetProgress(item.progress.operationId);
            continue;
          }
          if (
            !(await writeChunk(
              response,
              `event: tool.progress\ndata: ${JSON.stringify(item.progress)}\n\n`,
              this.#sendTimeoutMs,
            ))
          )
            return;
          continue;
        }
        // Queue overflow deliberately asks the browser to reconnect and receive
        // one replacement snapshot instead of pinning shared Gateway memory.
        if (item.throughSequence === null || item.event === undefined) return;
        const event = item.event;
        if (item.cursor && deliveredCursor) {
          const order = compareSessionCursors(item.cursor, deliveredCursor);
          if (order === undefined) return;
          if (order <= 0) continue;
        }
        if (event.seq <= lastSentSequence) continue;
        if (this.#canonicalSource && item.cursor) {
          const source = cursorSourceRecord(item.cursor);
          if (!source) return;
          if (compareSourceRecords(source, this.#canonicalSource) <= 0) {
            lastSentSequence = event.seq;
            continue;
          }
        }
        // An empty Projector holder can be evicted after covering a body.
        // The first event after an authenticated snapshot then starts at its
        // own sequence. Subsequent events must still be contiguous.
        if (event.seq !== lastSentSequence + 1 && !(establishSequenceFromSource && item.cursor))
          return;
        establishSequenceFromSource = false;
        this.#progress.event(event);
        this.#observations.event(event);
        const { turnId, ...output } = event;
        if (
          !(await this.#sendValue(
            response,
            this.#positioned ? { openingInputId: turnId, event: output } : event,
            "event",
            this.#positioned ? "session.output" : event.type,
            item.cursor,
          ))
        )
          return;
        lastSentSequence = event.seq;
        deliveredCursor = item.cursor;
      }
    } finally {
      response.off("close", close);
      this.close();
    }
  }

  close(): void {
    this.#subscription.close();
    this.#release?.();
  }
}

export class SessionEventStream {
  get tails() {
    return this.#tails;
  }
  get hub() {
    return this.#hub;
  }
  async owner(tenant: string, session: string) {
    return this.#tails.owner?.(tenant, session);
  }
  readonly #tails: LiveSessionTailSource;
  readonly #hub: SessionEventHub;
  readonly #heartbeatIntervalMs: number;
  readonly #sendTimeoutMs: number;

  constructor(
    tails: LiveSessionTailSource,
    hub: SessionEventHub,
    options: SessionEventStreamOptions = {},
  ) {
    this.#tails = tails;
    this.#hub = hub;

    this.#heartbeatIntervalMs = options.heartbeatIntervalMs ?? DEFAULT_HEARTBEAT_INTERVAL_MS;
    this.#sendTimeoutMs = options.sendTimeoutMs ?? SESSION_STREAM_SEND_TIMEOUT_MS;
    if (!Number.isSafeInteger(this.#heartbeatIntervalMs) || this.#heartbeatIntervalMs < 1) {
      throw new TypeError("heartbeatIntervalMs must be a positive safe integer");
    }
    if (!Number.isSafeInteger(this.#sendTimeoutMs) || this.#sendTimeoutMs < 1)
      throw new TypeError("sendTimeoutMs must be positive");
  }

  async open(options: {
    tenantId: string;
    sessionId: string;
    loadCanonical(): Promise<CanonicalSessionView>;
    after?: string;
    signal?: AbortSignal;
  }): Promise<OpenSessionEventStream> {
    await this.#tails.waitForSession?.(options.tenantId, options.sessionId);
    const subscription = this.#hub.subscribe(options.tenantId, options.sessionId);
    let release: (() => void) | undefined;
    try {
      // Capture before reading primary PG. The database cannot precede a
      // coverage position already committed and observed in this tail.
      const lease = await this.#tails.capture?.(
        options.tenantId,
        options.sessionId,
        options.after,
        options.signal,
      );
      release = lease?.release;
      const captured = lease?.tail ?? this.#tails.snapshot(options.tenantId, options.sessionId);
      const canonical = await options.loadCanonical();
      // A prune can replace the writable Flow without changing the public
      // Session. Its old high-water mark cannot cover the new Flow.
      const tail = captured.historyFlow === canonical.historyFlow ? captured : undefined;
      const positional = canonical.canonicalSource !== undefined;
      const cut = canonical.canonicalSource;
      if (
        positional
          ? tail?.coveredSource && (!cut || compareSourceRecords(tail.coveredSource, cut) > 0)
          : tail && tail.canonicalThroughSequence > canonical.canonicalThroughSequence
      )
        throw new Error("Canonical Session view is behind its committed display coverage");
      const liveEvents = (tail?.events ?? []).filter((event, index) => {
        if (!positional) return event.seq > canonical.canonicalThroughSequence;
        const source = tail?.eventSources?.[index];
        if (!source) throw Error("Live Session event lacks its Kafka position");
        return !cut || compareSourceRecords(source, cut) > 0;
      });
      const capturedThroughHistory =
        !cut || (tail?.lastSource && compareSourceRecords(tail.lastSource, cut) >= 0);
      const through = Math.max(canonical.canonicalThroughSequence, tail?.highWaterMark ?? 0);
      const after = options.after?.split("/");
      const sameHistory =
        after?.length === 8 &&
        after[0] === options.tenantId &&
        after[1] === options.sessionId &&
        after[2] === canonical.historyFlow;
      const last = after ? Number(after.at(-1)) : 0;
      const resumeSource =
        sameHistory && options.after ? cursorSourceRecord(options.after) : undefined;
      const historyCoversResume =
        cut &&
        resumeSource &&
        cut.topic === resumeSource.topic &&
        cut.partition === resumeSource.partition &&
        compareSourceRecords(resumeSource, cut) <= 0;
      if (sameHistory && Number.isSafeInteger(last) && through < last && !historyCoversResume)
        throw Error("Session projection is catching up");
      const replay =
        !canonical.requiresPlacementSnapshot &&
        capturedThroughHistory &&
        sameHistory &&
        captured.historyFlow === canonical.historyFlow &&
        captured.highWaterMark === through
          ? lease?.replay
          : undefined;
      const sections = displaySections(canonical.conversation).map((turn) => {
        const events = liveEvents.filter(
          (event) =>
            event.turnId === (turn.turnId ?? turn.openingInputId) &&
            event.seq > (turn.transcript?.throughSequence ?? 0),
        );
        return events.length
          ? {
              ...turn,
              transcript: projectConversationTurnTranscript(events, turn.transcript),
            }
          : turn;
      });
      return new OpenSessionEventStream({
        ...(release ? { release } : {}),
        ...(replay && options.after ? { replay, resumeCursor: options.after } : {}),
        ...(lease?.cursor && captured.highWaterMark === through && tail && capturedThroughHistory
          ? { snapshotCursor: lease.cursor }
          : {}),
        ...(canonical.historyFlow ? { historyFlow: canonical.historyFlow } : {}),
        ...(cut
          ? { canonicalSource: cut, establishSequenceFromSource: !capturedThroughHistory }
          : {}),
        subscription,
        snapshot: {
          schemaVersion: 3,
          ...(canonical.work ? { work: canonical.work } : {}),
          ...(canonical.compact === undefined ? {} : { compact: canonical.compact }),
          conversation: {
            ...canonical.conversation,
            ...(canonical.conversation.timeline
              ? { turns: [], timeline: packSessionTimeline(sections) }
              : { turns: sections }),
          },
        },
        highWaterMark: replay ? last : through,
        heartbeatIntervalMs: this.#heartbeatIntervalMs,
        sendTimeoutMs: this.#sendTimeoutMs,
      });
    } catch (error: unknown) {
      subscription.close();
      release?.();
      throw error;
    }
  }
}
