import { displaySections } from "@pi-cloud/protocol";
import {
  parsePiCloudEvent,
  parseSessionViewSnapshotResource,
  parseSessionWorkStatus,
  type SessionWorkStatus,
  type SessionPosition,
  type PiCloudEvent,
  type SessionViewSnapshotResource,
  parseInputQueueObservation,
  parseInputPlaced,
  parseConversationCompactResource,
  type ConversationCompactResource,
  type InputPlaced,
  type InputQueueResource,
} from "@pi-cloud/protocol";
import { SESSION_STREAM_MAX_FRAME_BYTES } from "@pi-cloud/protocol";
import { parseChunked } from "@discoveryjs/json-ext";

// Bound a frame, not an entire conversation or a TCP chunk containing many frames.
const MAX_PENDING_FRAME_BYTES = SESSION_STREAM_MAX_FRAME_BYTES;
const DEFAULT_RETRY_DELAY_MS = 300;
const MAX_RETRY_DELAY_MS = 5_000;

export type SessionStreamPhase = "connecting" | "live" | "reconnecting" | "failed";

export type SessionStreamStatus = {
  phase: SessionStreamPhase;
  attempt: number;
  retryInMs?: number;
  message?: string;
};

export type SseFrame = {
  id?: string;
  event?: string;
  data: string;
  retry?: number;
};

class SessionStreamError extends Error {
  readonly retryable: boolean;

  constructor(message: string, retryable: boolean) {
    super(message);
    this.name = "SessionStreamError";
    this.retryable = retryable;
  }
}

export class SseFrameParser {
  #buffer = "";
  #firstPush = true;

  push(value: string): readonly SseFrame[] {
    let chunk = value;
    if (this.#firstPush) {
      this.#firstPush = false;
      if (chunk.startsWith("\uFEFF")) chunk = chunk.slice(1);
    }
    this.#buffer += chunk;
    const frames: SseFrame[] = [];
    let boundary = /\r?\n\r?\n/.exec(this.#buffer);
    while (boundary !== null) {
      const raw = this.#buffer.slice(0, boundary.index);
      if (new TextEncoder().encode(raw).byteLength > MAX_PENDING_FRAME_BYTES)
        throw new SessionStreamError("SSE frame exceeded the browser buffer limit", false);
      this.#buffer = this.#buffer.slice(boundary.index + boundary[0].length);
      const frame = parseFrame(raw);
      if (frame !== undefined) frames.push(frame);
      boundary = /\r?\n\r?\n/.exec(this.#buffer);
    }
    if (new TextEncoder().encode(this.#buffer).byteLength > MAX_PENDING_FRAME_BYTES)
      throw new SessionStreamError("SSE frame exceeded the browser buffer limit", false);
    return frames;
  }
}

function parseFrame(raw: string): SseFrame | undefined {
  const data: string[] = [];
  let id: string | undefined;
  let event: string | undefined;
  let retry: number | undefined;
  for (const line of raw.split(/\r?\n/)) {
    if (line.length === 0 || line.startsWith(":")) continue;
    const separator = line.indexOf(":");
    const field = separator < 0 ? line : line.slice(0, separator);
    let value = separator < 0 ? "" : line.slice(separator + 1);
    if (value.startsWith(" ")) value = value.slice(1);
    if (field === "id" && value.length <= 512 && !value.includes("\0")) id = value;
    if (field === "data") data.push(value);
    if (field === "event") event = value;
    if (field === "retry" && /^\d+$/.test(value)) {
      const parsed = Number(value);
      if (Number.isSafeInteger(parsed)) retry = parsed;
    }
  }
  if (data.length === 0) return undefined;
  return {
    data: data.join("\n"),
    ...(id !== undefined ? { id } : {}),
    ...(event === undefined ? {} : { event }),
    ...(retry === undefined ? {} : { retry }),
  };
}

type FetchImplementation = typeof fetch;

type OutputWithoutTurn<E> = E extends PiCloudEvent
  ? Omit<E, "turnId"> & { openingInputId: string | null }
  : never;
export type SessionOutput = OutputWithoutTurn<PiCloudEvent>;
export type ObservedSessionInput = Omit<InputPlaced, "turnId"> & { openingInputId: string };
export type StreamSessionEventsOptions = {
  sessionId: string;
  signal: AbortSignal;
  onSnapshot(snapshot: SessionViewSnapshotResource): void;
  onWork?(work: SessionWorkStatus): void;
  onEvent?(event: PiCloudEvent, position?: SessionPosition): void;
  onOutput?(event: SessionOutput, position?: SessionPosition): void;
  onObservedInput?(input: ObservedSessionInput): void;
  onToolProgress?(progress: ToolProgress): void;
  onRunObservation?(observation: RunObservation): void;
  onCompact?(command: ConversationCompactResource): void;
  onInputPlaced?(placement: InputPlaced): void;
  onInputQueue?(queue: InputQueueResource): void;
  onStatus(status: SessionStreamStatus): void;
  fetchImplementation?: FetchImplementation;
  retryDelayMs?: number;
  authorizationToken?: string;
};

function retryDelay(baseDelay: number, attempt: number): number {
  return Math.min(MAX_RETRY_DELAY_MS, baseDelay * 2 ** Math.min(attempt - 1, 4));
}

async function wait(delayMs: number, signal: AbortSignal): Promise<void> {
  if (signal.aborted) return;
  await new Promise<void>((resolvePromise) => {
    const timer = setTimeout(settle, delayMs);
    const onAbort = (): void => settle();
    function settle(): void {
      clearTimeout(timer);
      signal.removeEventListener("abort", onAbort);
      resolvePromise();
    }
    signal.addEventListener("abort", onAbort, { once: true });
  });
}

// Positions travel on the existing replay cursor, including chunked SSE frames.
function sourcePosition(cursor: string | undefined, session: string): SessionPosition | undefined {
  const parts = cursor?.split("/");
  if (parts?.length !== 8 || parts[1] !== session || !/^(0|[1-9][0-9]{0,18})$/.test(parts[5]!))
    return;
  return { historyFlow: parts[2]!, offset: parts[5]! };
}

async function consumeResponse(
  response: Response,
  options: StreamSessionEventsOptions,
  applied: { cursor: string | undefined },
): Promise<{ retryMs?: number }> {
  if (response.body === null) {
    throw new SessionStreamError("SSE response did not include a body", true);
  }
  const parser = new SseFrameParser();
  const decoder = new TextDecoder();
  const reader = response.body.getReader();
  let serverRetryMs: number | undefined;
  let snapshotReceived = false;
  let coveredPosition: SessionPosition | undefined;
  async function* readFrames() {
    while (!options.signal.aborted) {
      const chunk = await reader.read();
      if (chunk.done) return;
      yield* parser.push(decoder.decode(chunk.value, { stream: true }));
    }
  }
  const frames = readFrames();
  const json = (data: string): unknown => {
    try {
      return JSON.parse(data) as unknown;
    } catch {
      throw new SessionStreamError("SSE frame contained malformed JSON", false);
    }
  };
  try {
    for await (const frame of frames) {
      if (frame.retry !== undefined) serverRetryMs = frame.retry;
      if (frame.event === "stream.resume") {
        if (!applied.cursor)
          throw new SessionStreamError("Resume without a retained Session", false);
        snapshotReceived = true;
        continue;
      }
      if (frame.event === "stream.ready" && snapshotReceived) {
        options.onStatus({ phase: "live", attempt: 0 });
        continue;
      }
      let id = frame.id;
      let value: unknown = json(frame.data);
      let kind: "snapshot" | "event" = "event";
      let framed = false;
      if (frame.event === "stream.begin") {
        const header = value as { kind?: unknown };
        if (header?.kind !== "snapshot" && header?.kind !== "event")
          throw new SessionStreamError("Invalid stream value kind", false);
        kind = header.kind;
        framed = true;
        value = await parseChunked(async function* () {
          for (;;) {
            const next = await frames.next();
            if (next.done)
              throw new SessionStreamError("Session value interrupted before stream.end", true);
            if (next.value.event === "stream.end") {
              id = next.value.id;
              return;
            }
            if (next.value.event !== "stream.part")
              throw new SessionStreamError("Unexpected frame within Session value", false);
            const part = json(next.value.data);
            if (typeof part !== "string")
              throw new SessionStreamError("Invalid Session value part", false);
            yield part;
          }
        });
      } else if (frame.event?.startsWith("stream.")) {
        throw new SessionStreamError("Session value part has no beginning", false);
      }
      if (kind === "snapshot") {
        const snapshot = parseSessionViewSnapshotResource(value);
        if (snapshot.conversation.session.sessionId !== options.sessionId) {
          throw new SessionStreamError("SSE snapshot belongs to a different Session", false);
        }
        if (snapshot.compact && snapshot.compact.sessionId !== options.sessionId)
          throw new SessionStreamError("Compaction snapshot belongs to another Session", false);
        if (snapshot.work && snapshot.work.sessionId !== options.sessionId)
          throw new SessionStreamError("Work status belongs to another Session", false);
        const at = sourcePosition(id, options.sessionId);
        if (
          at &&
          snapshot.work?.historyFlow === at.historyFlow &&
          BigInt(snapshot.work.position) < BigInt(at.offset)
        )
          snapshot.work.position = at.offset;
        if (snapshot.conversation.timeline)
          snapshot.conversation.turns = displaySections(snapshot.conversation);
        coveredPosition = snapshot.work
          ? { historyFlow: snapshot.work.historyFlow, offset: snapshot.work.position }
          : at;
        options.onSnapshot(snapshot);
        applied.cursor = id;
        snapshotReceived = true;
        options.onStatus({ phase: "live", attempt: 0 });
        continue;
      }
      if (!snapshotReceived) {
        throw new SessionStreamError("SSE live event arrived before its Session snapshot", false);
      }
      if (
        frame.event === "session.work" ||
        (framed && (value as { type?: unknown })?.type === "session.work")
      ) {
        const work = parseSessionWorkStatus((value as { work?: unknown })?.work);
        if (work.sessionId !== options.sessionId)
          throw new SessionStreamError("Work status belongs to another Session", false);
        options.onWork?.(work);
        continue;
      }
      if (
        frame.event === "compact.updated" ||
        (framed && (value as { type?: unknown })?.type === "compact.updated")
      ) {
        const cmd = parseConversationCompactResource((value as { command?: unknown }).command);
        if (cmd.sessionId !== options.sessionId)
          throw new SessionStreamError("Compaction belongs to another Session", false);
        options.onCompact?.(cmd);
        continue;
      }
      if (
        frame.event === "input.placed" ||
        (framed &&
          (value as { type?: unknown })?.type === "input.placed" &&
          !("openingInputId" in (value as object)))
      ) {
        const p = parseInputPlaced(value);
        if (p.sessionId !== options.sessionId)
          throw new SessionStreamError("Placement belongs to another Session", false);
        options.onInputPlaced?.(p);
        continue;
      }
      if (
        frame.event === "input.queue" ||
        (framed && (value as { type?: unknown })?.type === "input.queue")
      ) {
        const observation = parseInputQueueObservation(value);
        if (observation.queue.sessionId !== options.sessionId)
          throw new SessionStreamError("Input queue belongs to another Session", false);
        options.onInputQueue?.(observation.queue);
        continue;
      }
      if (frame.event === "tool.progress") {
        const progress = parseToolProgress(value);
        if (progress.sessionId !== options.sessionId)
          throw new SessionStreamError("Tool progress belongs to another Session", false);
        options.onToolProgress?.(progress);
        continue;
      }
      if (
        frame.event === "run.activity" ||
        frame.event === "run.child_activity" ||
        frame.event === "run.path" ||
        frame.event === "run.execution"
      ) {
        const observation = parseRunObservation(value);
        if (observation.sessionId !== options.sessionId || observation.type !== frame.event)
          throw new SessionStreamError("Run observation identity is invalid", false);
        options.onRunObservation?.(observation);
        continue;
      }
      if (
        frame.event === "session.input.placed" ||
        (framed &&
          (value as { openingInputId?: unknown; type?: string }).openingInputId &&
          (value as { type?: string }).type === "input.placed")
      ) {
        const { openingInputId, ...entry } = value as { openingInputId: string };
        const placement = parseInputPlaced({ ...entry, turnId: openingInputId });
        if (placement.sessionId !== options.sessionId)
          throw new SessionStreamError("Wrong placement Session", false);
        const { turnId: sectionId, ...letter } = placement;
        options.onObservedInput?.({ ...letter, openingInputId: sectionId });
        // An independently settled Agent letter may precede output already on
        // screen. Resubscribe before fetching its ordered canonical page.
        if (
          placement.source === "agent" &&
          (!placement.position ||
            !coveredPosition ||
            coveredPosition.historyFlow !== placement.position.historyFlow ||
            BigInt(coveredPosition.offset) >= BigInt(placement.position.offset))
        ) {
          applied.cursor = undefined;
          return { retryMs: 0 };
        }
        if (placement.position) coveredPosition = placement.position;
        continue;
      }
      const positioned =
        frame.event === "session.output" ||
        (framed &&
          typeof value === "object" &&
          value !== null &&
          "openingInputId" in value &&
          "event" in value);
      const position = sourcePosition(id, options.sessionId);
      if (positioned) {
        const o = value as { event: Record<string, unknown>; openingInputId: string | null };
        if (
          !o.event ||
          typeof o.event !== "object" ||
          "turnId" in o.event ||
          (o.openingInputId !== null &&
            (typeof o.openingInputId !== "string" ||
              !/^[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}$/i.test(o.openingInputId)))
        )
          throw new SessionStreamError("Invalid positioned output", false);
        const { turnId: _validationKey, ...body } = parsePiCloudEvent({
          ...o.event,
          turnId: o.openingInputId ?? options.sessionId,
        });
        if (body.sessionId !== options.sessionId)
          throw new SessionStreamError("Wrong output Session", false);
        options.onOutput?.({ ...body, openingInputId: o.openingInputId }, position);
      } else {
        const event = parsePiCloudEvent(value);
        if (event.sessionId !== options.sessionId || (!framed && frame.event !== event.type))
          throw new SessionStreamError("SSE event identity is invalid", false);
        options.onEvent?.(event, position);
      }
      if (position) coveredPosition = position;
      applied.cursor = id;
    }
  } finally {
    await reader.cancel().catch(() => undefined);
  }
  return serverRetryMs === undefined ? {} : { retryMs: serverRetryMs };
}

export async function streamSessionEvents(options: StreamSessionEventsOptions): Promise<void> {
  const fetchImplementation = options.fetchImplementation ?? globalThis.fetch.bind(globalThis);
  const baseRetryDelay = options.retryDelayMs ?? DEFAULT_RETRY_DELAY_MS;
  if (!Number.isSafeInteger(baseRetryDelay) || baseRetryDelay < 0) {
    throw new TypeError("retryDelayMs must be a non-negative safe integer");
  }
  const applied: { cursor: string | undefined } = { cursor: undefined };
  let attempt = 0;
  let serverRetryMs: number | undefined;

  while (!options.signal.aborted) {
    options.onStatus({ phase: attempt === 0 ? "connecting" : "reconnecting", attempt });
    try {
      const response = await fetchImplementation(
        `/v1/sessions/${encodeURIComponent(options.sessionId)}/events`,
        {
          method: "GET",
          credentials: "same-origin",
          headers: {
            accept: "text/event-stream",
            ...(applied.cursor ? { "last-event-id": applied.cursor } : {}),
            ...(options.authorizationToken === undefined
              ? {}
              : { authorization: `Bearer ${options.authorizationToken}` }),
          },
          cache: "no-store",
          signal: options.signal,
        },
      );
      if (!response.ok) {
        await response.body?.cancel().catch(() => undefined);
        throw new SessionStreamError(
          `SSE request failed with HTTP ${String(response.status)}`,
          response.status >= 500 || response.status === 408 || response.status === 429,
        );
      }
      let result: Awaited<ReturnType<typeof consumeResponse>>;
      try {
        result = await consumeResponse(response, options, applied);
      } catch (error: unknown) {
        if (error instanceof SessionStreamError) throw error;
        const message =
          error instanceof Error ? error.message : "SSE stream violated the Session protocol";
        throw new SessionStreamError(
          message,
          error instanceof TypeError && /(?:terminated|fetch|network|socket)/iu.test(message),
        );
      }
      serverRetryMs = result.retryMs ?? serverRetryMs;
      if (options.signal.aborted) return;
      attempt += 1;
    } catch (error: unknown) {
      if (options.signal.aborted) return;
      if (
        error instanceof SessionStreamError ||
        (typeof error === "object" && error !== null && "retryable" in error)
      ) {
        const failure = error as Error & { retryable: boolean };
        if (!failure.retryable) {
          options.onStatus({ phase: "failed", attempt, message: failure.message });
          throw failure;
        }
      }
      attempt += 1;
    }
    const delayMs = serverRetryMs ?? retryDelay(baseRetryDelay, attempt);
    options.onStatus({ phase: "reconnecting", attempt, retryInMs: delayMs });
    await wait(delayMs, options.signal);
  }
}
import { parseToolProgress, type ToolProgress } from "@pi-cloud/protocol";
import { parseRunObservation, type RunObservation } from "@pi-cloud/protocol";
