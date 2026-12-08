import { EventEmitter } from "node:events";
import type { ServerResponse } from "node:http";
import type { ConversationDetailResource, PiCloudEvent } from "@pi-cloud/protocol";
import { afterEach, describe, expect, it, vi } from "vitest";
import { SessionEventStream } from "../src/session-event-stream.ts";
import { SessionEventHub, SessionEventSubscription } from "../src/session-event-hub.ts";
import { SessionLiveView } from "../src/session-live-view.ts";

afterEach(() => vi.useRealTimers());

function response() {
  const emitter = new EventEmitter();
  return Object.assign(emitter, {
    destroyed: false,
    writableEnded: false,
    frames: [] as string[],
    write(chunk: string): boolean {
      this.frames.push(chunk);
      return true;
    },
    close() {
      this.destroyed = true;
      emitter.emit("close");
    },
    destroy() {
      this.close();
    },
  });
}

describe("Session snapshot and live stream", () => {
  it("delivers tool calls and results across the initial history read without reloading history", async () => {
    vi.useFakeTimers();
    const hub = new SessionEventHub();
    const stream = new SessionEventStream(
      { snapshot: () => ({ canonicalThroughSequence: 0, highWaterMark: 0, events: [] }) },
      hub,
    );
    const publishTool = (n: number) => {
      const base = {
        schemaVersion: 1 as const,
        sessionId: "s",
        turnId: "turn",
        agentId: "root",
        occurredAt: new Date().toISOString(),
      };
      const toolCallId = `call-${n}`;
      hub.publish("t", {
        ...base,
        type: "tool.started",
        seq: 2 * n + 1,
        eventId: `start-${n}`,
        payload: { toolCallId, toolName: "bash", input: { command: "pwd" } },
      });
      hub.publish("t", {
        ...base,
        type: "tool.completed",
        seq: 2 * n + 2,
        eventId: `end-${n}`,
        payload: { toolCallId, outcome: "completed", output: `/workspace/${n}` },
      });
    };
    const loadCanonical = vi.fn(async () => {
      publishTool(0);
      return {
        conversation: { turns: [] } as unknown as ConversationDetailResource,
        canonicalThroughSequence: 0,
      };
    });
    const opened = await stream.open({ tenantId: "t", sessionId: "s", loadCanonical });
    const output = response();
    const running = opened.pipe(output as unknown as ServerResponse);
    try {
      await vi.advanceTimersByTimeAsync(0);
      for (let n = 1; n < 20; n++) publishTool(n);
      await vi.advanceTimersByTimeAsync(0);
      const events: PiCloudEvent[] = output.frames
        .filter((frame) => frame.startsWith("event: tool."))
        .map((frame) => JSON.parse(frame.split("\ndata: ")[1]!));
      expect(events.map((event) => event.seq)).toEqual(Array.from({ length: 40 }, (_, i) => i + 1));
      for (let n = 0; n < 20; n++) {
        expect(events[2 * n]).toMatchObject({
          type: "tool.started",
          payload: { toolCallId: `call-${n}` },
        });
        expect(events[2 * n + 1]).toMatchObject({
          type: "tool.completed",
          payload: { toolCallId: `call-${n}`, output: `/workspace/${n}` },
        });
      }
      expect(loadCanonical).toHaveBeenCalledTimes(1);
    } finally {
      output.close();
      await running;
    }
  });

  it("keeps the next Kafka draft if history advances during capture", async () => {
    vi.useFakeTimers();
    const view = new SessionLiveView(async () => {});
    const stream = new SessionEventStream(view, view.eventHub);
    const source = (offset: string) => ({ topic: "session-log", partition: 0, offset, ordinal: 0 });
    const publish = (seq: number, offset: string, text: string) =>
      view.accept(
        "t",
        {
          schemaVersion: 1,
          type: "assistant.text.delta",
          sessionId: "s",
          turnId: "turn",
          agentId: "root",
          occurredAt: new Date().toISOString(),
          eventId: "event-" + seq,
          seq,
          payload: { text, messageId: "answer-" + seq },
        },
        "flow",
        source(offset),
      );
    publish(1, "101", "draft represented by the next SQL read");
    const opened = await stream.open({
      tenantId: "t",
      sessionId: "s",
      loadCanonical: async () => {
        // A's commit arrived after the snapshot capture. B is a later record.
        publish(2, "102", "already represented in PostgreSQL");
        view.cover("t", "s", 2, "flow", source("102"));
        publish(3, "103", "next live draft");
        return {
          conversation: { turns: [] } as unknown as ConversationDetailResource,
          historyFlow: "flow",
          canonicalThroughSequence: 0,
          canonicalSource: source("102"),
        };
      },
    });
    const output = response();
    const running = opened.pipe(output as unknown as ServerResponse);
    try {
      await vi.advanceTimersByTimeAsync(0);
      const all = output.frames.join("");
      expect(all).toContain("next live draft");
      expect(all).not.toContain("already represented");
      expect(all).not.toContain("draft represented");
    } finally {
      output.close();
      await running;
      view.close();
    }
  });

  it("starts after a positioned snapshot when the covered Projector holder has been evicted", async () => {
    vi.useFakeTimers();
    const view = new SessionLiveView(async () => {});
    const stream = new SessionEventStream(view, view.eventHub);
    const opened = await stream.open({
      tenantId: "t",
      sessionId: "s",
      after: "t/s/flow/log/0/200/0/30",
      loadCanonical: async () => ({
        conversation: { turns: [] } as unknown as ConversationDetailResource,
        historyFlow: "flow",
        canonicalThroughSequence: 0,
        canonicalSource: { topic: "log", partition: 0, offset: "200" },
      }),
    });
    const output = response();
    const running = opened.pipe(output as unknown as ServerResponse);
    const event = {
      schemaVersion: 1 as const,
      type: "assistant.text.delta" as const,
      tenantId: "t",
      sessionId: "s",
      turnId: "turn",
      agentId: "root",
      occurredAt: new Date().toISOString(),
    };
    try {
      await vi.advanceTimersByTimeAsync(0);
      view.accept(
        "t",
        { ...event, eventId: "first-suffix", seq: 31, payload: { text: "new draft" } },
        "flow",
        { topic: "log", partition: 0, offset: "201", ordinal: 0 },
      );
      await vi.advanceTimersByTimeAsync(0);
      expect(output.frames.join("")).toContain("new draft");
      view.accept(
        "t",
        { ...event, eventId: "missing-gap", seq: 33, payload: { text: "gapped draft" } },
        "flow",
        { topic: "log", partition: 0, offset: "203", ordinal: 0 },
      );
      await vi.advanceTimersByTimeAsync(0);
      await running;
      expect(output.frames.join("")).not.toContain("gapped draft");
    } finally {
      output.close();
      await running;
      view.close();
    }
  });

  it("delivers activity after the snapshot without advancing sequence and suppresses post-terminal observations", async () => {
    vi.useFakeTimers();
    const hub = new SessionEventHub();
    const stream = new SessionEventStream(
      { snapshot: () => ({ canonicalThroughSequence: 0, highWaterMark: 0, events: [] }) },
      hub,
    );
    const opened = await stream.open({
      tenantId: "t",
      sessionId: "s",
      loadCanonical: async () => ({
        conversation: {
          turns: [{ turnId: "turn", runId: "run", state: "running" }],
        } as unknown as ConversationDetailResource,
        canonicalThroughSequence: 0,
      }),
    });
    const output = response(),
      running = opened.pipe(output as unknown as ServerResponse);
    await vi.advanceTimersByTimeAsync(0);
    const activity = {
      type: "run.activity" as const,
      generation: 1,
      sessionId: "s",
      turnId: "turn",
      runId: "run",
      phase: "waiting_model" as const,
      revision: 1,
      observedAt: Date.now(),
      lastActivityAt: Date.now(),
    };
    hub.publishObservation("t", activity);
    await vi.advanceTimersByTimeAsync(0);
    expect(output.frames.filter((f) => f.startsWith("event: run.activity"))).toHaveLength(1);
    hub.publish("t", {
      schemaVersion: 1,
      eventId: "e",
      sessionId: "s",
      turnId: "turn",
      agentId: "root",
      seq: 1,
      occurredAt: new Date().toISOString(),
      type: "turn.cancelled",
      payload: { reason: "user_request", forced: false },
    });
    hub.publishObservation("t", { ...activity, revision: 2 });
    await vi.advanceTimersByTimeAsync(0);
    expect(output.frames.join("")).toContain("turn.cancelled");
    expect(output.frames.filter((f) => f.startsWith("event: run.activity"))).toHaveLength(1);
    output.close();
    await running;
  });
  it("finishes each idle read at its heartbeat boundary instead of retaining wait reactions", async () => {
    vi.useFakeTimers();
    const subscription = new SessionEventSubscription("t", "s", () => {});
    let settled = 0;
    const first = subscription.next(10).then((result) => {
      settled++;
      return result;
    });
    await vi.advanceTimersByTimeAsync(10);
    expect(settled).toBe(1);
    expect(await first).toBe("heartbeat");
    expect(vi.getTimerCount()).toBe(0);
    for (let i = 0; i < 100; i++) {
      const next = subscription.next(10);
      await vi.advanceTimersByTimeAsync(10);
      expect(await next).toBe("heartbeat");
    }
    const pending = subscription.next(10);
    subscription.close();
    expect(await pending).toBeUndefined();
    expect(vi.getTimerCount()).toBe(0);
  });
  it("keeps at most one pending read during idle heartbeats and delivers the next event once", async () => {
    vi.useFakeTimers();
    const hub = new SessionEventHub();
    const stream = new SessionEventStream(
      { snapshot: () => ({ canonicalThroughSequence: 0, highWaterMark: 0, events: [] }) },
      hub,
      { heartbeatIntervalMs: 10 },
    );
    const opened = await stream.open({
      tenantId: "t",
      sessionId: "s",
      loadCanonical: async () => ({
        conversation: { turns: [] } as unknown as ConversationDetailResource,
        canonicalThroughSequence: 0,
      }),
    });
    const output = response();
    const running = opened.pipe(output as unknown as ServerResponse);
    await vi.advanceTimersByTimeAsync(35);
    expect(output.frames.filter((frame) => frame.startsWith(":"))).toHaveLength(3);
    const event: PiCloudEvent = {
      schemaVersion: 1,
      eventId: "event",
      sessionId: "s",
      turnId: "turn",
      agentId: "root",
      seq: 1,
      occurredAt: new Date().toISOString(),
      type: "assistant.text.delta",
      payload: { text: "after idle" },
    };
    hub.publish("t", event);
    await vi.advanceTimersByTimeAsync(1);
    expect(output.frames.filter((frame) => frame.includes("after idle"))).toHaveLength(1);
    output.close();
    await expect(running).resolves.toBeUndefined();
    expect(vi.getTimerCount()).toBe(0);
  });

  it("captures the immutable tail before PG so concurrent eviction needs no read retry", async () => {
    const hub = new SessionEventHub();
    let loads = 0;
    let captured = false;
    const stream = new SessionEventStream(
      {
        snapshot: () => {
          captured = true;
          return { canonicalThroughSequence: 0, highWaterMark: 0, events: [] };
        },
      },
      hub,
    );
    const opened = await stream.open({
      tenantId: "t",
      sessionId: "s",
      loadCanonical: async () => {
        expect(captured).toBe(true);
        loads++;
        return {
          conversation: { marker: "completed", turns: [] } as unknown as ConversationDetailResource,
          canonicalThroughSequence: 4,
        };
      },
    });
    const output = response();
    output.write = (chunk) => {
      output.frames.push(chunk);
      if (chunk.includes("stream.end")) output.close();
      return true;
    };
    await opened.pipe(output as unknown as ServerResponse);
    expect(loads).toBe(1);
    expect(output.frames.join("")).toContain("completed");
    hub.onApplicationShutdown();
  });

  it("releases a stalled socket without holding another reader or the snapshot", async () => {
    vi.useFakeTimers();
    const hub = new SessionEventHub();
    const stream = new SessionEventStream(
      {
        snapshot: () => ({ canonicalThroughSequence: 0, highWaterMark: 0, events: [] }),
      },
      hub,
      { sendTimeoutMs: 5 },
    );
    const opened = await stream.open({
      tenantId: "t",
      sessionId: "s",
      loadCanonical: async () => ({
        conversation: { turns: [] } as unknown as ConversationDetailResource,
        canonicalThroughSequence: 0,
      }),
    });
    const output = response();
    output.write = () => false;
    const running = opened.pipe(output as unknown as ServerResponse);
    await vi.advanceTimersByTimeAsync(6);
    await running;
    expect(output.destroyed).toBe(true);
    expect(vi.getTimerCount()).toBe(0);
  });
});

it("withholds a regressed snapshot for the same history and replaces a pruned history", async () => {
  const hub = new SessionEventHub(),
    release = vi.fn();
  let flow = "old-flow";
  const tails = {
    snapshot: () => ({
      historyFlow: flow,
      canonicalThroughSequence: 0,
      highWaterMark: 0,
      events: [],
    }),
    capture: async () => ({ tail: tails.snapshot(), release }),
  };
  const stream = new SessionEventStream(tails, hub);
  const options = {
    tenantId: "tenant",
    sessionId: "session",
    after: "tenant/session/old-flow/topic/0/102/0/3",
    loadCanonical: async () => ({
      historyFlow: flow,
      canonicalThroughSequence: 0,
      conversation: { turns: [] } as unknown as ConversationDetailResource,
    }),
  };
  await expect(stream.open(options)).rejects.toThrow("catching up");
  expect(release).toHaveBeenCalledTimes(1);
  flow = "pruned-flow";
  const fresh = await stream.open(options);
  fresh.close();
  expect(release).toHaveBeenCalledTimes(2);
});

it("restores the latest compact outcome on cursor resume without replaying transcript rows", async () => {
  vi.useFakeTimers();
  const hub = new SessionEventHub();
  const command = {
    sessionId: "session",
    commandId: "cmd",
    turnId: "turn",
    runId: "turn",
    state: "no_op" as const,
    acceptedAt: new Date().toISOString(),
    nativeSequence: 5,
    initialOperation: true,
    replayed: false,
    mailboxPosition: "2",
  };
  const cursor = "tenant/session/flow/topic/0/10/0/3";
  const tail = { historyFlow: "flow", canonicalThroughSequence: 3, highWaterMark: 3, events: [] };
  const stream = new SessionEventStream(
    { snapshot: () => tail, capture: async () => ({ tail, cursor, replay: [], release() {} }) },
    hub,
  );
  const opened = await stream.open({
    tenantId: "tenant",
    sessionId: "session",
    after: cursor,
    loadCanonical: async () => ({
      historyFlow: "flow",
      canonicalThroughSequence: 3,
      compact: command,
      conversation: { turns: [] } as unknown as ConversationDetailResource,
    }),
  });
  const output = response(),
    running = opened.pipe(output as unknown as ServerResponse);
  try {
    await vi.advanceTimersByTimeAsync(0);
    expect(output.frames.filter((f) => f.includes("event: compact.updated"))).toHaveLength(1);
    expect(output.frames.join("")).toContain('"state":"no_op"');
    expect(output.frames.join("")).not.toContain("event: snapshot");
    hub.publishCompact(
      "tenant",
      {
        ...command,
        commandId: "later",
        state: "queued",
        turnId: null,
        runId: null,
        nativeSequence: 0,
        mailboxPosition: "3",
      },
      "flow",
    );
    await vi.advanceTimersByTimeAsync(0);
    expect(output.frames.filter((f) => f.includes("event: compact.updated"))).toHaveLength(2);
  } finally {
    output.close();
    await running;
  }
});
