import fastifyWebsocket from "@fastify/websocket";
import Fastify from "fastify";
import { randomUUID } from "node:crypto";
import { once } from "node:events";
import WebSocket from "ws";
import { expect, it, vi } from "vitest";
import type { PiCloudEvent } from "@pi-cloud/protocol";
import { SessionEventStream } from "@pi-cloud/runtime-core/session-event-stream";
import { SessionEventHub } from "@pi-cloud/runtime-core/session-event-hub";
import { SessionLiveView } from "../../runtime-core/src/session-live-view.ts";
import { SessionLiveService } from "../src/session-live-service.ts";
import { SESSION_LINK_PATH, SessionMultiplexClient } from "../src/session-multiplex.ts";

const token = "private-test-session-credential",
  tenant = randomUUID(),
  session = randomUUID(),
  other = randomUUID();
const flow = randomUUID(),
  turnId = randomUUID();
function event(seq: number): PiCloudEvent {
  return {
    schemaVersion: 1,
    eventId: randomUUID(),
    sessionId: session,
    turnId,
    agentId: "root",
    occurredAt: new Date().toISOString(),
    seq,
    type: "assistant.text.delta",
    payload: { messageId: "answer", text: String(seq) },
  };
}
async function owner(ready = async () => {}, port = 0) {
  const app = Fastify(),
    view = new SessionLiveView(ready);
  app.register(fastifyWebsocket);
  new SessionLiveService({ token, stream: new SessionEventStream(view, view.eventHub) }).install(
    app,
  );
  const url = await app.listen({ host: "127.0.0.1", port });
  return {
    app,
    view,
    url,
    close: async () => {
      view.close();
      await app.close();
    },
  };
}
it("rejects a browser cookie at the private upgrade", async () => {
  const p = await owner();
  try {
    const ws = new WebSocket(p.url.replace("http", "ws") + SESSION_LINK_PATH, {
      headers: { cookie: "pi_cloud_session=browser" },
    });
    await once(ws, "error");
  } finally {
    await p.close();
  }
});
it("shares one physical link and one owner subscription per tenant/Session; two viewers resume at distinct positions", async () => {
  const p = await owner(),
    hub = new SessionEventHub(),
    client = new SessionMultiplexClient(p.url, token, hub);
  const watch = vi.spyOn(p.view.eventHub, "subscribe");
  try {
    const events = [event(1), event(2), event(3)];
    const put = (i: number) =>
      p.view.accept(tenant, events[i]!, flow, {
        topic: "tested",
        partition: 0,
        offset: "100",
        ordinal: i,
      });
    put(0);
    const a = await client.capture(tenant, session, undefined);
    put(1);
    const b = await client.capture(tenant, session, undefined);
    put(2);
    const third = await client.capture(tenant, other, undefined);
    expect(client.statistics()).toEqual({ connections: 1, subscriptions: 2 });
    expect(watch).toHaveBeenCalledTimes(2);
    const old = await client.capture(tenant, session, a.cursor),
      recent = await client.capture(tenant, session, b.cursor);
    expect(old.replay?.map((x) => x.event?.seq)).toEqual([2, 3]);
    expect(recent.replay?.map((x) => x.event?.seq)).toEqual([3]);
    p.view.waitForCursor = async (_t, _s, cursor) => {
      if (cursor === "invalidated-view") throw Error("stale cursor");
    };
    await expect(client.capture(tenant, session, "invalidated-view")).rejects.toThrow(
      "snapshot temporarily unavailable",
    );
    expect(client.statistics()).toEqual({ connections: 1, subscriptions: 2 });
    const foreign = await client.capture(tenant, other, a.cursor);
    expect(foreign.replay).toBeUndefined();
    foreign.release();
    old.release();
    recent.release();
    b.release();
    expect(client.statistics().subscriptions).toBe(2);
    a.release();
    third.release();
    expect(client.statistics()).toEqual({ connections: 0, subscriptions: 0 });
  } finally {
    client.close();
    await p.close();
  }
});
it("keeps an established viewer through owner loss, then sends only the missing suffix and readiness", async () => {
  const a = await owner(),
    hub = new SessionEventHub(),
    client = new SessionMultiplexClient(a.url, token, hub);
  const events = [event(1), event(2)],
    port = Number(new URL(a.url).port);
  let b: Awaited<ReturnType<typeof owner>> | undefined;
  const sub = hub.subscribe(tenant, session);
  try {
    a.view.accept(tenant, events[0]!, flow, {
      topic: "tested",
      partition: 0,
      offset: "8",
      ordinal: 0,
    });
    const first = await client.capture(tenant, session, undefined);
    expect(first.cursor).toBeTruthy();
    await a.close();
    const recovered = Promise.withResolvers<void>();
    b = await owner(() => recovered.promise, port);
    b.view.accept(tenant, events[0]!, flow, {
      topic: "tested",
      partition: 0,
      offset: "8",
      ordinal: 0,
    });
    expect(await sub.next(350)).toBe("heartbeat");
    b.view.accept(tenant, events[1]!, flow, {
      topic: "tested",
      partition: 0,
      offset: "9",
      ordinal: 0,
    });
    recovered.resolve();
    expect(await sub.next(3000)).toMatchObject({ event: { seq: 2 } });
    expect(await sub.next(3000)).toMatchObject({ ready: true });
    first.release();
  } finally {
    sub.close();
    client.close();
    if (b) await b.close();
  }
});

it("reassembles a large draft and resets only a viewer whose Flow was pruned", async () => {
  const p = await owner(),
    hub = new SessionEventHub(),
    client = new SessionMultiplexClient(p.url, token, hub);
  try {
    const first = event(1);
    if (first.type !== "assistant.text.delta") throw Error("Expected test text");
    const text = '分块🙂"'.repeat(30000);
    p.view.accept(tenant, { ...first, payload: { ...first.payload, text } }, flow, {
      topic: "tested",
      partition: 0,
      offset: "22",
      ordinal: 0,
    });
    const [large, peer] = await Promise.all([
      client.capture(tenant, session, undefined),
      client.capture(tenant, other, undefined),
    ]);
    expect(large.tail.events[0]).toMatchObject({ payload: { text } });
    const nextFlow = randomUUID();
    p.view.accept(tenant, event(1), nextFlow, {
      topic: "tested",
      partition: 0,
      offset: "23",
      ordinal: 0,
    });
    const refreshed = await client.capture(tenant, session, large.cursor);
    expect(refreshed.replay).toBeUndefined();
    expect(refreshed.tail.historyFlow).toBe(nextFlow);
    expect(client.statistics().connections).toBe(1);
    large.release();
    peer.release();
    refreshed.release();
  } finally {
    client.close();
    await p.close();
  }
});
