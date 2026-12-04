// Private Session API <-> partition owner protocol. Browser authorization and
// canonical history stay at the public API. Only requested tails cross this link.
import { createHash, randomUUID, timingSafeEqual } from "node:crypto";
import { setImmediate as yieldIO } from "node:timers/promises";
import type { FastifyInstance } from "fastify";
import WebSocket from "ws";
import { parseUuidPathParameter } from "@pi-cloud/protocol";
import {
  SessionEventHub,
  type SessionEventSubscription,
  type SessionEventWake,
} from "@pi-cloud/runtime-core/session-event-hub";
import type {
  SessionEventStream,
  LiveSessionTailSource,
} from "@pi-cloud/runtime-core/session-event-stream";
import type { LiveSessionTailSnapshot } from "@pi-cloud/runtime-core/session-event-stream";

export const SESSION_LINK_PATH = "/internal/v1/session-link";
const maxMessage = 32 * 1024 * 1024,
  maxFragments = 128,
  chunkSize = 16 * 1024;
type Capture = { tail: LiveSessionTailSnapshot; cursor?: string; replay?: SessionEventWake[] };
type Request = {
  op: "watch" | "capture" | "leave";
  id: string;
  tenant?: string;
  session?: string;
  request?: string;
  after?: string;
};
type Reply =
  | { op: "attached"; id: string; resumed: boolean; replay: SessionEventWake[]; cursor?: string }
  | { op: "capture"; id: string; request: string; value: Capture }
  | { op: "unavailable"; id: string; request: string }
  | { op: "wake"; id: string; item: SessionEventWake }
  | { op: "move"; id: string; owner: string }
  | { op: "reset"; id: string };
function address(origin: string) {
  const u = new URL(origin);
  if (!["http:", "https:", "ws:", "wss:"].includes(u.protocol) || u.username || u.password)
    throw Error("Invalid Session owner");
  u.protocol = ["https:", "wss:"].includes(u.protocol) ? "wss:" : "ws:";
  u.pathname = SESSION_LINK_PATH;
  u.search = "";
  u.hash = "";
  return u.href;
}
function write(ws: WebSocket, data: string) {
  return new Promise<void>((ok, fail) => ws.send(data, (e) => (e ? fail(e) : ok())));
}
const pendingBytes = new WeakMap<WebSocket, number>();
async function send(ws: WebSocket, msg: Reply, current: () => boolean) {
  if (!current()) return;
  const data = JSON.stringify(msg),
    bytes = Buffer.byteLength(data);
  if (bytes > maxMessage) throw Error("Session transfer exceeds its budget");
  const outstanding = (pendingBytes.get(ws) ?? 0) + bytes;
  if (outstanding > 2 * maxMessage) {
    ws.terminate();
    throw Error("Owner link exceeded its pending byte budget");
  }
  pendingBytes.set(ws, outstanding);
  try {
    if (data.length <= chunkSize) {
      await write(ws, data);
      return;
    }
    const transfer = randomUUID();
    for (let i = 0; i < data.length && current(); i += chunkSize) {
      await write(
        ws,
        JSON.stringify({
          op: "part",
          id: msg.id,
          transfer,
          last: i + chunkSize >= data.length,
          data: data.slice(i, i + chunkSize),
        }),
      );
      await yieldIO();
    }
  } finally {
    pendingBytes.set(ws, (pendingBytes.get(ws) ?? bytes) - bytes);
  }
}
export function installSessionLink(
  server: FastifyInstance,
  stream: SessionEventStream,
  token: string,
) {
  const expected = createHash("sha256")
    .update("Bearer " + token)
    .digest();
  // SupervisorControlRuntime owns the single Fastify websocket plugin on this port.
  // Register a route through its dispatcher so each upgrade is handled exactly once.
  server.register(async (scope) => {
    if (!scope.hasDecorator("websocketServer"))
      throw Error("Session link requires the shared Fastify WebSocket dispatcher");
    scope.get(
      SESSION_LINK_PATH,
      {
        websocket: true,
        preValidation: async (request, reply) => {
          if (
            !timingSafeEqual(
              expected,
              createHash("sha256")
                .update(request.headers.authorization ?? "")
                .digest(),
            )
          )
            await reply.code(401).send();
        },
      },
      (ws: WebSocket) => {
        let alive = true;
        ws.on("pong", () => {
          alive = true;
        });
        const heartbeat = setInterval(() => {
          if (!alive) {
            ws.terminate();
            return;
          }
          alive = false;
          ws.ping();
        }, 15000);
        heartbeat.unref();
        type Channel = {
          tenant: string;
          session: string;
          sub?: SessionEventSubscription;
          capturing: boolean;
        };
        const subs = new Map<string, Channel>();
        const drop = (id: string) => {
          subs.get(id)?.sub?.close();
          subs.delete(id);
        };
        const capture = (c: Channel, after?: string): Capture => {
          const tail = stream.tails.snapshot(c.tenant, c.session);
          const cursor = stream.tails.sourceTail?.latest(
            c.tenant,
            c.session,
            tail.historyFlow,
            tail.highWaterMark,
          );
          const replay =
            after &&
            stream.tails.sourceTail?.after(
              c.tenant,
              c.session,
              tail.historyFlow,
              after,
              tail.highWaterMark,
            );
          return { tail, ...(cursor ? { cursor } : {}), ...(replay ? { replay } : {}) };
        };
        const handle = async (m: Request) => {
          if (typeof m.id !== "string" || m.id.length > 128) throw Error("Invalid channel");
          const id = m.id;
          if (m.op === "leave") {
            drop(id);
            return;
          }
          if (m.after !== undefined && (typeof m.after !== "string" || m.after.length > 512))
            throw Error("Invalid cursor");
          if (m.op === "capture") {
            const ch = subs.get(id);
            if (!ch?.sub || ch.capturing || typeof m.request !== "string" || m.request.length > 128)
              throw Error("Invalid capture");
            ch.capturing = true;
            try {
              if (m.after) await stream.tails.waitForCursor?.(ch.tenant, ch.session, m.after);
              await send(
                ws,
                { op: "capture", id, request: m.request, value: capture(ch, m.after) },
                () => subs.get(id) === ch,
              );
            } catch {
              if (subs.get(id) === ch && ws.readyState === WebSocket.OPEN)
                await write(ws, JSON.stringify({ op: "unavailable", id, request: m.request }));
            } finally {
              ch.capturing = false;
            }
            return;
          }
          if (m.op !== "watch" || subs.has(id) || subs.size >= 65536)
            throw Error("Invalid subscription");
          const ch: Channel = {
            tenant: parseUuidPathParameter(m.tenant, "tenant"),
            session: parseUuidPathParameter(m.session, "session"),
            capturing: false,
          };
          subs.set(id, ch);
          const current = () => subs.get(id) === ch && ws.readyState === WebSocket.OPEN;
          const owner = await stream.owner(ch.tenant, ch.session);
          if (!current()) return;
          if (owner) {
            await send(ws, { op: "move", id, owner }, current);
            drop(id);
            return;
          }
          await stream.tails.waitForSession?.(ch.tenant, ch.session);
          if (m.after) await stream.tails.waitForCursor?.(ch.tenant, ch.session, m.after);
          if (!current()) return;
          ch.sub = stream.hub.subscribe(ch.tenant, ch.session);
          const state = capture(ch, m.after);
          await send(
            ws,
            {
              op: "attached",
              id,
              resumed: state.replay !== undefined,
              replay: state.replay ?? [],
              ...(state.cursor ? { cursor: state.cursor } : {}),
            },
            current,
          );
          while (current()) {
            const item = await ch.sub.next();
            if (
              !item ||
              (!item.event &&
                !item.placement &&
                !item.compact &&
                !item.work &&
                !item.inputQueue &&
                !item.observation &&
                !item.progress)
            ) {
              if (current()) await send(ws, { op: "reset", id }, current);
              drop(id);
              return;
            }
            await send(ws, { op: "wake", id, item }, current);
          }
        };
        ws.on("error", () => ws.terminate());
        ws.on("close", () => {
          clearInterval(heartbeat);
          for (const id of subs.keys()) drop(id);
        });
        ws.on("message", (raw) => {
          let m: Request;
          if (Buffer.byteLength(raw.toString()) > 8192) {
            ws.close(1009);
            return;
          }
          try {
            m = JSON.parse(raw.toString());
          } catch {
            ws.close(1002);
            return;
          }
          void handle(m).catch(() => {
            const id = m?.id;
            if (typeof id !== "string") {
              ws.close(1002);
              return;
            }
            drop(id);
            if (ws.readyState === WebSocket.OPEN)
              void write(ws, JSON.stringify({ op: "reset", id })).catch(() => ws.terminate());
          });
        });
      },
    );
  });
}

type Pending = {
  request: string;
  after?: string;
  resolve: (value: Capture) => void;
  reject: (err: Error) => void;
};
type Channel = {
  key: string;
  tenant: string;
  session: string;
  address: string;
  id: string;
  refs: number;
  ready: boolean;
  connectedOnce: boolean;
  last?: string;
  queue: Pending[];
  sent: boolean;
  redirects: number;
};
type Link = {
  ws: WebSocket;
  channels: Map<string, Channel>;
  partials: Map<string, { id: string; chunks: string[]; bytes: number }>;
  bytes: number;
};
export class SessionMultiplexClient implements LiveSessionTailSource {
  readonly #home: string;
  readonly #links = new Map<string, Link>();
  readonly #channels = new Map<string, Channel>();
  readonly #retries = new Map<Channel, NodeJS.Timeout>();
  #closed = false;
  constructor(
    origin: string,
    readonly token: string,
    readonly hub: SessionEventHub,
  ) {
    this.#home = address(origin);
  }
  snapshot(): LiveSessionTailSnapshot {
    throw Error("Remote Session needs an attached capture");
  }
  statistics() {
    return { connections: this.#links.size, subscriptions: this.#channels.size };
  }
  #send(link: Link, m: Request) {
    if (link.ws.readyState === WebSocket.OPEN)
      link.ws.send(JSON.stringify(m), (e) => {
        if (e) link.ws.terminate();
      });
  }
  #watch(c: Channel, link: Link) {
    this.#send(link, {
      op: "watch",
      id: c.id,
      tenant: c.tenant,
      session: c.session,
      ...(c.last ? { after: c.last } : {}),
    });
  }
  #attach(c: Channel) {
    if (!c.refs || this.#closed) return;
    let link = this.#links.get(c.address);
    if (!link) {
      const url = c.address;
      const ws = new WebSocket(url, {
        headers: { authorization: "Bearer " + this.token },
        maxPayload: 256 * 1024,
        perMessageDeflate: false,
        handshakeTimeout: 5000,
      });
      const fresh: Link = { ws, channels: new Map(), partials: new Map(), bytes: 0 };
      this.#links.set(url, fresh);
      link = fresh;
      ws.on("open", () => {
        for (const channel of fresh.channels.values()) this.#watch(channel, fresh);
      });
      ws.on("error", () => ws.terminate());
      ws.on("close", () => {
        if (this.#links.get(url) === fresh) this.#links.delete(url);
        for (const ch of fresh.channels.values()) this.#retry(ch);
        fresh.channels.clear();
        fresh.partials.clear();
      });
      ws.on("message", (raw) => {
        try {
          let m = JSON.parse(raw.toString());
          if (!fresh.channels.has(m.id)) return;
          if (m.op === "part") {
            if (typeof m.data !== "string" || typeof m.transfer !== "string")
              throw Error("Invalid fragment");
            let a = fresh.partials.get(m.transfer);
            if (!a) {
              if (fresh.partials.size >= maxFragments) throw Error("Transfer limit");
              a = { id: m.id, chunks: [], bytes: 0 };
              fresh.partials.set(m.transfer, a);
            }
            if (a.id !== m.id) throw Error("Channel changed");
            const bytes = Buffer.byteLength(m.data);
            a.bytes += bytes;
            fresh.bytes += bytes;
            if (a.bytes > maxMessage || fresh.bytes > 2 * maxMessage)
              throw Error("Transfer budget");
            a.chunks.push(m.data);
            if (!m.last) return;
            fresh.bytes -= a.bytes;
            fresh.partials.delete(m.transfer);
            m = JSON.parse(a.chunks.join(""));
            if (m.id !== a.id) throw Error("Channel changed");
          }
          this.#receive(fresh, m);
        } catch {
          ws.terminate();
        }
      });
    }
    c.id = randomUUID();
    link.channels.set(c.id, c);
    if (link.ws.readyState === WebSocket.OPEN) this.#watch(c, link);
  }
  #retry(c: Channel) {
    if (!c.refs || this.#closed || this.#retries.has(c)) return;
    c.ready = false;
    c.sent = false;
    c.address = this.#home;
    c.redirects = 0;
    const timer = setTimeout(() => {
      this.#retries.delete(c);
      this.#attach(c);
    }, 250);
    timer.unref();
    this.#retries.set(c, timer);
  }
  #detach(c: Channel) {
    const link = this.#links.get(c.address);
    if (!link || link.channels.get(c.id) !== c) return;
    link.channels.delete(c.id);
    this.#send(link, { op: "leave", id: c.id });
    for (const [key, a] of link.partials)
      if (a.id === c.id) {
        link.bytes -= a.bytes;
        link.partials.delete(key);
      }
    if (!link.channels.size) {
      this.#links.delete(c.address);
      link.ws.close();
    }
  }
  #next(c: Channel, link: Link) {
    const p = c.queue[0];
    if (!p || !c.ready || c.sent) return;
    c.sent = true;
    this.#send(link, {
      op: "capture",
      id: c.id,
      request: p.request,
      ...(p.after ? { after: p.after } : {}),
    });
  }
  #wake(c: Channel, w: SessionEventWake) {
    const target =
      w.event?.sessionId ??
      w.placement?.sessionId ??
      w.work?.sessionId ??
      w.compact?.sessionId ??
      w.progress?.sessionId ??
      w.observation?.sessionId ??
      w.inputQueue?.sessionId;
    if (target !== c.session) throw Error("Misdirected Session event");
    if (w.event) {
      this.hub.publish(c.tenant, w.event, w.historyFlow, w.cursor);
      if (w.cursor) c.last = w.cursor;
    } else if (w.placement) this.hub.publishPlacement(c.tenant, w.placement, w.historyFlow);
    else if (w.progress) this.hub.publishProgress(c.tenant, w.progress);
    else if (w.observation) this.hub.publishObservation(c.tenant, w.observation);
    else if (w.work) this.hub.publishWork(c.tenant, w.work);
    else if (w.compact) this.hub.publishCompact(c.tenant, w.compact, w.historyFlow);
    else if (w.inputQueue) this.hub.publishInputQueue(c.tenant, w.inputQueue);
  }
  #receive(link: Link, m: Reply) {
    const c = link.channels.get(m.id);
    if (!c || this.#links.get(c.address) !== link) return;
    if (m.op === "move") {
      this.#detach(c);
      if (++c.redirects > 3) {
        this.#retry(c);
        return;
      }
      c.address = address(m.owner);
      this.#attach(c);
      return;
    }
    if (m.op === "reset") {
      this.#detach(c);
      this.#retry(c);
      return;
    }
    if (m.op === "attached") {
      if (c.connectedOnce && !m.resumed) {
        delete c.last;
        this.hub.resyncSession(c.tenant, c.session);
      }
      for (const w of m.replay) this.#wake(c, w);
      if (c.connectedOnce && m.resumed) this.hub.resumeSession(c.tenant, c.session);
      if (m.cursor) c.last = m.cursor;
      c.connectedOnce = true;
      c.ready = true;
      c.redirects = 0;
      this.#next(c, link);
      return;
    }
    if (m.op === "wake") {
      this.#wake(c, m.item);
      return;
    }
    if (m.op === "capture" || m.op === "unavailable") {
      const p = c.queue[0];
      if (!p || p.request !== m.request) return;
      c.queue.shift();
      c.sent = false;
      if (m.op === "capture") p.resolve(m.value);
      else p.reject(Error("Session snapshot temporarily unavailable"));
      this.#next(c, link);
    }
  }
  async capture(tenant: string, session: string, after: string | undefined, signal?: AbortSignal) {
    if (this.#closed) throw Error("Session transport closed");
    signal?.throwIfAborted();
    const key = tenant + "/" + session;
    let c = this.#channels.get(key);
    if (!c) {
      c = {
        key,
        tenant,
        session,
        id: "",
        refs: 0,
        ready: false,
        connectedOnce: false,
        address: this.#home,
        queue: [],
        sent: false,
        redirects: 0,
      };
      this.#channels.set(key, c);
    }
    const channel = c;
    if (c.queue.length >= 1024) throw Error("Pending snapshot limit reached");
    c.refs++;
    if (c.refs === 1) this.#attach(c);
    let released = false;
    const release = () => {
      if (released) return;
      released = true;
      if (--channel.refs === 0) {
        const timer = this.#retries.get(channel);
        clearTimeout(timer);
        this.#retries.delete(channel);
        this.#detach(channel);
        this.#channels.delete(key);
      }
    };
    const result = Promise.withResolvers<Capture>();
    const p: Pending = {
      request: randomUUID(),
      ...(after ? { after } : {}),
      resolve: result.resolve,
      reject: result.reject,
    };
    const cancel = () => result.reject(Error("Session capture interrupted"));
    const timeout = setTimeout(cancel, 15000);
    timeout.unref();
    signal?.addEventListener("abort", cancel, { once: true });
    c.queue.push(p);
    const link = this.#links.get(c.address);
    if (link) this.#next(c, link);
    try {
      return { ...(await result.promise), release };
    } catch (e) {
      const at = c.queue.indexOf(p);
      if (at >= 0) c.queue.splice(at, 1);
      if (at === 0 && c.sent) {
        // Retire this wire identity so a late capture cannot satisfy another viewer.
        this.#detach(c);
        this.#retry(c);
      }
      release();
      throw e;
    } finally {
      clearTimeout(timeout);
      signal?.removeEventListener("abort", cancel);
    }
  }
  close() {
    this.#closed = true;
    for (const t of this.#retries.values()) clearTimeout(t);
    this.#retries.clear();
    for (const c of this.#channels.values()) {
      this.hub.resyncSession(c.tenant, c.session);
      for (const p of c.queue) p.reject(Error("Session transport closed"));
    }
    for (const l of this.#links.values()) l.ws.terminate();
    this.#links.clear();
    this.#channels.clear();
  }
}
