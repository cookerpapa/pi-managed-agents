import { createHash, timingSafeEqual } from "node:crypto";
import type { FastifyInstance } from "fastify";
import { NativeInputConfirmationSchema, type NativeInputConfirmation } from "@pi-cloud/protocol";
import { Value } from "typebox/value";
import type { SessionEventHub } from "@pi-cloud/runtime-core/session-event-hub";
import {
  INPUT_CONFIRMATIONS_PATH,
  INPUT_CONFIRMATION_WAIT_MS,
} from "./input-confirmation-client.ts";
import { SessionEventStream } from "@pi-cloud/runtime-core/session-event-stream";
import { installSessionLink } from "./session-multiplex.ts";

/** A read-only stream from the single projection owner. The public API has
 * already authenticated the tenant; no browser credential crosses this port. */
export class SessionLiveService {
  constructor(
    readonly options: {
      stream: SessionEventStream;
      token: string;
      inputConfirmations?: Pick<SessionEventHub, "watchInput">;
    },
  ) {}

  install(server: FastifyInstance): void {
    const hash = (value: string) => createHash("sha256").update(value).digest();
    const expected = hash(`Bearer ${this.options.token}`);
    server.post(INPUT_CONFIRMATIONS_PATH, async (request, reply) => {
      if (!timingSafeEqual(expected, hash(request.headers.authorization ?? "")))
        return reply.code(401).send();
      if (!Value.Check(NativeInputConfirmationSchema, request.body)) return reply.code(400).send();
      const confirmation = request.body as NativeInputConfirmation;
      const controller = new AbortController();
      const disconnected = () => controller.abort();
      reply.raw.once("close", disconnected);
      let watch: ReturnType<SessionEventHub["watchInput"]> | undefined;
      let timer: NodeJS.Timeout | undefined;
      try {
        const owner = await this.options.stream.owner(
          confirmation.tenantId,
          confirmation.sessionId,
        );
        if (owner)
          return reply
            .code(307)
            .header("location", new URL(INPUT_CONFIRMATIONS_PATH, owner).toString())
            .send();
        if (!this.options.inputConfirmations) return reply.code(503).send();
        watch = this.options.inputConfirmations.watchInput(confirmation);
        controller.signal.addEventListener("abort", () => watch?.close(), { once: true });
        if (controller.signal.aborted) {
          watch.close();
          return;
        }
        timer = setTimeout(() => watch?.close(), INPUT_CONFIRMATION_WAIT_MS);
        timer.unref();
        reply.hijack();
        reply.raw.writeHead(200, {
          "content-type": "text/event-stream",
          "cache-control": "no-cache, no-transform",
          "x-accel-buffering": "no",
        });
        reply.raw.write("event: ready\ndata: {}\n\n");
        reply.raw.flushHeaders();
        if (await watch.result)
          if (!reply.raw.destroyed)
            reply.raw.write(`event: applied\ndata: ${JSON.stringify(confirmation)}\n\n`);
        if (!reply.raw.destroyed && !reply.raw.writableEnded) reply.raw.end();
      } catch {
        if (reply.raw.headersSent) reply.raw.destroy();
        else if (!reply.raw.destroyed) await reply.code(503).send();
      } finally {
        clearTimeout(timer);
        watch?.close();
        reply.raw.off("close", disconnected);
        controller.abort();
      }
    });
    installSessionLink(server, this.options.stream, this.options.token);
  }
}
