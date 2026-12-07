import { AsyncLocalStorage } from "node:async_hooks";
import { channel } from "node:diagnostics_channel";

type RequestEvent = { request: object & { method: string } };

let outgoing: AsyncLocalStorage<() => void> | undefined;

function submissions(): AsyncLocalStorage<() => void> {
  if (outgoing) return outgoing;
  const context = new AsyncLocalStorage<() => void>();
  const pending = new WeakMap<object, () => void>();
  channel("undici:request:create").subscribe((event) => {
    const { request } = event as RequestEvent;
    const sent = context.getStore();
    // Proxy CONNECT and unrelated requests never acknowledge a tool POST.
    if (sent && request.method === "POST") pending.set(request, sent);
  });
  channel("undici:request:bodySent").subscribe((event) => {
    const { request } = event as RequestEvent;
    const sent = pending.get(request);
    pending.delete(request);
    sent?.();
  });
  return (outgoing = context);
}

/** Run exactly one tool POST. Undici's bodySent means the complete request
 * reached the socket, including when a response is still pending. */
export function observeToolPost<T>(send: () => Promise<T>, submitted?: () => void): Promise<T> {
  if (!submitted) return send();
  let reported = false;
  return submissions().run(() => {
    if (reported) return;
    reported = true;
    submitted();
  }, send);
}
