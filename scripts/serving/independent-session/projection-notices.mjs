import { PostgresNotificationWake } from "@pi-cloud/database";

const channel = "pma_session_observation_hint";
const maxPendingNotices = 4096;
const uuid = /^[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}$/i;

export function rememberProjectionNotice(pending, notice) {
  const key = `${notice.partition}:${notice.tenantId}:${notice.sessionId}`;
  const previous = pending.get(key);
  if (previous ? notice.offset > previous.offset : pending.size < maxPendingNotices)
    pending.set(key, notice);
}

function parseNotice(payload) {
  const fields = payload.split(":");
  const [partition, tenantId, sessionId, offset] = fields;
  if (
    fields.length !== 4 ||
    !/^(0|[1-9][0-9]{0,3})$/.test(partition) ||
    !uuid.test(tenantId) ||
    !uuid.test(sessionId) ||
    !/^(0|[1-9][0-9]{0,18})$/.test(offset)
  )
    return;
  return { partition: Number(partition), tenantId, sessionId, offset: BigInt(offset) };
}

export function projectionNotices(pool) {
  const pending = new Map();
  let timer, flushing, closed;
  const schedule = () => {
    if (closed || timer || flushing || !pending.size) return;
    timer = setTimeout(() => {
      timer = undefined;
      const payloads = Array.from(
        pending.values(),
        ({ partition, tenantId, sessionId, offset }) =>
          `${partition}:${tenantId}:${sessionId}:${offset}`,
      );
      pending.clear();
      flushing = pool
        .query("select pg_notify($1,payload) from unnest($2::text[]) p(payload)", [
          channel,
          payloads,
        ])
        .catch((error) =>
          console.warn("session.observation.notice_unconfirmed", {
            code: error.code ?? error.name,
          }),
        )
        .finally(() => {
          flushing = undefined;
          schedule();
        });
    }, 25);
    timer.unref();
  };
  return {
    note(partition, { tenantId, sessionId }, offset) {
      if (closed) return;
      rememberProjectionNotice(pending, { partition, tenantId, sessionId, offset });
      schedule();
    },
    async close() {
      closed = true;
      clearTimeout(timer);
      await flushing;
    },
  };
}

export function watchProjectionNotices(connection, hint) {
  const wake = new PostgresNotificationWake(connection, channel, (payload) => {
    const notice = parseNotice(payload);
    if (notice) hint(notice);
    return true;
  });
  wake.refresh();
  const reconnect = setInterval(() => wake.refresh(), 1500);
  reconnect.unref();
  return async () => {
    clearInterval(reconnect);
    await wake.close();
  };
}
