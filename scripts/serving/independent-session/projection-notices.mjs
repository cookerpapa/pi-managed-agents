import { PostgresNotificationWake } from "@pi-cloud/database";

const channel = "pma_session_observation_hint";

export function projectionNotices(pool) {
  const pending = new Map();
  let timer, flushing, closed;
  const schedule = () => {
    if (closed || timer || flushing || !pending.size) return;
    timer = setTimeout(() => {
      timer = undefined;
      const payloads = [...pending.values()];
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
    note(partition, scope, offset) {
      pending.set(partition, `${partition}:${scope.tenantId}:${scope.sessionId}:${offset}`);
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
  const wake = new PostgresNotificationWake(connection, channel, () => {
    hint();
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
