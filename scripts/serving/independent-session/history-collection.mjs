// A batch transaction removes only unreferenced data and saves its scan position.
// The queue is durable; process restarts do not postpone already-due work.
const dayMs = 24 * 60 * 60 * 1000;
export function startHistoryCollection(pool) {
  let timer,
    closed = false,
    pending;
  async function pass() {
    while (!closed) {
      const { rows } = await pool.query(`select collect_flow_batch(q.tenant_id) as more from (
        select tenant_id from fork_gc where not_before<=statement_timestamp() and flow_delivery_allows_gc(tenant_id,flow_id)
        order by not_before,tenant_id,flow_id limit 1) q`);
      if (!rows.length) return;
    }
  }
  function run() {
    let wait = dayMs;
    pending = pass()
      .catch(() => {
        wait = 60000;
        console.warn("session.history_collection.retry");
      })
      .finally(() => {
        if (!closed) {
          timer = setTimeout(run, wait);
          timer.unref();
        }
      });
  }
  run();
  return {
    async close() {
      closed = true;
      clearTimeout(timer);
      await pending;
    },
  };
}
