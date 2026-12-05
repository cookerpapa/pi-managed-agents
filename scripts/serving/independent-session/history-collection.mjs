// A batch transaction removes only unreferenced data and saves its scan position.
// The queue is durable; process restarts do not postpone already-due work.
const dayMs = 24 * 60 * 60 * 1000;
export function startHistoryCollection(pool, source) {
  let timer,
    closed = false,
    pending;
  async function pass() {
    const { rows: due } =
      await pool.query(`select distinct b.partition from prune_gc_bounds b join fork_gc q using(tenant_id,flow_id)
      where q.not_before<=statement_timestamp()`);
    let floors = {},
      floorError;
    if (due.length) {
      try {
        floors = await source.partitionOffsets(
          due.map((row) => row.partition),
          "earliest",
        );
      } catch (error) {
        floorError = error;
      }
    }
    while (!closed) {
      const client = await pool.connect();
      try {
        await client.query("begin");
        await client.query("select set_config('pma.gc_floors',$1,true)", [JSON.stringify(floors)]);
        const { rows } = await client.query(`select collect_flow_batch(q.tenant_id) as more from (
          select tenant_id from fork_gc where not_before<=statement_timestamp() and flow_delivery_allows_gc(tenant_id,flow_id)
          order by not_before,tenant_id,flow_id limit 1) q`);
        await client.query("commit");
        if (!rows.length) break;
      } catch (error) {
        await client.query("rollback").catch(() => {});
        throw error;
      } finally {
        client.release();
      }
    }
    if (floorError) throw floorError;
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
