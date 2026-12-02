// The scheduler polls independently of the producer. A hint only shortens the
// time until the next pull; its position is never used as proof.
import { sql } from "kysely";

export async function settleSealRange(db, snapshot, bound, current, pageSize = 64, schema) {
  return db.transaction().execute(async (tx) => {
    await sql`set local synchronous_commit=on`.execute(tx);
    await sql`set local lock_timeout='250ms'`.execute(tx);
    if (!current()) return;
    const settle = schema ? sql.id(schema, "settle_session_seals") : sql.id("settle_session_seals");
    const {
      rows: [row],
    } =
      await sql`select ${settle}(${snapshot.topic},${bound.partition},${bound.certifiedFrom ?? bound.replayFrom}::bigint,
      ${bound.throughControlOffset ?? bound.throughSealOffset}::bigint,${snapshot.databaseStart},${pageSize}) as settled`.execute(
        tx,
      );
    if (!current()) throw Error("Partition changed during control settlement");
    return BigInt(row.settled);
  });
}

export function observeSessionSeals({
  db,
  schema,
  pull,
  current,
  onError,
  intervalMs = 1500,
  hintMs = 200,
}) {
  const settled = new Map();
  let timer,
    periodic,
    running,
    closed = false,
    again = false;
  async function sweep() {
    const snapshot = await pull();
    for (const bound of snapshot.partitions) {
      const latest = bound.throughControlOffset ?? bound.throughSealOffset;
      if (closed || latest == null) continue;
      const high = BigInt(latest);
      const old = settled.get(bound.partition);
      if (
        old?.assignment === bound.assignment &&
        old.databaseStart === snapshot.databaseStart &&
        old.through >= high
      )
        continue;
      const owns = () => !closed && current(bound);
      // Isolate a blocked partition. Drain at most one page per partition in
      // this pass so a recovering owner does not starve another assignment.
      try {
        const through = await settleSealRange(db, snapshot, bound, owns, 64, schema);
        if (through === undefined) continue;
        settled.set(bound.partition, {
          assignment: bound.assignment,
          databaseStart: snapshot.databaseStart,
          through,
        });
        if (through < high) again = true;
      } catch (error) {
        if (owns() && error.code !== "55P03") onError(error, bound.partition);
      }
    }
  }
  function run() {
    if (closed) return;
    if (running) {
      again = true;
      return;
    }
    running = sweep()
      .catch(onError)
      .finally(() => {
        running = undefined;
        if (again) {
          again = false;
          hint();
        }
      });
  }
  function hint() {
    if (closed || timer) return;
    timer = setTimeout(() => {
      timer = undefined;
      run();
    }, hintMs);
    timer.unref();
  }
  periodic = setInterval(run, intervalMs);
  periodic.unref();
  run();
  return {
    hint,
    async close() {
      closed = true;
      clearTimeout(timer);
      clearInterval(periodic);
      await running;
    },
  };
}
