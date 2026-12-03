import { projectWriterSeal } from "./flow-seal.mjs";
// Direct tests drive source offsets in order without a Kafka group. Supply the
// same certified range that their missing group member would advertise.
import { sql } from "kysely";
import { hasInputEvidence } from "./independent-session-runtime.mjs";
import { settleSealRange } from "./seal-observer.mjs";
export async function observeFixtureSeal(db, { topic, partition, offset }) {
  const {
    rows: [row],
  } =
    await sql`select (extract(epoch from pg_postmaster_start_time())*1000000)::bigint::text as started`.execute(
      db,
    );
  const bound = { partition, replayFrom: "0", throughSealOffset: String(offset) };
  let through;
  do {
    through = await settleSealRange(db, { topic, databaseStart: row.started }, bound, () => true);
  } while (through < offset);
}
export async function projectFixtureBoundary(leases, record, ...args) {
  const changed = await projectWriterSeal(leases, record, ...args);
  if (changed) await observeFixtureSeal(leases.db, record);
  return changed;
}
export async function consumeFixtureRecord(runtime, record, ...args) {
  const changed = await runtime.consume(record, ...args);
  if (
    changed &&
    (["execution_seal", "work_finished"].includes(record.fact.kind) ||
      hasInputEvidence(record.fact))
  )
    await observeFixtureSeal(runtime.store.db, record);
  return changed;
}
