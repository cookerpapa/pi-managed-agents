import { sql } from "kysely";

export async function sessionObservationMode(db, config) {
  const {
    rows: [row],
  } = await sql`select observer_cutover as cutover from pma_segments.installation
    where topic=${config.topic} and partitions=${config.partitions}`.execute(db);
  if (!row) throw Error("Missing Session observation installation");
  const cutover = row.cutover;
  if (cutover === null) return;
  const { sourceId, offsets } = cutover;
  if (
    typeof sourceId !== "string" ||
    !sourceId ||
    !offsets ||
    Object.keys(offsets).length !== config.partitions
  )
    throw Error("Invalid Session observation cutover");
  const firstOffsets = new Map();
  for (let partition = 0; partition < config.partitions; partition++) {
    const offset = offsets[partition];
    if (typeof offset !== "string" || !/^(0|[1-9][0-9]{0,18})$/.test(offset))
      throw Error("Invalid Session observation cutover position");
    firstOffsets.set(partition, offset);
  }
  return { sourceId, firstOffsets };
}
