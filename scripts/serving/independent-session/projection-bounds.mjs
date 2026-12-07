import { projectorAddress } from "../../../packages/runtime-core/src/projector-address.ts";

// Resolve bounds against group ownership both before and after fetching them.
// A response from a previous member or a previous PG boot cannot be reused.
export async function pullProjectionBounds({ log, pool, topic, token, signal, sourceId }) {
  const group = topic + "-projector";
  const members = await log.partitionOwners(group);
  const results = await Promise.allSettled(
    [...new Set(members.values())].map(async (member) => {
      const address = projectorAddress(member);
      if (!address) throw Error("Missing Session projection owner");
      const response = await fetch(new URL("/internal/session/seal-bounds", address), {
        headers: { authorization: "Bearer " + token },
        redirect: "error",
        signal: AbortSignal.any([signal, AbortSignal.timeout(1500)]),
      });
      if (!response.ok) {
        await response.body?.cancel();
        throw Error("Projection certificate unavailable");
      }
      const snapshot = await response.json();
      if (
        snapshot.topic !== topic ||
        !Array.isArray(snapshot.partitions) ||
        (sourceId !== undefined && snapshot.sourceId !== sourceId)
      )
        throw Error("Wrong Session projection certificate");
      return { member, snapshot };
    }),
  );
  const {
    rows: [db],
  } = await pool.query(
    "select (extract(epoch from pg_postmaster_start_time())*1000000)::bigint::text as started",
  );
  const current = await log.partitionOwners(group);
  const partitions = [];
  for (const result of results) {
    if (result.status !== "fulfilled") continue;
    const { member, snapshot } = result.value;
    if (snapshot.databaseStart !== db.started) continue;
    for (const bound of snapshot.partitions)
      if (members.get(bound.partition) === member && current.get(bound.partition) === member)
        partitions.push(bound);
  }
  return {
    topic,
    databaseStart: db.started,
    partitions,
    ...(sourceId !== undefined && { sourceId }),
  };
}
