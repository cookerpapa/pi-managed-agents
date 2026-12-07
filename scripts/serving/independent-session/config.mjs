// These processes run against a dedicated installation. The serving metadata
// and the segmented history use distinct search paths on that database.
import { readFile } from "node:fs/promises";
import pg from "pg";
import { observePgPoolErrors } from "@pi-cloud/database";
export const installationVersion = 67;
export const schema = "pma_segments",
  readSchema = "pma_session_reads";
export function required(name) {
  const value = process.env[name];
  if (!value) throw Error("Missing " + name);
  return value;
}
export function integer(name, fallback, minimum = 1, maximum = 65535) {
  const n = Number(process.env[name] ?? fallback);
  if (!Number.isSafeInteger(n) || n < minimum || n > maximum) throw Error("Invalid " + name);
  return n;
}
export async function secret(name) {
  const value = (await readFile(required(name + "_FILE"), "utf8")).trim();
  if (!value) throw Error("Empty " + name);
  return value;
}
export function paths(url) {
  const make = (path) => {
    const u = new URL(url);
    u.searchParams.set("options", "-c search_path=" + path + ",public");
    return u.href;
  };
  return { write: make(schema), read: make(readSchema + "," + schema) };
}
export async function installation() {
  const url = await secret("DATABASE_URL"),
    topic = required("PI_CLOUD_SEGMENT_TOPIC"),
    partitions = integer("PI_CLOUD_SEGMENT_PARTITIONS", 32, 1, 1024),
    brokers = required("PI_CLOUD_KAFKA_BROKERS").split(",");
  if (!/^pma[.-]segment[.-][a-zA-Z0-9.-]+$/.test(topic))
    throw Error("Use a dedicated segmented Session topic");
  return { url, ...paths(url), topic, partitions, brokers };
}
export async function openStore(
  config,
  { historyProjection = false, schemaVersion = installationVersion } = {},
) {
  const url = new URL(config.write);
  if (historyProjection)
    url.searchParams.set(
      "options",
      url.searchParams.get("options") + " -c role=pma_history_projector",
    );
  const pool = new pg.Pool({ connectionString: url.href, max: 12 });
  observePgPoolErrors(pool);
  try {
    const {
      rows: [v],
    } = await pool.query("select version,topic,partitions from pma_segments.installation");
    if (
      v?.version !== schemaVersion ||
      v.topic !== config.topic ||
      v.partitions !== config.partitions
    )
      throw Error("Segmented installation does not match the transport");
    if (historyProjection) {
      const {
        rows: [access],
      } = await pool.query(`select current_user='pma_history_projector' as configured,
        exists(select from unnest(array['pma_segments.turns','public.session_leases']) rel
          cross join unnest(array['SELECT','INSERT','UPDATE','DELETE','TRUNCATE']) p
          where has_table_privilege(current_user,rel,p)) as scheduling`);
      if (!access.configured || access.scheduling)
        throw Error("History projection role can access scheduling tables");
    }
    return pool;
  } catch (e) {
    await pool.end();
    throw e;
  }
}
