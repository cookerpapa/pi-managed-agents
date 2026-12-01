import { readFile } from "node:fs/promises";
// The feasibility fixtures install against their original physical runs table.
// The independent installation binds these functions to its physical turns at DDL time.
export async function installForkSql(db, file, independent) {
  const ddl = await readFile(new URL(file, import.meta.url), "utf8");
  await db.query(
    ddl
      .replaceAll("TURN_RELATION", independent ? "turns" : "runs")
      .replaceAll(
        "TURN_DISPLAY",
        independent
          ? "segment_display_seq(r.tenant_id,r.id,r.projection_tools)"
          : "r.output_display_seq",
      ),
  );
}
