import { readFile } from "node:fs/promises";
export async function installFlowDisplayCoverage(db) {
  await db.query(await readFile(new URL("flow-display-coverage.sql", import.meta.url), "utf8"));
}

// The feasibility fixtures install against their original physical runs table.
// The independent installation binds these functions to its physical turns at DDL time.
export async function installForkSql(db, file, independent) {
  const ddl = await readFile(new URL(file, import.meta.url), "utf8");
  await db.query(
    ddl
      .replaceAll("TURN_RELATION", independent ? "turns" : "runs")
      .replaceAll(
        "TURN_CONTAINS_ENTRY",
        independent
          ? `m.commit_seq>coalesce((select prev.native_seq from settled_history_turns prev
          where prev.tenant_id=r.tenant_id and prev.session_id=r.session_id and prev.mailbox_position<r.mailbox_position
          order by prev.mailbox_position desc limit 1),0) and (r.output_sealed_at is null or exists(select from settled_history_turns own
          where own.tenant_id=r.tenant_id and own.id=r.id and own.native_seq>=m.commit_seq))`
          : "m.run_id=r.id",
      )
      .replaceAll(
        "GC_BOUNDARY_SHARED",
        independent
          ? `exists(select from flow_segments g where g.tenant_id=t and g.source_flow=work.flow_id and (
        (m.commit_seq is not null and m.commit_seq<=g.through_seq) or (m.commit_seq is null and m.source_offset<=(select max(r.output_seal_offset) from turns r
        where r.tenant_id=t and r.session_id=g.source_flow and r.mailbox_position<=g.through_position))))`
          : `exists(select from runs r join flow_segments g on g.tenant_id=r.tenant_id and g.source_flow=r.session_id and g.through_position>=r.mailbox_position
          where r.id=m.run_id and r.tenant_id=t)`,
      )
      .replaceAll("GC_EXTRA_ASSET_BOUND", independent ? "" : "and m.run_id=a.run_id")
      .replaceAll(
        "GC_EXTRA_TURN_BOUND",
        independent
          ? ""
          : "and not exists(select from messages m where m.tenant_id=t and m.run_id=r.id)",
      )
      .replaceAll(
        "TURN_DISPLAY",
        independent
          ? "flow_display_through(r.tenant_id,r.session_id,r.output_seal_offset)"
          : "r.output_display_seq",
      ),
  );
}
