import { startToolHost } from "./tool-host-main.ts";
import { paths } from "../../../scripts/serving/independent-session/config.mjs";
import { segmentSchedules } from "../../../scripts/serving/independent-session/schedules.mjs";
import { SegmentInputs } from "../../../scripts/experiments/minimal-session-storage/segment-inputs.mjs";
await startToolHost({
  mcpTurnAdmittedByProjector: true,
  sessionCommandCatalog: true,
  scopedDirectoryNotices: true,
  turnReadUrl: (url) => paths(url).read,
  scheduleService: (db) => segmentSchedules(db, new SegmentInputs(db)),
});
