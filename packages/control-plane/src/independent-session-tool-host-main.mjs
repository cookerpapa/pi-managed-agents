import { startToolHost } from "./tool-host-main.ts";
import { createDatabase } from "@pi-cloud/database";
import { installation, paths } from "../../../scripts/serving/independent-session/config.mjs";
import { sessionObservationMode } from "../../../scripts/serving/independent-session/observation-mode.mjs";
import { startSessionCommandController } from "../../../scripts/serving/independent-session/subagents.mjs";

const config = await installation();
const db = createDatabase({ connectionString: config.write, maxConnections: 1 });
const observation = await sessionObservationMode(db, config).finally(() => db.destroy());
await startToolHost({
  independentWorkspaceGrants: true,
  mcpTurnAdmittedByProjector: true,
  sessionCommandCatalog: true,
  scopedDirectoryNotices: true,
  turnReadUrl: (url) => paths(url).read,
  ...(observation && { startObservation: startSessionCommandController }),
});
