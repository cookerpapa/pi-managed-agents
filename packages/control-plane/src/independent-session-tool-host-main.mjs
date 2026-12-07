import { startToolHost } from "./tool-host-main.ts";
import { paths } from "../../../scripts/serving/independent-session/config.mjs";
import { startSessionObserver } from "../../../scripts/serving/independent-session/subagents.mjs";

await startToolHost({
  independentWorkspaceGrants: true,
  mcpTurnAdmittedByProjector: true,
  sessionCommandCatalog: true,
  scopedDirectoryNotices: true,
  turnReadUrl: (url) => paths(url).read,
  startObservation: startSessionObserver,
});
