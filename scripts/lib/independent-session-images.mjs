// Entrypoints and non-imported assets shared by the release image checks and the serving acceptance builder.
const segment = "scripts/experiments/minimal-session-storage/";
const sqlAssets = [
  "schema",
  "flow-segments",
  "fork-layout",
  "fork-pin",
  "writer-seals",
  "catalog-history",
  "fork-maintenance",
  "flow-transcript-points",
  "flow-page-turns",
  "fork-input-assets",
  "subagent-deliveries",
  "independent-session-leases",
  "turn-snapshots",
  "turn-history-layout",
  "display-history",
  "retire-turn-display",
  "retained-projection",
  "turn-read-view",
  "session-inputs",
  "turn-ready",
  "mailbox-claims",
  "compact-mail",
].map((n) => segment + n + ".sql");
export const independentSessionImages = [
  [
    "migrate",
    "control",
    "scripts/serving/independent-session/migrate.mjs",
    [
      ...sqlAssets,
      "scripts/serving/independent-session/turn-references.sql",
      "scripts/serving/independent-session/execution-scopes.sql",
      "scripts/serving/independent-session/physical-turn-binding.sql",
    ],
  ],
  ["subagents", "control", "packages/control-plane/src/independent-session-subagents-main.mjs", []],
  ["tool-host", "control", "packages/control-plane/src/independent-session-tool-host-main.mjs", []],
  ["api", "control", "packages/control-plane/src/independent-session-api-main.mjs", []],
  ["projector", "control", "packages/control-plane/src/independent-session-projector-main.mjs", []],
  [
    "worker",
    "worker",
    "packages/supervisor-host/src/independent-session-worker-main.mjs",
    [segment + "segment-history-sqlite.mjs"],
  ],
];
