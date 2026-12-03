import { CLOUD_TOOL_NAMES } from "./tool-capabilities.ts";
import { hasConversationWorkspace, infrastructureToolDefinitions } from "./control-tools.ts";
import type { ControlToolCatalogDefinition } from "./control-tool-catalog.ts";
import type { ToolEnvironmentRequirement } from "./tool-environment-requirement.ts";

export type ConversationToolScope = {
  sessionKind: "conversation" | "subagent";
  toolCapabilities?: readonly string[];
  depth: number;
  maximumDepth: number | null;
};
type OfferedDefinition = {
  availability?: "root" | "child" | "delegation";
  environment?: ToolEnvironmentRequirement;
};
/** Availability describes actual capabilities, never permission to delegate proactively. */
export function isConversationToolOffered(
  definition: OfferedDefinition,
  scope: ConversationToolScope,
): boolean {
  if (definition.availability === "root" && scope.sessionKind !== "conversation") return false;
  if (definition.availability === "child" && scope.sessionKind !== "subagent") return false;
  if (
    definition.availability === "delegation" &&
    scope.maximumDepth !== null &&
    scope.depth >= scope.maximumDepth
  )
    return false;
  if (definition.environment?.kind === "workspace" && !hasConversationWorkspace(scope))
    return false;
  return true;
}
export function effectiveToolCapabilities(
  scope: ConversationToolScope,
  catalog: readonly ControlToolCatalogDefinition[],
) {
  const runtimes: Array<"linux"> = hasConversationWorkspace(scope) ? ["linux"] : [];
  return {
    runtimes,
    tools: [
      ...new Set([
        ...(hasConversationWorkspace(scope) ? (scope.toolCapabilities ?? CLOUD_TOOL_NAMES) : []),
        ...[...infrastructureToolDefinitions(), ...catalog]
          .filter((tool) => isConversationToolOffered(tool, scope))
          .map((tool) => tool.name),
      ]),
    ],
  };
}
