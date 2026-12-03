import { expect, it } from "vitest";
import { effectiveToolCapabilities } from "../src/effective-tool-capabilities.ts";
it("advertises direct delegation without a workspace-script orchestrator", () => {
  for (const sessionKind of ["conversation", "subagent"] as const)
    for (const toolCapabilities of [[], ["read"], ["read", "write", "edit", "bash"]]) {
      const exposed = effectiveToolCapabilities(
        { sessionKind, depth: 1, maximumDepth: null, toolCapabilities },
        [],
      ).tools;
      expect(exposed).toContain("subagent");
      expect(exposed).toContain("subagent_control");
      expect(exposed).not.toContain("workflow");
    }
});
