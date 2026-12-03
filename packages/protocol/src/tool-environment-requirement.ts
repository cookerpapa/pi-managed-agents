import { Type, type Static } from "typebox";
export const ToolEnvironmentRequirementSchema = Type.Union([
  Type.Object({ kind: Type.Literal("none") }, { additionalProperties: false }),
  Type.Object({ kind: Type.Literal("workspace") }, { additionalProperties: false }),
  Type.Object({ kind: Type.Literal("skill") }, { additionalProperties: false }),
]);
export type ToolEnvironmentRequirement = Static<typeof ToolEnvironmentRequirementSchema>;
