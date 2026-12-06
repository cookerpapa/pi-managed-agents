// Translate the admitted Turn into Pi's model and working context. The model
// registry supplies transports; only the Turn supplies the selected identity.
import { parseModelRuntimeSnapshot, resolveAgentProfile } from "@pi-cloud/protocol";
import {
  mergeProviderServiceTier,
  mergeProviderHostedTools,
} from "../../../packages/sandbox-supervisor/src/provider-hosted-tools.ts";

export function turnBinding(job, models) {
  const { provider, modelId, thinkingLevel, serviceTier, runtime } = job.model_snapshot;
  const registered = models.getModel(provider, modelId);
  if (!registered || registered.provider !== provider || registered.id !== modelId)
    throw Error("Admitted Turn model is unavailable");
  const config = runtime && parseModelRuntimeSnapshot(runtime);
  if (config && registered.api !== config.api) throw Error("Turn model transport changed");
  const model = config
    ? {
        ...registered,
        contextWindow: config.contextWindow,
        maxTokens: config.maxTokens,
        input: config.inputModalities,
      }
    : registered;
  const current = job.workspace_grant,
    prior = job.previous_workspace;
  const instructions = [];
  if (current) {
    instructions.push(
      "Current working directory: " + current.cwd,
      "Sandbox type: " + current.executionMode + ".",
    );
    if (current.executionMode === "elastic")
      instructions.push(
        "Only files on the Workspace volume at /workspace survive sandbox replacement. Use /workspace for files you need to keep. Shell commands can use other paths with the Guest's Linux permissions.",
      );
    else if (current.executionMode === "development_environment")
      instructions.push(
        "Files on the development machine's volume at /home/user survive machine replacement. System files outside that volume depend on the current machine. The working directory is the starting directory for shell commands, which use the machine's Linux permissions.",
      );
    if (
      prior &&
      (prior.workspaceId !== current.workspaceId ||
        prior.executionMode !== current.executionMode ||
        prior.developmentEnvironmentId !== current.developmentEnvironmentId)
    )
      instructions.push(
        "Workspace changed. Files were not moved to the new workspace. Check paths before reusing them.",
      );
    else if (prior && prior.cwd !== current.cwd)
      instructions.push("Working directory changed from " + prior.cwd + " to " + current.cwd + ".");
  } else instructions.push("This Turn has no workspace access.");
  if (job.parent_session_id)
    instructions.push(
      "You are child Agent " +
        job.agent_name +
        ". Use send_message to contact parent when you have a result to share.",
    );
  return {
    model,
    autoCompactTokenLimit: config?.autoCompactTokenLimit,
    workspaceAvailable: !!current,
    turnEnvironment: instructions.join("\n") || undefined,
    agent: {
      cwd: current?.cwd ?? null,
      thinkingLevel: resolveAgentProfile(thinkingLevel).thinkingLevel,
    },
    context: {
      sessionId: job.logical_id,
      turnId: job.turnId,
      selectedThinkingLevel: thinkingLevel,
    },
    requestOptions(options, purpose) {
      return {
        ...options,
        onPayload: async (payload, descriptor) => {
          const previous = await options.onPayload?.(payload, descriptor);
          return mergeProviderServiceTier(
            mergeProviderHostedTools(
              previous ?? payload,
              purpose === "agent" ? (config?.hostedTools ?? []) : [],
            ),
            serviceTier,
          );
        },
      };
    },
  };
}
