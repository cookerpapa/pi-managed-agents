import type { FastifyInstance } from "fastify";
import { parseGrantedWorkspaceTool, type GrantedWorkspaceTool } from "@pi-cloud/protocol";

const grantPath = "/internal/v1/session/granted-workspace-tool";

// Mounted behind the Tool host's service authentication. The execution peer
// acknowledges admission before resource preparation or Guest submission.
export function installWorkspaceToolAdmission(
  app: FastifyInstance,
  accepting: () => boolean,
  forward: (grant: GrantedWorkspaceTool) => Promise<boolean>,
) {
  app.post(grantPath, async (request, reply) => {
    if (!accepting()) return reply.code(503).send();
    let grant;
    try {
      grant = parseGrantedWorkspaceTool(request.body);
    } catch {
      return reply.code(400).send();
    }
    try {
      return reply.code((await forward(grant)) ? 202 : 503).send();
    } catch {
      return reply.code(503).send();
    }
  });
}

export async function offerHistoricalWorkspace(
  url: string,
  dispatchToken: string,
  grant: GrantedWorkspaceTool,
) {
  const response = await fetch(new URL(grantPath, url), {
    method: "POST",
    redirect: "error",
    signal: AbortSignal.timeout(3000),
    headers: { authorization: "Bearer " + dispatchToken, "content-type": "application/json" },
    body: JSON.stringify(grant),
  });
  await response.body?.cancel();
  if (response.status !== 202) throw Error("Workspace tool admission unconfirmed");
}
