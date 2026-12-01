import type { FastifyInstance } from "fastify";
import {
  GRANTED_WORKSPACE_TOOL_PATH,
  parseGrantedWorkspaceTool,
  type GrantedWorkspaceTool,
} from "@pi-cloud/protocol";

// Mounted behind the Tool host's service authentication. The execution peer
// acknowledges admission before resource preparation or Guest submission.
export function installWorkspaceToolAdmission(
  app: FastifyInstance,
  accepting: () => boolean,
  forward: (grant: GrantedWorkspaceTool) => Promise<boolean>,
) {
  app.post(GRANTED_WORKSPACE_TOOL_PATH, async (request, reply) => {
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
