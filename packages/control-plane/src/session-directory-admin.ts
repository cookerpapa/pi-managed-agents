import { createHash, timingSafeEqual } from "node:crypto";
import type { FastifyInstance } from "fastify";
import type { Database } from "@pi-cloud/database";
import { sql, type Kysely } from "kysely";
import {
  parseSkillInstallationChange,
  parseMcpConnectionChange,
  type SkillInstallationChange,
  type SkillScope,
  type McpConnectionChange,
} from "@pi-cloud/protocol";
import type { TenantRequestIdentity } from "./tenant-identity.ts";
import { SkillMarketService } from "./skill-market-service.ts";
import { McpConnectionService } from "./mcp/connection-service.ts";
import { ControlPlaneStoreError } from "./control-plane-store-error.ts";
import { TenantRequestContextError } from "./tenant-request-context.ts";

type Actor = Pick<TenantRequestIdentity, "tenantId" | "userId" | "role">;
export type DirectoryAdminCommand =
  | { kind: "skill.install"; id: string; change: SkillInstallationChange }
  | { kind: "skill.uninstall"; id: string; scope: SkillScope; revision: string }
  | {
      kind: "mcp.save";
      id: string;
      settings: Omit<McpConnectionChange, "credential">;
      hash: string;
      sealed?: string | null;
    }
  | { kind: "mcp.remove" | "mcp.refresh"; id: string; revision: string };
export type DirectoryAdmin = (actor: Actor, command: DirectoryAdminCommand) => Promise<unknown>;
const path = "/internal/v1/session-configuration";
export function directoryAdminClient(base: string, token: string): DirectoryAdmin {
  return async ({ tenantId, userId, role }, command) => {
    const reply = await fetch(new URL(path, base), {
      method: "POST",
      redirect: "error",
      headers: { "content-type": "application/json", authorization: "Bearer " + token },
      body: JSON.stringify({ actor: { tenantId, userId, role }, command }),
      signal: AbortSignal.timeout(10000),
    });
    if (reply.status === 403)
      throw new TenantRequestContextError("authorization_denied", "Session configuration denied");
    if (!reply.ok)
      throw new ControlPlaneStoreError(
        reply.status === 404
          ? "not_found"
          : reply.status === 409
            ? "conflict"
            : reply.status === 400
              ? "invalid_request"
              : "input_delivery_unavailable",
        "Session configuration change could not be confirmed",
      );
    return reply.json();
  };
}
export function installDirectoryAdmin(
  server: FastifyInstance,
  token: string,
  db: Kysely<Database>,
) {
  const hash = (s: string) => createHash("sha256").update(s).digest();
  const expected = hash("Bearer " + token);
  const mcp = new McpConnectionService(db);
  server.post<{ Body: { actor: Actor; command: DirectoryAdminCommand } }>(
    path,
    async (req, res) => {
      if (!timingSafeEqual(expected, hash(req.headers.authorization ?? "")))
        return res.code(401).send();
      const { actor, command } = req.body ?? {},
        uuid = /^[a-f\d]{8}(-[a-f\d]{4}){3}-[a-f\d]{12}$/i;
      if (
        !actor ||
        !command ||
        !uuid.test(actor.tenantId) ||
        !uuid.test(actor.userId) ||
        !uuid.test(command.id) ||
        !["owner", "member", "viewer"].includes(actor.role)
      )
        return res.code(400).send();
      try {
        switch (command.kind) {
          case "skill.install":
          case "skill.uninstall":
            return await db.transaction().execute(async (tx) => {
              await sql`set local synchronous_commit=on`.execute(tx);
              const skills = new SkillMarketService({ database: tx, turnContexts: tx });
              if (command.kind === "skill.install")
                return skills.install(
                  actor,
                  command.id,
                  parseSkillInstallationChange(command.change),
                );
              const change = parseSkillInstallationChange({
                scope: command.scope,
                revision: command.revision,
                enabled: false,
                versionId: command.id,
              });
              if (!change.revision) throw new TypeError("Missing Skill revision");
              return skills.uninstall(actor, command.id, change.scope, change.revision);
            });
          case "mcp.save": {
            const input = parseMcpConnectionChange(command.settings);
            if (
              input.credential ||
              !/^[a-f0-9]{64}$/.test(command.hash) ||
              (command.sealed != null && typeof command.sealed !== "string")
            )
              throw new TypeError("Invalid prepared change");
            await mcp.applyPrepared(actor, command.id, input, command.hash, command.sealed);
            break;
          }
          case "mcp.refresh":
            await mcp.refresh(actor, command.id, command.revision);
            break;
          case "mcp.remove":
            await mcp.remove(actor, command.id, command.revision);
            break;
          default:
            return res.code(400).send();
        }
        return {};
      } catch (error) {
        if (error instanceof TenantRequestContextError) return res.code(403).send();
        if (error instanceof TypeError) return res.code(400).send();
        if (error instanceof ControlPlaneStoreError) {
          if (error.code === "not_found") return res.code(404).send();
          if (error.code === "conflict") return res.code(409).send();
          if (error.code === "invalid_request") return res.code(400).send();
        }
        return res.code(503).send();
      }
    },
  );
}
