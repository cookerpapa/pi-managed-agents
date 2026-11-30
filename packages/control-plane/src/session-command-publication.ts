import { createHash } from "node:crypto";
import { request } from "undici";
import {
  infrastructureToolDefinitions,
  isSessionCommandTool,
  MAX_TOOL_CATALOG_BYTES,
  parseControlToolCatalog,
  type ControlToolCatalog,
} from "@pi-cloud/protocol";
import { controlToolCatalog } from "./control-tool-registry.ts";

import { scheduleDefinition } from "./session-schedule-tool.ts";

export const commandManifestPath = "/internal/v1/subagents/manifest";
export type SessionCommandRoute = {
  releaseId: string;
  endpoint: string;
  catalog: ControlToolCatalog;
};

export function sessionCommandManifest(executable: string) {
  if (!/^[a-zA-Z0-9_.:-]{1,256}$/.test(executable)) throw Error("Invalid command executable ID");
  const tools = infrastructureToolDefinitions(true, true)
    .filter((t) => isSessionCommandTool(t.name))
    .map(({ name, description, parameters }) => ({
      name,
      description,
      parameters: { ...parameters },
      environment: { kind: "none" as const },
      ...(name === "subagent" ? { availability: "root" as const } : {}),
    }));
  const commands = [...tools, scheduleDefinition(true)];
  const releaseId = createHash("sha256")
    .update(executable)
    .update("\0")
    .update(JSON.stringify(commands))
    .digest("hex");
  return {
    releaseId,
    catalog: controlToolCatalog(commands.map((t) => ({ ...t, commandRelease: releaseId }))),
  };
}

// Only the authenticated activation endpoint accepts a route. Never forward a
// management credential on this read. Workers receive declarations, not URLs.
export async function loadSessionCommandRoute(
  endpoint: string,
  expected: string,
): Promise<SessionCommandRoute> {
  const url = new URL(endpoint);
  if (
    !["http:", "https:"].includes(url.protocol) ||
    url.pathname !== "/" ||
    url.search ||
    url.hash ||
    url.username ||
    url.password ||
    !/^[a-f0-9]{64}$/.test(expected)
  )
    throw Error("Invalid command release address or identity");
  const { statusCode, body } = await request(new URL(commandManifestPath, url), {
    signal: AbortSignal.timeout(5000),
    method: "GET",
    maxRedirections: 0,
  });
  if (statusCode !== 200) {
    body.destroy();
    throw Error("Command release unavailable");
  }
  const chunks: Buffer[] = [];
  let bytes = 0;
  for await (const chunk of body) {
    const buf = Buffer.from(chunk);
    bytes += buf.length;
    if (bytes > MAX_TOOL_CATALOG_BYTES) throw Error("Command manifest too large");
    chunks.push(buf);
  }
  const manifest = JSON.parse(Buffer.concat(chunks).toString("utf8"));
  const catalog = parseControlToolCatalog(manifest.catalog);
  if (
    manifest.releaseId !== expected ||
    catalog.revision !== controlToolCatalog(catalog.tools).revision ||
    !catalog.tools.length ||
    catalog.tools.some((t) => !isSessionCommandTool(t.name) || t.commandRelease !== expected)
  )
    throw Error("Unexpected command manifest");
  return { releaseId: expected, endpoint: url.origin, catalog };
}
