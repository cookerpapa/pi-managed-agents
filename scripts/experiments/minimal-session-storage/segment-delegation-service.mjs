import { installDirectoryAdmin } from "../../../packages/control-plane/src/session-directory-admin.ts";
import {
  commandManifestPath,
  sessionCommandManifest,
} from "../../../packages/control-plane/src/session-command-publication.ts";
import Fastify from "fastify";
import { NamedSubagentExecutor } from "../../../packages/control-plane/src/named-subagent-executor.ts";

export function createSegmentCommandService(
  store,
  { connectionString, publish, token, executable },
) {
  const dispatcher = new NamedSubagentExecutor({
    db: store.db,
    connectionString,
    publish,
    independentSessions: true,
  });
  const api = Fastify({ logger: false, bodyLimit: 1024 * 1024 });
  const manifest = executable ? sessionCommandManifest(executable) : undefined;
  if (manifest) installDirectoryAdmin(api, token, store.db);
  if (manifest) api.get(commandManifestPath, async () => manifest);
  api.get("/health/ready", async () => ({ ready: true }));
  return {
    api,
    dispatcher,
    manifest,
    async listen({ host = "127.0.0.1", port = 0 }) {
      const url = await api.listen({ host, port });
      dispatcher.start();
      return {
        url,
        manifest,
        async close() {
          await api.close();
          await dispatcher.close();
        },
      };
    },
  };
}
