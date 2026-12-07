import { installDirectoryAdmin } from "../../../packages/control-plane/src/session-directory-admin.ts";
import {
  commandManifestPath,
  sessionCommandManifest,
} from "../../../packages/control-plane/src/session-command-publication.ts";
import { sql } from "kysely";
import Fastify from "fastify";
import { installNamedSubagentEndpoint } from "../../../packages/control-plane/src/named-subagent-endpoint.ts";
import { NamedSubagentExecutor } from "../../../packages/control-plane/src/named-subagent-executor.ts";
import { applySessionCommand } from "./segment-session-commands.mjs";

export async function serveSegmentDelegations(
  { store, inputs, topic },
  {
    connectionString,
    publish,
    token,
    host = "127.0.0.1",
    port = 0,
    executable,
    receiveOffers = true,
  },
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
  if (receiveOffers)
    installNamedSubagentEndpoint(
      api,
      token,
      () => true,
      async (o) => {
        await store.db.transaction().execute(async (tx) => {
          await sql`set local synchronous_commit=on`.execute(tx);
          await applySessionCommand(tx, { store, inputs, topic, manifest }, o);
        });
        dispatcher.wake();
      },
      true,
    );
  api.get("/health/ready", async () => ({ ready: true }));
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
}
