import { startControlSettlement } from "./control-settlement.mjs";
import { startHistoryCollection } from "./history-collection.mjs";
import { createDatabase } from "@pi-cloud/database";
import { SessionScheduleController } from "../../../packages/control-plane/src/session-schedule-controller.ts";
import { segmentSchedules } from "./schedules.mjs";
import { randomUUID } from "node:crypto";
import { KafkaToolReplyPublisher } from "@pi-cloud/event-log";
import { serveSegmentDelegations } from "../../experiments/minimal-session-storage/segment-delegation-service.mjs";
import { ForkStorage } from "../../experiments/minimal-session-storage/fork-storage.mjs";
import { SegmentInputs } from "../../experiments/minimal-session-storage/segment-inputs.mjs";
import { installation, openStore, integer, secret, required } from "./config.mjs";

export async function startSessionCommandController() {
  const config = await installation();
  const token = await secret("PI_CLOUD_SUPERVISOR_MANAGEMENT_TOKEN");
  const store = new ForkStorage(await openStore(config));
  store.singleSessionRow = true;
  const inputs = (store.inputs = new SegmentInputs(store.db));
  const reads = createDatabase({ connectionString: config.read, maxConnections: 3 });
  const timer = new SessionScheduleController({
    service: segmentSchedules(reads, inputs),
    notificationConnectionString: config.url,
  });
  const replies = new KafkaToolReplyPublisher(config.brokers, "pma-subagent-" + randomUUID());
  let service, collection, settlement;
  async function close() {
    try {
      await Promise.all([
        timer.close(),
        service?.close(),
        collection?.close(),
        settlement?.close(),
      ]);
    } finally {
      await Promise.all([replies.close(), store.db.destroy(), reads.destroy()]);
    }
  }
  try {
    await replies.start();
    service = await serveSegmentDelegations(
      { store, inputs, topic: config.topic },
      {
        connectionString: config.write,
        token,
        executable: required("PI_CLOUD_COMMAND_RELEASE_ID"),
        publish: (destination, reply) => replies.publish(destination, reply),
        host: process.env.HOST ?? "127.0.0.1",
        port: integer("PORT", 4320),
      },
    );
    settlement = await startControlSettlement(config, store, token);
    collection = startHistoryCollection(store.pool, settlement.source);
    timer.start();
    return { close, failed: settlement.failed };
  } catch (error) {
    await close();
    throw error;
  }
}
