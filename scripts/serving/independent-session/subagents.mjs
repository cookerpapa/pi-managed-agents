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
import { sessionObservationMode } from "./observation-mode.mjs";
import { ObservedSessionFacts, applyObservedSessionFact } from "./observed-session-facts.mjs";
import { SessionObservationStore } from "./session-observation-store.mjs";
import { SessionObservers } from "./session-observers.mjs";
import { SessionObserverRouting } from "./session-observer-routing.mjs";
import { ObservedToolExecution } from "./observed-tool-execution.mjs";
import { watchProjectionNotices } from "./projection-notices.mjs";

export async function startSessionCommandController(host) {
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
      await settlement?.close();
    } finally {
      await Promise.all([timer.close(), service?.close(), collection?.close()]).finally(() =>
        Promise.all([replies.close(), store.db.destroy(), reads.destroy()]),
      );
    }
  }
  try {
    const mode = await sessionObservationMode(store.db, config);
    if (Boolean(mode) !== Boolean(host))
      throw Error("Session command role does not match the observation cutover");
    await replies.start();
    service = await serveSegmentDelegations(
      { store, inputs, topic: config.topic },
      {
        connectionString: config.write,
        token,
        executable: required("PI_CLOUD_COMMAND_RELEASE_ID"),
        publish: (destination, reply) => replies.publish(destination, reply),
        host: process.env.HOST ?? "127.0.0.1",
        port: integer(mode ? "PI_CLOUD_SESSION_COMMAND_PORT" : "PORT", 4320),
        receiveOffers: !mode,
      },
    );
    settlement = await startControlSettlement(
      config,
      store,
      token,
      mode &&
        (async ({ log, pull }) => {
          if ((await log.identity()) !== mode.sourceId)
            throw Error("Session observation cutover source changed");
          const onError = (error) =>
            console.warn("session.observation.retry", { code: error.code ?? error.name });
          const execution = new ObservedToolExecution({
            host,
            publish: (destination, reply) => replies.publish(destination, reply),
            onError,
          });
          const facts = new ObservedSessionFacts(store.db, config.topic);
          const positions = new SessionObservationStore(store.db);
          const observers = new SessionObservers({
            positions,
            readNext: (...args) => facts.readNext(...args),
            control: (tx, session, fact) =>
              applyObservedSessionFact(
                tx,
                { store, inputs, topic: config.topic, manifest: service.manifest },
                session,
                fact,
              ),
            external: (_owner, _session, fact) => execution.handoff(fact),
            onError,
            capacity: integer("PI_CLOUD_SESSION_OBSERVER_CAPACITY", 128),
          });
          const routing = new SessionObserverRouting({
            ...mode,
            store: positions,
            observers,
            facts,
            pull: () => pull(mode.sourceId),
            onError,
          });
          const stopNotices = watchProjectionNotices(config.write, () => routing.hint());
          routing.start();
          return {
            async close() {
              try {
                await stopNotices().finally(() => routing.close());
              } finally {
                await execution.close();
              }
            },
          };
        }),
    );
    collection = startHistoryCollection(store.pool, settlement.source);
    timer.start();
    return { close, failed: settlement.failed };
  } catch (error) {
    await close();
    throw error;
  }
}
