import {
  retryStopPublications,
  stopPublisher,
} from "../../experiments/minimal-session-storage/stop-publication.mjs";
import { retryPrunes } from "./ordered-prune.mjs";
import { randomUUID } from "node:crypto";
import { KafkaWorkerProducer } from "@pi-cloud/event-log";
import { ExecutionLogTopic } from "../../../packages/runtime-core/src/execution-log-topic.ts";
import { projectorAddress } from "../../../packages/runtime-core/src/projector-address.ts";
import { SessionLeaseExpiry } from "../../experiments/minimal-session-storage/independent-session-leases.mjs";
import { observeSessionSeals } from "../../experiments/minimal-session-storage/seal-observer.mjs";
import { encodeWorkspaceFact } from "../../experiments/minimal-session-storage/workspace-operations.mjs";
import { integer } from "./config.mjs";

// A control replica reads certificates from the current members of the existing
// group. It does not join the group or consume Session records. SQL serializes
// control decisions with their cursor and verifies the PG incarnation again.
export async function startControlSettlement(config, store, token) {
  const group = config.topic + "-projector";
  const identity = randomUUID();
  const log = new ExecutionLogTopic(
    {
      ...config,
      independentSessionLog: true,
      clientId: "pma-control-bounds-" + identity,
      replicas: integer("PI_CLOUD_KAFKA_REPLICAS", 3),
    },
    7 * 24 * 60 * 60 * 1000,
  );
  const writer = new KafkaWorkerProducer({
    brokers: config.brokers,
    topic: config.topic,
    independentSessionLog: true,
    clientId: "pma-control-seals-" + identity,
  });
  const abort = new AbortController();
  let observer, reconcile;
  async function close() {
    abort.abort();
    try {
      await Promise.all([observer?.close(), reconcile]);
    } finally {
      await Promise.all([log.close(), writer.close()]);
    }
  }
  try {
    await log.start();
    await writer.start();
    const expiry = new SessionLeaseExpiry(store.db, config.topic, config.partitions);
    reconcile = expiry.reconcile({
      retryStops: async () => {
        await retryStopPublications(store.db, stopPublisher(writer, config.partitions));
        await retryPrunes(store.db, writer, config.partitions);
      },
      signal: abort.signal,
      publish: (partition, fact) =>
        writer.append(partition, {
          sessionId: fact.scope.sessionId,
          factId: fact.factId,
          value: encodeWorkspaceFact(fact),
        }),
      onError(error) {
        if (writer.failureSignal.aborted) throw error;
        console.warn("session.writer_expiry.retry", { code: error.code ?? error.name });
      },
    });
    reconcile.catch(() => abort.abort());
    observer = observeSessionSeals({
      db: store.db,
      current: () => !abort.signal.aborted,
      onError: (error) => {
        if (!abort.signal.aborted)
          console.warn("session.control_observation.retry", { code: error.code ?? error.name });
      },
      async pull() {
        const members = await log.partitionOwners(group);
        const owners = [...new Set(members.values())];
        const results = await Promise.allSettled(
          owners.map(async (member) => {
            const address = projectorAddress(member);
            if (!address) throw Error("Missing Session projection owner");
            const r = await fetch(new URL("/internal/session/seal-bounds", address), {
              headers: { authorization: "Bearer " + token },
              redirect: "error",
              signal: AbortSignal.any([abort.signal, AbortSignal.timeout(1500)]),
            });
            if (!r.ok) {
              await r.body?.cancel();
              throw Error("Projection certificate unavailable");
            }
            const snap = await r.json();
            if (snap.topic !== config.topic || !Array.isArray(snap.partitions))
              throw Error("Wrong Session projection certificate");
            return { member, snap };
          }),
        );
        const {
          rows: [db],
        } = await store.pool.query(
          "select (extract(epoch from pg_postmaster_start_time())*1000000)::bigint::text as started",
        );
        const current = await log.partitionOwners(group);
        const partitions = [];
        for (const result of results) {
          if (result.status !== "fulfilled") continue;
          const { member, snap } = result.value;
          if (snap.databaseStart !== db.started) continue;
          for (const bound of snap.partitions)
            if (members.get(bound.partition) === member && current.get(bound.partition) === member)
              partitions.push(bound);
        }
        return { topic: config.topic, databaseStart: db.started, partitions };
      },
    });
    return { close, failed: reconcile, source: log };
  } catch (error) {
    await close();
    throw error;
  }
}
