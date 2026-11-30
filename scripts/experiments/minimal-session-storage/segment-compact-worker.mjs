// The mailbox owns pending commands. A management hint starts a native task
// on the already bound Session; retransmission is keyed by the same command ID.
import { BACKGROUND_CONTEXT as ctx } from "@earendil-works/chord/context";
import {
  admitManualCompaction,
  manualCompactionState,
} from "../../../packages/sandbox-supervisor/src/durable/manual-compaction.ts";

export function connectSessionCompaction(job, inputs, runtime, conversation, storage) {
  let dirty = false,
    closed = false,
    work,
    failure;
  async function take() {
    while (dirty && !closed && !job.stopSignal.aborted) {
      dirty = false;
      const mail = await inputs.selectAt(job.scope, "compact");
      if (!mail) continue;
      if (job.stopSignal.aborted) {
        await inputs.releaseBeforePlacement(job.scope, mail.id);
        return;
      }
      await job.authority.assertCurrent();
      await admitManualCompaction(runtime.harness, storage, conversation, {
        requestId: mail.id,
        fingerprint: mail.fingerprint,
        runId: job.id,
        requestedAt: new Date(mail.accepted_at).toISOString(),
        ...(mail.body ? { instructions: mail.body } : {}),
      });
    }
  }
  function wake() {
    if (closed || failure) return;
    dirty = true;
    work ??= take()
      .catch((error) => {
        failure = error;
      })
      .finally(() => {
        work = undefined;
        if (dirty && !closed && !failure && !job.stopSignal.aborted) wake();
      });
  }
  const unwatch = job.watchCompact(wake);
  return {
    async finish() {
      // A notification may still be in flight. Check the mailbox once at the
      // closing boundary and join an already-started admission before sealing.
      unwatch();
      wake();
      while (work) await work;
      if (failure) throw failure;
      await conversation.waitForIdle(ctx);
      if (job.operation_kind === "compact")
        return (await manualCompactionState(runtime.harness, conversation.id, job.idempotency_key))
          ?.state;
    },
    async close() {
      unwatch();
      closed = true;
      await work;
    },
  };
}
