// A management wake only dirties the local hint. Native manual compaction starts
// on an idle conversation so its summary is placed in the original Pi commit.
import { BACKGROUND_CONTEXT as ctx } from "@earendil-works/chord/context";
import {
  admitManualCompaction,
  CompactHeadDocument,
  CompactRequestDocument,
  manualCompactionState,
} from "../../../packages/sandbox-supervisor/src/durable/manual-compaction.ts";

export function connectSessionCompaction(job, inputs, runtime, conversation, storage) {
  let dirty = !!job.recovering,
    reserved,
    failure;
  const unwatch = job.watchCompact(() => {
    dirty = true;
  });

  async function postTools(taskId) {
    if (!dirty || job.stopSignal.aborted) return false;
    dirty = false;
    try {
      reserved = await inputs.selectAt(job.scope, "compact");
      if (!reserved) return false;
      await job.authority.assertCurrent();
      // The current hook is running inside this generation. Joining its abort
      // here would wait for ourselves. Pi processes the mark when the hook exits.
      await conversation.commit(async (tx) => {
        const task = await tx.task(taskId);
        if (task?.kind !== "pi.generation" || task.state.status === "terminal")
          throw Error("Manual compact requires the current tool boundary");
        tx.setTask({ ...task, abortRequested: true });
      }, ctx);
      return true;
    } catch (error) {
      failure = error;
      throw error;
    }
  }

  async function finishAtIdle() {
    if (failure) throw failure;
    if (job.stopSignal.aborted) return;
    // Read even if a hint was lost before the final boundary. An ordered fault
    // seal returns a pre-admission reservation to pending for the next Worker.
    const mail = reserved ?? (await inputs.selectAt(job.scope, "compact"));
    let requestId = mail?.id;
    if (mail) {
      await job.authority.assertCurrent();
      if (job.stopSignal.aborted) return;
      await admitManualCompaction(runtime.harness, storage, conversation, {
        requestId,
        fingerprint: mail.fingerprint,
        runId: job.id,
        requestedAt: new Date(mail.accepted_at).toISOString(),
        ...(mail.body ? { instructions: mail.body } : {}),
      });
      reserved = undefined;
      // A Stop may have raced the asynchronous admission.
      if (job.stopSignal.aborted) await conversation.abort(ctx);
      await conversation.waitForIdle(ctx);
    } else if (job.recovering) {
      const last = await runtime.harness.snapshot(CompactHeadDocument, conversation.id, ctx);
      const prior =
        last?.requestId &&
        (await runtime.harness.snapshot(
          CompactRequestDocument,
          conversation.id,
          last.requestId,
          ctx,
        ));
      if (prior?.runId === job.id) requestId = prior.requestId;
    }
    if (requestId)
      return (await manualCompactionState(runtime.harness, conversation.id, requestId))?.state;
  }
  return { postTools, finishAtIdle, close: unwatch };
}
