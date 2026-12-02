import { BACKGROUND_CONTEXT as ctx } from "@earendil-works/chord/context";
import { InboxDoc, LiveDoc, UserEntry } from "@earendil-works/pi-durable";
import { inputWithUploads } from "@pi-cloud/protocol";

function describeFiles(text, uploads) {
  if (uploads.some((file) => file.image))
    throw Error("Image input requires the Worker attachment preparation port");
  return inputWithUploads(text, uploads);
}

// All mutable mail remains in PG. Only an actual native boundary can adopt it.
export function connectSessionInputs({
  inputs,
  job,
  conversation,
  harness,
  storage,
  prepare = describeFiles,
  atIdle,
}) {
  let closed = false,
    failure,
    lastSubmission,
    selectedFollowUp,
    recoveredReservation;
  const recoverReservation = () => {
    if (job.recovering) {
      recoveredReservation ??= inputs.reservedFollowUp(job.scope).then((m) => {
        selectedFollowUp = m;
      });
    }
    return recoveredReservation;
  };
  const abort = () => {
    void conversation.abort(ctx).catch((error) => {
      failure = error;
    });
  };
  job.stopSignal?.addEventListener("abort", abort, { once: true });
  async function content(m, signal) {
    const value = await prepare(m.body, m.uploads, signal);
    if (m.source === "schedule" && m.scheduled_origin && typeof value === "string")
      return "[Scheduled: " + m.scheduled_origin.name + "]\n" + value;
    return m.source === "agent" &&
      m.mode !== "input" &&
      m.sender_id !== m.session_id &&
      typeof value === "string"
      ? "[From Agent " + m.sender_id + "]\n" + value
      : value;
  }
  async function postTools(taskId, context) {
    const ticket = job.steerHint.ticket;
    if (closed || job.stopSignal?.aborted) return;
    let m,
      publicationPossible = false;
    try {
      job.authority.assertActive();
      if (ticket === null) return;
      m = await inputs.selectAt(job.scope, "postTools", taskId, () => job.steerHint.clear(ticket));
      if (!m) return;
      const value = await content(m, context.abortSignal);
      const adopted = await conversation.commit(async (tx) => {
        const live = await tx.doc(LiveDoc, conversation.id);
        if (live.run?.taskId !== taskId || !live.tools?.length) return;
        const inbox = await tx.doc(InboxDoc, conversation.id);
        // Reset, handoff and tool-requested termination close the native Run.
        // The next idle submission then belongs to the new Run.
        if (inbox.items.length) return;
        const controls = await Promise.all(
          live.tools.map(async (slot) => {
            if (!slot.taskId) return;
            const task = await tx.task(slot.taskId);
            return task?.state.outcome?.result?.control;
          }),
        );
        if (controls.every((c) => c?.terminate) || controls.some((c) => c?.handoff !== undefined))
          return;
        if (await tx.submissionByRequest(conversation.id, m.id))
          throw Error("Session input was already adopted");
        if (job.stopSignal?.aborted) return;
        context.abortSignal?.throwIfAborted();
        job.authority.assertActive();
        const entry = await tx.appendEntry(UserEntry, conversation.id, {
          model: [{ role: "user", content: value, timestamp: Date.now() }],
        });
        const sub = await tx.createSubmission({
          conversationId: conversation.id,
          requestId: m.id,
          type: "input",
          status: "placed",
          entry: entry.id,
        });
        live.run.inputs.push(sub.id);
        publicationPossible = true;
        return true;
      }, context);
      if (!adopted) await inputs.releaseBeforePlacement(job.scope, m.id);
      else if (m.more_steers === false) job.steerHint.clear(ticket);
    } catch (error) {
      // Pi reports extension exceptions. Keep the same failure at the Worker
      // boundary so it cannot publish successful completion after a lost write.
      if (!context.abortSignal?.aborted && !job.stopSignal?.aborted) failure = error;
      if (m && !publicationPossible) await inputs.releaseBeforePlacement(job.scope, m.id);
      throw error;
    }
  }
  async function onYield(taskId) {
    if (closed || job.stopSignal?.aborted) return;
    try {
      await recoverReservation();
      job.authority.assertActive();
      selectedFollowUp ??= await inputs.selectAt(job.scope, "yield", taskId);
    } catch (error) {
      failure = error;
      throw error;
    }
  }
  async function admit(m) {
    if (!m || closed || job.stopSignal?.aborted) return false;
    if (failure) throw failure;
    if (m.withdrawing) {
      await inputs.releaseBeforePlacement(job.scope, m.id);
      return false;
    }
    let value;
    try {
      value = await content(m);
      job.authority.assertActive();
    } catch (error) {
      await inputs.releaseBeforePlacement(job.scope, m.id);
      throw error;
    }
    if (job.stopSignal?.aborted) {
      await inputs.releaseBeforePlacement(job.scope, m.id);
      return false;
    }
    lastSubmission = await conversation.submit(
      { type: "input", requestId: m.id, content: value, whenBusy: "reject" },
      ctx,
    );
    return true;
  }
  if (job.stopSignal?.aborted) abort();
  return {
    postTools,
    onYield,
    assertHealthy() {
      if (failure) throw failure;
    },
    async start() {
      if (closed || job.stopSignal?.aborted) return false;
      job.authority.assertActive();
      return admit(await inputs.selectAt(job.scope, "start"));
    },
    async finish() {
      if (!lastSubmission) {
        const active = await harness.snapshot(LiveDoc, conversation.id, ctx);
        const id =
          active?.run?.inputs[0] ??
          (job.recovering ? await inputs.lastPlaced(job.scope) : undefined);
        const record = id
          ? { id }
          : job.id && (await storage.submissionByRequest(conversation.id, job.id, ctx));
        if (record) {
          lastSubmission = await harness.submission(record.id, ctx);
          if (!lastSubmission) throw Error("Restored native input is missing");
        }
      }
      await recoverReservation();
      let receipt;
      for (;;) {
        await conversation.waitForIdle(ctx);
        if (failure) throw failure;
        receipt = await lastSubmission?.status(ctx);
        if (await atIdle?.(receipt)) break;
        if (receipt?.status === "unanswered" && receipt.reason !== "reset") break;
        if (!selectedFollowUp || job.stopSignal?.aborted) break;
        const reserved = await inputs.reservedFollowUp(job.scope, selectedFollowUp.id);
        const selected = selectedFollowUp;
        selectedFollowUp = undefined;
        if (!reserved || reserved.id !== selected.id) break;
        // The same sealed answer must precede this submission even when a new
        // Worker inherited the reservation before Pi committed its answer.
        const task = await storage.task(Number(reserved.boundary_task), ctx);
        if (!receipt?.answer || task?.state.outcome?.result?.entryId !== receipt.answer) {
          await inputs.releaseBeforePlacement(job.scope, reserved.id);
          break;
        }
        if (!(await admit(reserved))) break;
      }
      return receipt;
    },
    close() {
      closed = true;
      job.stopSignal?.removeEventListener("abort", abort);
    },
  };
}
