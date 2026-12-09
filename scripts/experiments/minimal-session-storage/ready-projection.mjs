import {
  durableControlIntent,
  durableControlRecovery,
  executionWorkId,
  isSessionCommandTool,
  sessionTurnScope,
} from "@pi-cloud/protocol";
import { isMcpReference, isOrdinaryHostReference } from "./workspace-operations.mjs";
import { bashLogFrames, foldBashProposals } from "./bash-intent-log.mjs";
import { projectWorld } from "./conversation-world.mjs";
import { projectChildOutcomes } from "./child-outcomes.mjs";
import { foldRootPresentation } from "./root-presentation-frame.mjs";
import assert from "node:assert/strict";
import { performance } from "node:perf_hooks";
import {
  installPrefixSql,
  applyPrefixSql,
  applyMovingSql,
  applyBulkUsageSql,
  projectionStarts,
} from "./ready-projection-sql.mjs";
import {
  foldLive,
  foldToolReferences,
  checkpoint,
  plainAnswer,
  replayableMetadata,
  useSynchronousPolicy,
  movingStarts,
  assertFamilySettled,
} from "./moving-checkpoint.mjs";

import { canGroupUsage, coCommittedUsage } from "./usage-study.mjs";

export const isPrefixStudy = (name) =>
  ["prefix-smoke", "prefix-study", "prefix-confirm"].includes(name) || isMovingStudy(name);
export const isMovingStudy = (name) =>
  [
    "moving-smoke",
    "moving-study",
    "moving-confirm",
    "moving-finish",
    "workspace-fanout",
    "workspace-rate",
    "workspace-rate-confirm",
    "workspace-rate-input",
    "workspace-continuation",
    "workspace-guest-continuation",
    "workspace-guest-mix",
    "message-rate",
    "message-rate-smoke",
    "message-rate-confirm",
    "fork-rate",
    "fork-rate-confirm",
    "fork-rate-smoke",
    "fork-rate-index",
    "usage-rate-bulk",
    "usage-rate-bulk-confirm",
    "usage-rate-bulk-smoke",
    "usage-rate-smoke",
    "usage-rate-confirm",
    "usage-rate",
  ].includes(name);
export function recoveryConnectionError(error) {
  return (
    /^(08|57P0[123]$|ECONNRESET$|EPIPE$|ECONNREFUSED$|40001$|PZ003$)/.test(error?.code ?? "") ||
    /connection (?:terminated|ended)|timeout exceeded when trying to connect/i.test(
      error?.message ?? "",
    )
  );
}

// The same native fold prepares a private overlay. Entries, Inbox values and
// previous native batches are immutable; the scalar Run state is copied.
class Draft {
  constructor(base, templates, witness, restoring) {
    this.changes = new Map();
    this.after = [];
    this.frames = [];
    this.barrier = false;
    this.views = {
      get: (id) => {
        const v = this.changes.has(id) ? this.changes.get(id) : base.get(id);
        return v ? { ...v } : undefined;
      },
      set: (id, v) => this.changes.set(id, v),
      delete: (id) => this.changes.set(id, null),
    };
    this.base = base;
    this.templates = templates;
    this.witness = witness;
    this.restoring = restoring;
  }
  begin(record) {
    this.frame = {
      offset: String(record.offset),
      generation: record.fact.scope.fencingToken,
      ops: [],
    };
    this.frames.push(this.frame);
  }
  acquire(f) {
    return {
      release() {},
      query: async (sql, args) => {
        const { message, inbox, finish, plainMessage, plainInbox } = this.templates;
        if (
          sql === "begin" ||
          sql === "commit" ||
          sql === "rollback" ||
          sql.startsWith("select id from runs where tenant_id=") ||
          sql.startsWith("select id from turns where tenant_id=")
        )
          return { rowCount: 1, rows: [] };
        let kind,
          expected = 1,
          opening = false,
          canonical = sql;
        if (sql === message || sql === plainMessage) {
          kind = "message";
          canonical = message;
          if (sql === plainMessage) args = [...args, f.scope.writerId];
          expected = JSON.parse(args[4]).length;
        } else if (sql === inbox || sql === plainInbox) {
          kind = "inbox";
          canonical = inbox;
          if (sql === plainInbox) args = [...args, executionWorkId(f.scope), f.scope.writerId];
          opening = f.commit.writes.some(
            (w) =>
              w.type === "document.create" &&
              w.record.kind === "pi.inbox" &&
              w.record.id === args[3],
          );
          if (!opening) this.barrier = true;
        } else if (sql === finish) {
          kind = "finish";
          this.barrier = true;
        } else throw new Error("Write shape outside ready-prefix experiment");
        this.witness?.(f, canonical, args);
        this.frame.ops.push({ kind, args, count: expected });
        return { rowCount: expected, rows: [{ accepted: true, writes: expected }] };
      },
    };
  }
  adopt(notify) {
    for (const [id, v] of this.changes) {
      if (v) this.base.set(id, v);
      else this.base.delete(id);
    }
    if (notify) for (const publish of this.after) publish();
  }
}

// The SQL port receives only Flow coordinates, native contents and source stamps.
function flowFrames(frames) {
  return frames.map((frame) => {
    const intents = frame.ops
      .filter((op) => op.kind === "tool-admission")
      .map(({ args, delivery }) => ({
        ...args[4],
        ordinal: args[3],
        ...(delivery && { delivery }),
      }))
      .sort((a, b) => a.ordinal - b.ordinal);
    let folded = false;
    const ops = frame.ops
      .filter((op) => op.kind !== "tool-admission")
      .map((op) => {
        const a = op.args,
          [tenant, flow] = a;
        switch (op.kind) {
          case "message": {
            let content = a[4];
            if (intents.length && !folded) {
              const rows = JSON.parse(content);
              const native = rows.find((row) => row.role === "pi.native");
              if (native) {
                native.tool_intents = intents;
                content = JSON.stringify(rows);
                folded = true;
              }
            }
            return { kind: "message", args: [tenant, flow, a[3], content] };
          }
          case "inbox":
            return { kind: "inbox", args: a.slice(0, 7) };
          case "world":
            return { kind: "world", args: [tenant, flow, a[4]], state: op.state };
          case "catalog-selection":
            return { kind: op.kind, args: [tenant, flow, a[3]], source: op.source };
        }
        let seq, row, manualTask;
        if (op.kind === "delegation-intent") {
          const intent = a[4];
          seq = intent.sequence;
          row = {
            conversation: intent.conversationId,
            ordinal: a[3],
            role: "pma.delegation",
            content: JSON.stringify(op.delivery ? { ...intent, delivery: op.delivery } : intent),
            task: intent.taskId,
            assistant: intent.assistantEntry,
          };
        } else {
          seq = a[4];
          row = { conversation: a[3], ordinal: a[5] };
          switch (op.kind) {
            case "compact-command":
              Object.assign(row, {
                role: "pma.compact-request",
                compact_request_id: a[6],
                content: a[7],
              });
              break;
            case "compact-transition":
              Object.assign(row, { role: a[7], compact_task_id: a[6], content: a[8] });
              if (a[7] === "pma.compact-submission") manualTask = a[6];
              break;
            case "tool-delivery":
              Object.assign(row, {
                role: a[6],
                content: JSON.stringify({ delivery: op.delivery }),
              });
              break;
            default:
              throw Error("Unrecognized independent history operation: " + op.kind);
          }
        }
        if (op.source) row.source_session_id = op.source[0];
        return { kind: "message", args: [tenant, flow, seq, JSON.stringify([row])], manualTask };
      });
    assert(!intents.length || folded, "Tool admissions require their original native commit");
    return { offset: frame.offset, generation: frame.generation, ops };
  });
}

export class ReadyProjection {
  constructor(db, topic, sessions, templates) {
    Object.assign(this, { db, topic, sessions, templates });
    this.next = new Map();
    this.effects = new Map();
    this.generation = 0;
    this.width = 0;
  }
  async install() {
    await installPrefixSql(this.db, this.templates);
  }
  revoke() {
    this.generation++;
    this.sessions.clear();
    this.effects.clear();
    this.next.clear();
  }
  canDeliver({ partition, offset }) {
    return this.effects.get(partition)?.has(offset) === true;
  }
  configure(width, policy = "fixed") {
    assert([0, 1, 16].includes(width));
    assert(
      ["fixed", "moving-sync", "selective", "replay-finish", "recorded-history"].includes(policy),
    );
    this.policy = policy;
    this.width = width;
    this.stats = {
      commits: 0,
      usageUpserts: 0,
      usageStatements: 0,
      multiUsageStatements: 0,
      recordsInTransactions: 0,
      logicalWrites: 0,
      transactionsByWrites: {},
      covered: 0,
      obsolete: 0,
      poolMs: 0,
      holdMs: 0,
      zeroWritePrefixes: 0,
      maxRecords: 0,
      syncTransactions: 0,
      asyncTransactions: 0,
      checkpointAdvances: 0,
      firstPins: 0,
      pinOnlyWrites: 0,
    };
  }
  // Only independent benchmark trials reset the fixture. Assignment recovers
  // the existing head; a fresh process must never overwrite it.
  async reset(ends, width, policy) {
    this.revoke();
    this.configure(width, policy);
    await this.db.query(
      `insert into accepted_fact_projection_offsets select $1,p,n from unnest($2::int[],$3::bigint[]) as v(p,n)
      on conflict(topic,partition) do update set next_offset=excluded.next_offset`,
      [this.topic, [...ends.keys()], [...ends.values()].map(String)],
    );
    this.next = new Map(ends);
  }
  async recover(bounds) {
    const generation = this.generation;
    const starts =
      this.policy === "fixed"
        ? await projectionStarts(this.db, this.topic, bounds)
        : await movingStarts(this.db, this.topic, bounds, this.independentSessions);
    assert.equal(generation, this.generation, "Assignment changed during bootstrap");
    for (const [p, next, start, states] of starts) {
      if (start instanceof Error) continue;
      this.next.set(p, next);
      for (const [id, s] of states ?? []) this.sessions.set(id, s);
    }
    return new Map(starts.map(([p, , start]) => [p, start]));
  }
  async apply(ready, current, process, witness, connect = () => this.db.connect()) {
    if (!this.width) return 1;
    return this.#apply(ready.slice(0, this.width), current, process, witness, connect, false);
  }
  async applyToolIntents(ready, current, process) {
    assert(
      this.width && this.policy === "recorded-history" && ready.length > 0 && ready.length <= 128,
    );
    return this.#apply(ready, current, process, undefined, () => this.db.connect(), true);
  }
  async #apply(candidates, current, process, witness, connect, intentPrefix) {
    const generation = this.generation;
    const owned = () => current() && this.generation === generation;
    const partition = candidates[0].partition,
      expected = this.next.get(partition);
    assert(expected !== undefined && owned(), "Missing projection assignment");
    const covered = candidates[0].offset < expected;
    if (intentPrefix) assert(!covered && candidates[0].offset === expected);
    const draft = new Draft(this.sessions, this.templates, covered ? undefined : witness, covered);
    const effects = new Set();
    this.effects.delete(partition);
    // The independent consumer already admitted the generation from source history.
    // The older shared-Run study resolves its own owners on rewind.
    const owners =
      covered && !this.independentSessions
        ? await this.activeRuns(partition, candidates)
        : undefined;
    const kept = [];
    for (const r of candidates) {
      if (r.offset < expected !== covered) break;
      assert.equal(r.partition, partition);
      if (intentPrefix)
        assert(
          r.topic === this.topic && r.offset === expected + BigInt(kept.length),
          "Noncontiguous PG tool prefix",
        );
      draft.begin(r);
      kept.push(r);
      const f = r.fact;
      const workId = executionWorkId(f.scope);
      const hasEffect = !!(f.tools?.length || f.cancellations?.length);
      const previous = draft.views.get(workId);
      const owner = owners?.get(workId);
      if (
        owners &&
        (!owner ||
          owner.tenant_id !== f.scope.tenantId ||
          owner.session_id !== f.scope.piSessionId ||
          owner.lease_id !== f.scope.writerId ||
          r.offset < BigInt(owner.projection_first))
      )
        continue;
      if (covered && previous && f.kind === "durable_commit" && f.commit.seq <= previous.seq) {
        if (f.commit.seq === previous.seq) assert.equal(f.factId, previous.lastFact);
        if (
          hasEffect &&
          (!f.tools?.length || owner?.state === "running") &&
          f.commit.seq === previous.seq &&
          previous.lastOffset === r.offset
        ) {
          effects.add(r.offset);
          break;
        }
        continue;
      }
      if (
        this.policy !== "fixed" &&
        f.kind === "work_finished" &&
        previous?.writer === f.scope.writerId
      )
        assertFamilySettled(previous);
      await process(r, draft);
      const view = draft.views.get(workId);
      const opened = !previous && view;
      if (!this.independentSessions && opened && !covered) {
        // Remember even a memory-only first fact before another Run can advance
        // this partition's checkpoint beyond it.
        const args = [f.scope.tenantId, f.scope.piSessionId, workId, f.scope.writerId];
        if (!draft.frame.ops.length) draft.frame.ops.push({ kind: "anchor", args, count: 1 });
        draft.frame.anchor = args;
      }
      if (this.policy !== "fixed") {
        draft.frame.strict = useSynchronousPolicy(f) || draft.barrier;
        if (
          (this.policy === "replay-finish" || this.policy === "recorded-history") &&
          f.kind === "work_finished" &&
          f.terminal.type === "turn.completed" &&
          draft.frame.ops.length === 1 &&
          draft.frame.ops[0].kind === "finish" &&
          !draft.frame.rejected
        ) {
          draft.frame.strict = false;
          draft.frame.history = true;
        }
        if (view && !draft.frame.rejected && f.kind === "durable_commit") {
          if (this.persistUsage !== undefined)
            coCommittedUsage(view, f, draft.frame, this.persistUsage && !covered);
          if (this.sessionInputs && !covered) {
            const receipts = new Map();
            for (const { type, value } of f.commit.writes) {
              if (
                type !== "submission" ||
                value.conversationId !== 1 ||
                value.type !== "input" ||
                !/^[a-f0-9]{8}-(?:[a-f0-9]{4}-){3}[a-f0-9]{12}$/i.test(value.requestId ?? "")
              )
                continue;
              if (value.status === "queued")
                throw Error("External Session input entered the native Inbox");
              if (value.status === "placed")
                receipts.set(value.requestId, {
                  id: value.requestId,
                  native_id: value.id,
                  state: "placed",
                });
            }
            if (receipts.size && !this.independentSessions) {
              draft.frame.sessionMail = [f.scope.tenantId, f.scope.piSessionId];
              draft.frame.strict = true;
              draft.frame.ops.push({
                kind: "session-input",
                args: [f.scope.tenantId, workId],
                receipts: [...receipts.values()],
                count: 1,
              });
            }
          }
          projectWorld(view, f, draft.frame);
          if (r.rootPresentation) {
            foldRootPresentation(view, f, draft.frame, this.independentSessions);
          }
          if (!this.independentSessions && (r.rootPresentation || this.delegatedRuns))
            projectChildOutcomes(
              view,
              f,
              draft.frame,
              r.nativeDispatches,
              this.delegatedRuns,
              this.namedExecutor,
            );
          view.liveDocs = foldLive(previous?.liveDocs, f.commit.writes);
          if (covered && owner?.projection_pin != null)
            view.pinOffset = BigInt(owner.projection_pin);
          const registered = foldToolReferences(
            view,
            previous,
            draft.frame,
            f,
            r.offset,
            r.workspaceBatch,
            r.rootPresentation,
            this.independentSessions,
          );
          if (this.bashLog || this.capturePrefix) foldBashProposals(view, f, draft.frame);
          if (f.tools?.length && !registered)
            throw new Error(
              "Moving projection requires a retained native reference for every dispatched Tool",
            );
          if (registered)
            draft.frame.strict =
              useSynchronousPolicy(f, true) ||
              draft.barrier ||
              draft.frame.ops.some((op) => op.kind !== "tool");
          const namedOffer =
            this.namedExecutor &&
            r.nativeDispatches?.some(
              (t) => t.target === "control" && !t.implementation && !t.sourceDocumentId,
            );
          if (
            !this.independentSessions &&
            (draft.frame.ops.length || namedOffer) &&
            !hasEffect &&
            !covered
          ) {
            const state = checkpoint(view, r, this.namedExecutor);
            if (state) {
              draft.frame.snapshot = { run: workId, writer: f.scope.writerId, state };
              delete view.pinOffset;
            }
          }
          if (
            !this.independentSessions &&
            !covered &&
            !draft.frame.snapshot &&
            previous?.pinOffset === undefined
          ) {
            const args = [f.scope.tenantId, f.scope.piSessionId, workId, f.scope.writerId];
            view.pinOffset = r.offset;
            draft.frame.pin = args;
            if (!draft.frame.ops.length) draft.frame.ops.push({ kind: "pin", args, count: 1 });
          }
          draft.views.set(workId, view);
          draft.frame.history =
            plainAnswer(draft.frame, f) ||
            (this.policy === "recorded-history" &&
              !draft.frame.strict &&
              !draft.frame.anchor &&
              draft.frame.ops.length > 0 &&
              draft.frame.ops.every((op) => op.kind === "message") &&
              f.commit.writes.every(
                (w) =>
                  (this.persistUsage !== undefined &&
                    w.type === "document.change" &&
                    Object.hasOwn(view.usageDocs ?? {}, w.id)) ||
                  (w.type === "entry" &&
                    w.value.model?.length === 1 &&
                    (w.value.model[0].role === "toolResult" ||
                      (w.value.model[0].role === "assistant" &&
                        w.value.model[0].stopReason === "toolUse" &&
                        w.value.model[0].content.some((b) => b.type === "toolCall")))),
              ) &&
              !hasEffect) ||
            replayableMetadata(draft.frame, f) ||
            (registered && !draft.frame.strict && !draft.frame.anchor);
          if (
            this.independentSessions &&
            !hasEffect &&
            !draft.barrier &&
            !draft.frame.anchor &&
            draft.frame.ops.some((op) => op.kind === "compact-transition") &&
            draft.frame.ops.every((op) => op.kind === "compact-transition" || op.kind === "message")
          ) {
            draft.frame.strict = false;
            draft.frame.history = true;
          }
        }
      }
      if (
        !this.independentSessions &&
        r.rootPresentation &&
        !covered &&
        !draft.frame.rejected &&
        draft.frame.ops.length
      ) {
        let rootThrough = opened ? 0 : undefined;
        for (const d of f.display) {
          const through = Math.max(
            d.coveredThrough ?? 0,
            ...d.events
              .filter(
                ({ event }) => event.type === "tool.started" || event.type === "tool.completed",
              )
              .map(({ event }) => event.seq),
          );
          if (d.scope.sessionId === f.scope.sessionId)
            rootThrough = Math.max(rootThrough ?? 0, through);
          else if (through > 0)
            (this.namedExecutor
              ? (draft.frame.namedDisplays ??= [])
              : (draft.frame.childDisplays ??= [])
            ).push({
              tenant: f.scope.tenantId,
              run: workId,
              session: d.scope.sessionId,
              turn: d.scope.turnId,
              through,
              seq: f.commit.seq,
            });
        }
        if (rootThrough !== undefined)
          draft.frame.rootDisplay = {
            tenant: f.scope.tenantId,
            session: f.scope.piSessionId,
            run: workId,
            writer: f.scope.writerId,
            through: rootThrough,
            seq: f.commit.seq,
          };
      }
      if (
        this.independentSessions &&
        f.catalogSelection &&
        !covered &&
        !draft.frame.rejected &&
        view?.writer === f.scope.writerId
      ) {
        draft.frame.ops.push({
          kind: "catalog-selection",
          args: [f.scope.tenantId, f.scope.piSessionId, workId, f.catalogSelection],
          count: 1,
        });
        draft.frame.strict = true;
      }
      if (
        this.independentSessions &&
        f.kind === "durable_commit" &&
        !covered &&
        !draft.frame.rejected &&
        view?.writer === f.scope.writerId
      ) {
        const admitted = new Map((r.nativeDispatches ?? []).map((ref) => [ref.taskId, ref]));
        const workspace = new Map((r.decodedOperations ?? []).map((op) => [op.taskId, op]));
        const delivery = (kind, original) => {
          const { scope, args: _args, ...reference } = original;
          const sessionId = r.partitionKey ?? f.scope.sessionId;
          return {
            kind,
            sourceId: r.observationSource,
            scope: sessionTurnScope(scope ?? { ...f.scope, sessionId, piSessionId: sessionId }),
            reference,
          };
        };
        const appendDelivery = (role, ordinal, conversationId, info) => {
          assert(ordinal >= 0, "Tool delivery requires a native write position");
          draft.frame.ops.push({
            kind: "tool-delivery",
            args: [
              f.scope.tenantId,
              f.scope.piSessionId,
              workId,
              conversationId,
              f.commit.seq,
              ordinal,
              role,
            ],
            delivery: info,
            count: 1,
          });
        };
        if (r.observationSource) {
          for (const op of workspace.values()) {
            if (op.action !== "cancel") continue;
            const ordinal = f.commit.writes.findLastIndex(
              (w) => w.type === "task" && w.value.id === op.taskId,
            );
            appendDelivery(
              "pma.tool-cancel",
              ordinal,
              op.conversationId,
              delivery("workspace", op),
            );
          }
        }
        for (const item of f.tools ?? []) {
          if (item.target === "cube" && !(this.bashLog && item.request.toolName === "bash"))
            admitted.set(item.taskId, {
              taskId: item.taskId,

              toolName: item.request.toolName,
              operationId: item.request.operationId,
              guest: true,
            });
        }
        for (const ref of admitted.values()) {
          if (ref.recovery && r.observationSource) {
            durableControlRecovery(f.commit, ref);
            const ordinal = f.commit.writes.findIndex(
              (w) => w.type === "document.create" && w.record.id === ref.recovery.documentId,
            );
            appendDelivery(
              "pma.tool-recovery",
              ordinal,
              ref.conversationId,
              delivery("control", ref),
            );
          }
          const point = ref.delegationPoint;
          if (
            ref.recovery ||
            (!ref.guest &&
              !isMcpReference(ref) &&
              !isSessionCommandTool(ref.toolName) &&
              !isOrdinaryHostReference(ref))
          )
            continue;
          // Execution keeps its private reply route. History carries only the public call identity.
          if (ref.toolName === "subagent" && !point)
            throw Error("Missing delegation admission point");
          const native = durableControlIntent(f.commit, ref);
          const ordinal = f.commit.writes.findIndex(
            (w) => w.type === "task" && w.value.id === ref.taskId,
          );
          const assistant = f.commit.writes[ordinal]?.value.input?.assistant;
          assert(
            Number.isSafeInteger(assistant) &&
              (!point || (point.through <= f.commit.seq && ref.toolName === "subagent")),
          );
          const intent = {
            toolName: ref.toolName,
            nativeCallId: native.callId,
            operationId: ref.operationId,
            sequence: f.commit.seq,
            conversationId: f.commit.writes[ordinal].value.conversationId,
            taskId: ref.taskId,
            assistantEntry: assistant,
            ...(point
              ? {
                  arguments: native.arguments,
                  requestEntry: point.requestEntry,
                  contextAnchor: ref.contextAnchor,
                  contextThrough: point.through,
                  ...(point.directoryDigest && { directoryDigest: point.directoryDigest }),
                }
              : {}),
          };
          draft.frame.ops.push({
            kind: point ? "delegation-intent" : "tool-admission",
            args: [f.scope.tenantId, f.scope.piSessionId, workId, ordinal, intent],
            ...(r.observationSource && {
              delivery: ref.guest
                ? delivery("workspace", workspace.get(ref.taskId))
                : delivery("control", ref),
            }),
            count: 1,
          });
          if (
            !point &&
            !draft.barrier &&
            this.policy === "recorded-history" &&
            draft.frame.ops.every((op) => op.kind === "tool-admission")
          ) {
            draft.frame.strict = false;
            draft.frame.history = true;
          } else {
            draft.frame.strict = true;
          }
        }
      }
      if (r.stagePresentation && !draft.frame.rejected)
        draft.after.push(r.stagePresentation(view, previous?.rootInputDoc));
      if (intentPrefix) {
        assert(
          r.workspaceBatch &&
            f.tools?.length === 1 &&
            !f.cancellations?.length &&
            !opened &&
            !draft.frame.rejected &&
            draft.frame.ops.length === 1 &&
            draft.frame.ops[0].kind === "tool" &&
            (f.display?.length ? draft.frame.strict : !draft.frame.strict && draft.frame.history) &&
            !draft.barrier,
          "Invalid warm execution projection",
        );
        draft.frame.intentPrefix = true;
      }
      if (draft.frame.nativeObjects) {
        const native = draft.frame.nativeObjects;
        delete draft.frame.nativeObjects;
        if (!covered && !draft.frame.rejected) {
          if (!view.sourceRecorded && (r.stampedAt == null || r.stampedAt === r.offset)) {
            native.source_session_id = r.partitionKey ?? f.scope.sessionId;
            view.sourceRecorded = true;
          }
          if (!draft.frame.ops.length && !draft.barrier && !hasEffect) {
            draft.frame.history = true;
            draft.frame.strict = false;
          }
          draft.frame.ops.push({
            kind: "message",
            args: [
              f.scope.tenantId,
              f.scope.piSessionId,
              workId,
              f.commit.seq,
              JSON.stringify([native]),
              f.scope.writerId,
            ],
            count: 1,
          });
        }
      }
      if (
        this.independentSessions &&
        view &&
        !view.sourceRecorded &&
        (r.stampedAt == null || r.stampedAt === r.offset)
      ) {
        const first = draft.frame.ops.find((op) =>
          [
            "compact-command",
            "compact-transition",
            "catalog-selection",
            "delegation-intent",
            "tool-admission",
          ].includes(op.kind),
        );
        if (first) {
          first.source = [r.partitionKey ?? f.scope.sessionId];
          view.sourceRecorded = true;
          draft.views.set(workId, view);
        }
      }
      if (hasEffect && !draft.frame.rejected) {
        assert(
          draft.frame.ops.some((op) => op.kind !== "anchor" && op.kind !== "pin"),
          "Tool requires stable native intent",
        );
        if (!covered || !f.tools?.length || owner?.state === "running") effects.add(r.offset);
      }
      if (
        draft.barrier ||
        f.kind !== "durable_commit" ||
        (f.tools?.length && !intentPrefix) ||
        f.cancellations?.length ||
        f.commit.writes.some(
          (w) => w.type === "submission" && w.value.requestId && w.value.requestId !== workId,
        )
      )
        break;
    }
    const operations = draft.frames.filter((f) => f.ops.length || f.snapshot);
    let outcome = covered ? "covered" : "memory";
    if (!covered && operations.length) {
      const next = BigInt(operations.at(-1).offset) + 1n;
      const started = performance.now(),
        c = await connect(),
        taken = performance.now();
      try {
        if (!owned()) return kept.length;
        const relaxed =
          this.independentSessions ||
          ((this.policy === "selective" ||
            this.policy === "replay-finish" ||
            this.policy === "recorded-history") &&
            !draft.frames.some((f) => f.strict) &&
            operations.every((f) => f.history));
        const moving = this.policy !== "fixed";
        const usageCount = draft.frames.reduce((n, f) => n + (f.usage?.length ?? 0), 0);
        const grouped = this.bulkUsage && moving && canGroupUsage(draft.frames, usageCount);
        const statement = this.independentSessions
          ? "select * from project_flow_frames($1,$2,$3::jsonb)"
          : grouped
            ? applyBulkUsageSql
            : moving
              ? applyMovingSql
              : applyPrefixSql;
        const params = this.independentSessions
          ? [this.topic, partition, JSON.stringify(flowFrames(draft.frames))]
          : [
              this.topic,
              partition,
              String(expected),
              String(next),
              JSON.stringify(
                this.bashLog ? bashLogFrames(draft.frames, this.bashLog) : draft.frames,
              ),
              ...(moving
                ? [relaxed, this.policy === "replay-finish" || this.policy === "recorded-history"]
                : []),
            ];
        const {
          rows: [row],
        } = await c.query(statement, params);
        if (row.outcome === "applied") this.capturePrefix?.(statement, params);
        outcome = row.outcome;
        if (outcome === "recorded_without_dispatch") {
          // Tool intent terminates the ready prefix. Preserve the ordered writes,
          // while withholding the permission to start the physical operation.
          effects.delete(kept.at(-1).offset);
          outcome = "applied";
        }
        if (outcome === "applied" && moving) {
          assert.equal(row.mode, relaxed ? "off" : "on", "PG transaction policy mismatch");
          this.stats[row.mode === "off" ? "asyncTransactions" : "syncTransactions"]++;
          this.stats.usageUpserts += usageCount;
          this.stats.usageStatements += grouped ? 1 : usageCount;
          if (grouped) this.stats.multiUsageStatements++;
          this.stats.checkpointAdvances += draft.frames.filter((f) => f.snapshot).length;
          this.stats.firstPins += draft.frames.filter((f) => f.pin).length;
        }
      } finally {
        c.release();
        this.stats.poolMs += taken - started;
        this.stats.holdMs += performance.now() - taken;
      }
      if (!owned()) return kept.length;
      if (outcome === "covered") {
        if (this.policy !== "fixed") {
          const error = new Error("Reload the committed projection checkpoint");
          error.code = "PZ003";
          throw error;
        }
        // The first commit survived a lost client reply. Re-enter via the
        // durable head to validate restored state and suppress notifications.
        const {
          rows: [head],
        } = await this.db.query(
          "select next_offset from accepted_fact_projection_offsets where topic=$1 and partition=$2",
          [this.topic, partition],
        );
        if (!owned()) return kept.length;
        this.next.set(partition, BigInt(head.next_offset));
        return this.apply(kept, current, process, witness, connect);
      }
      this.next.set(partition, next);
      this.stats.commits++;
      const n = operations.reduce((a, f) => a + f.ops.length, 0);
      const pins = operations.reduce(
        (n, f) => n + f.ops.filter((op) => op.kind === "pin").length,
        0,
      );
      this.stats.pinOnlyWrites += pins;
      this.stats.logicalWrites += n - pins;
      this.stats.recordsInTransactions += kept.length;
      this.stats.transactionsByWrites[n] = (this.stats.transactionsByWrites[n] ?? 0) + 1;
      this.stats.maxRecords = Math.max(this.stats.maxRecords, kept.length);
    } else if (!covered) this.stats.zeroWritePrefixes++;
    if (!owned()) return kept.length;
    if (outcome === "obsolete") {
      this.stats.obsolete++;
      return kept.length;
    }
    if (outcome === "covered") this.stats.covered += kept.length;
    this.effects.set(partition, effects);
    draft.adopt(!covered);
    return kept.length;
  }
  async activeRuns(partition, records) {
    const ids = [...new Set(records.map((r) => executionWorkId(r.fact.scope)))];
    const { rows } = await this.db.query(
      `select id,tenant_id,session_id,lease_id,state,projection_first,projection_pin from runs
      where state in ('running','cancel_requested') and projection_partition=$1 and projection_first is not null and id=any($2::uuid[])`,
      [partition, ids],
    );
    return new Map(rows.map((row) => [row.id, row]));
  }
}
