import { platformResult, type PlatformOperation } from "./platform-command.ts";
import type { ImageContent } from "@earendil-works/pi-ai";
import { readImage } from "./read-image.ts";
import { awaitWithContext, type Context } from "@earendil-works/chord/context";
import {
    defineSignal,
    defineExtension,
    hook,
    ToolTask,
    type CommitPublication,
    type Harness,
    type HarnessInspection,
    type TaskId,
    type ToolExecutionApi,
    type ToolExecutionResult,
    type ToolPark,
    type ToolTaskCheckpoint,
} from "@earendil-works/pi-durable";
import { randomUUID } from "node:crypto";
import { Type } from "typebox";
import type { Pool } from "pg";
import type { WorkspaceChoice } from "./turn-record.ts";
import type { WorkspaceChannel } from "./sandbox-protocol.ts";
import type { SessionLease } from "./session-leases.ts";
import { inTransaction } from "./postgres.ts";
import { SessionWakeNotifier } from "./session-wake-notifier.ts";
import { commandHash, type Admission, type ToolCommand, type ToolRequest } from "./tool-executor.ts";

export const ready = defineSignal({ name: "pma.reply", version: 1, schema: Type.Boolean() });
const memo = "pma.operation";
type Operation = { tool?: string; id: string; deadline: number | null; epoch: string; commandHash: string };
export type ReplyAddress = Operation & { sessionId: string; taskId: TaskId };
type Accepted = "saved" | "late" | "duplicate" | "closed" | "unrecognized" | "conflict";

export function isReplyWait(record: {
    kind: string;
    memos?: Readonly<Record<string, unknown>>;
    state: { status: string; signals?: readonly { signal: string; key: string }[] };
}) {
    const op = (record.memos?.[memo] ?? record.memos?.["pma.device"]) as Operation | undefined;
    const keys = record.state.signals;
    return (
        record.kind === "pi.tool" && op && keys?.length === 1 && keys[0].key === op.id
        && keys[0].signal === (op.tool ? platformResult.name : ready.name)
    );
}

export type JobReply = string | { text: string; isError: boolean; image?: ImageContent; details?: ToolExecutionResult["details"]; unavailableDirectory?: WorkspaceChoice };

export type Delivery = { decision: "inline"; reply: Exclude<JobReply, string> }
    | { decision: "stopped" | "fenced" | "unavailable" | "pending" | "unconfirmed" | "conflict" | "expired" };

function toolResult(reply: JobReply | undefined, missing: string): ToolExecutionResult {
    if (typeof reply === "object" && reply.isError && reply.unavailableDirectory) {
        return {
            output: [{ type: "text", text: reply.text }],
            isError: true,
            details: { unavailableDirectory: reply.unavailableDirectory },
            control: { terminate: true },
        };
    }
    if (typeof reply === "object" && reply.image && !reply.isError) {
        const image = readImage(reply.image);
        if (!image || Buffer.byteLength(reply.text) > 40 * 1024)
            return { output: [{ type: "text", text: "Invalid or oversized image reply." }], isError: true };
        return { output: [image, { type: "text", text: reply.text }], isError: false };
    }
    const text = typeof reply === "string" ? reply : reply?.text ?? missing;
    return { output: [{ type: "text", text }], isError: reply === undefined || (typeof reply !== "string" && reply.isError),
        ...(typeof reply === "object" && reply.details !== undefined && { details: reply.details }) };
}

export async function within<T>(work: Promise<T>, ms: number) {
    let timer: NodeJS.Timeout | undefined;
    try {
        return await Promise.race([work, new Promise<undefined>(resolve => {
            timer = setTimeout(() => resolve(undefined), ms);
        })]);
    } finally {
        clearTimeout(timer);
    }
}

export class ToolReplies {
    private readonly pool: Pool;
    private readonly hints: SessionWakeNotifier;

    constructor(pool: Pool) {
        this.pool = pool;
        this.hints = new SessionWakeNotifier(pool.options, undefined, 5);
    }

    async accept(address: ReplyAddress, text: JobReply): Promise<Accepted> {
        const { sessionId, taskId, id, epoch, deadline } = address;
        const { rows } = await this.pool.query<{ status: Accepted }>(
            "SELECT pma_platform.accept_tool_reply($1,$2,$3,$4,$5,$6) AS status",
            [sessionId, taskId, id, epoch, deadline === null ? null : new Date(deadline), JSON.stringify(text)],
        );
        const status = rows[0].status;
        if (status === "saved" || status === "duplicate") this.hints.markReply(sessionId);
        return status;
    }

    async deliver(
        address: ReplyAddress,
        owner: string,
        work: Promise<Exclude<JobReply, string>>,
        track: (job: Promise<unknown>) => void,
    ): Promise<Delivery> {
        const reply = await within(work, shortWaitMs);
        if (reply) return { decision: "inline", reply };
        track(work.then(result => this.saveDelayed(address, owner, result)));
        return { decision: "pending" };
    }

    async saveDelayed(address: ReplyAddress, owner: string, reply: JobReply): Promise<Accepted> {
        const { sessionId, taskId, id, epoch, deadline, commandHash } = address;
        const { rows: [row] } = await this.pool.query<{ status: Accepted }>(
            "SELECT pma_platform.save_delayed_reply($1,$2,$3,$4,$5,$6,$7,$8) AS status",
            [sessionId, taskId, id, epoch, new Date(deadline!), Buffer.from(commandHash, "hex"), owner, JSON.stringify(reply)],
        );
        if (row.status === "saved" || row.status === "duplicate") this.hints.markReply(sessionId);
        return row.status;
    }

    close() {
        return this.hints.close();
    }
}

export const shortWaitMs = 500;

function localReply(id: string) {
    let resolve!: (text?: JobReply) => void;
    const result = new Promise<JobReply | undefined>((done) => { resolve = done; });
    return { id, result, resolve, state: "pending" as "pending" | "received" | "parking" };
}

type ReplyTarget = { id: string; tool?: string };
type SignalWait = ReplyTarget & { state: "signal" };

function signalWait(record: HarnessInspection["tasks"][number]["record"]): SignalWait | undefined {
    if (record.kind !== "pi.tool" || record.state.status === "terminal") return;
    const op = (record.memos?.[memo] ?? record.memos?.["pma.device"]) as ReplyTarget | undefined;
    if (op) return { state: "signal", id: op.id, tool: op.tool };
}

/** One lease's waiters. PG retains the reply until Pi commits the terminal Task. */
export class ShortToolWaits {
    private readonly calls = new Map<TaskId, ReturnType<typeof localReply> | SignalWait>();
    private readonly timers = new Set<() => void>();
    private readonly changed: (waiting: boolean) => void;
    private readonly recheck: () => void;

    constructor(changed: (waiting: boolean) => void, recheck: () => void) {
        this.changed = changed;
        this.recheck = recheck;
    }

    get targets(): ReadonlyMap<TaskId, ReplyTarget> { return this.calls; }

    restore(tasks: HarnessInspection["tasks"]) {
        for (const { record } of tasks) {
            const target = signalWait(record);
            if (target) this.calls.set(record.id, target);
        }
    }

    observe({ changes }: CommitPublication) {
        for (const change of changes) {
            if (change.type !== "task" || change.value.kind !== "pi.tool") continue;
            const task = change.value;
            const target = signalWait(task);
            if (!target) {
                this.calls.delete(task.id);
                continue;
            }
            const prior = this.calls.get(task.id);
            // Pi publishes the memo before execute can submit, even if the callback beats the admission ACK.
            if (task.state.status === "running" && !target.tool && task.memos?.[memo]) {
                const checkpoint = task.state.checkpoint as ToolTaskCheckpoint;
                if (checkpoint.phase === "execute" && checkpoint.replay === "safe" && !checkpoint.wake) {
                    if (!prior || prior.state === "signal") this.calls.set(task.id, localReply(target.id));
                    continue;
                }
            }
            this.calls.set(task.id, target);
            if (prior && prior.state !== "signal" && task.state.status === "sleeping") this.recheck();
        }
    }

    pendingIds() {
        return [...this.calls.values()].filter(call => call.state === "pending").map(call => call.id);
    }

    offer(task: TaskId, id: string, body: string | null) {
        const call = this.calls.get(task);
        if (!call || call.state === "signal" || call.id !== id) return false;
        if (call.state === "pending") {
            if (body === null) this.recheck(); // The query began before memo publication.
            else {
                call.state = "received";
                call.resolve(JSON.parse(body) as JobReply);
            }
        }
        return true;
    }

    get parking() {
        return [...this.calls.values()].some(call => call.state === "parking");
    }

    interrupt() {
        for (const expire of this.timers) expire();
    }

    async wait(api: ToolExecutionApi, op: Operation, signal?: AbortSignal) {
        const call = this.calls.get(api.taskId);
        if (!call || call.state === "signal" || call.id !== op.id) return;
        signal?.throwIfAborted();
        if (call.state === "received") return call.result;
        const expire = () => {
            if (call.state !== "pending") return;
            // Keep suppressing signals until Pi publishes sleep, then check once for any missed reply.
            call.state = "parking";
            call.resolve();
        };
        const ms = op.deadline === null ? shortWaitMs : Math.min(shortWaitMs, op.deadline - api.now());
        if (ms <= 0) return expire();
        const timer = setTimeout(expire, ms);
        signal?.addEventListener("abort", expire, { once: true });
        this.timers.add(expire);
        try {
            if (this.timers.size === 1) this.changed(true);
            const text = await call.result;
            signal?.throwIfAborted();
            return text;
        } finally {
            clearTimeout(timer);
            signal?.removeEventListener("abort", expire);
            this.timers.delete(expire);
            if (!this.timers.size) this.changed(false);
        }
    }
}

export async function deliverReplies(
    pool: Pool,
    sessionId: string,
    harness: Harness,
    context: Context,
    stopping: () => boolean,
    local?: ShortToolWaits,
) {
    // Completed operations remain until Turn settlement. Only Pi's live Tasks can receive a signal.
    const targets = local?.targets ?? new Map((await harness.inspect(context)).tasks.flatMap(({ record }) => {
        const target = signalWait(record);
        return target ? [[record.id, target] as const] : [];
    }));
    if (!targets.size || stopping()) return;
    const { rows } = await pool.query<{ task_id: string; operation_id: string; body: string | null }>(
        `SELECT task_id,operation_id,
                CASE WHEN operation_id=ANY($3::uuid[]) OR content->>'kind'='platform'
                     THEN content->>'result' END AS body
         FROM pma_platform.tool_operations
         WHERE session_id=$1 AND task_id=ANY($2::bigint[]) AND state='completed'`,
        [sessionId, [...targets.keys()], local?.pendingIds() ?? []],
    );
    for (const row of rows) {
        if (stopping()) return;
        const id = Number(row.task_id) as TaskId;
        const op = targets.get(id);
        if (op?.id !== row.operation_id || local?.offer(id, row.operation_id, row.body)) continue;
        if (op.tool && row.body !== null) await harness.signal(id, platformResult, op.id, row.body, context);
        else if (!op.tool) await harness.signal(id, ready, op.id, true, context);
    }
}

export class SessionJobs {
    private readonly pool: Pool;
    private readonly lease: SessionLease;
    private readonly local?: ShortToolWaits;
    private readonly onRefusal: (reason: "fenced" | "stopped") => void;
    private readonly canSend: () => boolean;
    constructor(
        pool: Pool,
        lease: SessionLease,
        onRefusal: (reason: "fenced" | "stopped") => void,
        canSend: () => boolean,
        local?: ShortToolWaits,
    ) {
        this.pool = pool;
        this.lease = lease;
        this.local = local;
        this.onRefusal = onRefusal;
        this.canSend = canSend;
    }

    private async result(id: TaskId, op: Operation | PlatformOperation, signaled = false) {
        if (signaled) {
            const { rows: [hit] } = await this.pool.query<{ result: string }>(
                "SELECT content->>'result' AS result FROM pma_platform.tool_operations WHERE session_id=$1 AND task_id=$2 AND operation_id=$3 AND state='completed'",
                [this.lease.sessionId, id, op.id],
            );
            if (hit) return { text: JSON.parse(hit.result) as JobReply, remaining: 0 };
        }
        return inTransaction(this.pool, "write", async (client) => {
            await client.query("SELECT 1 FROM pma_platform.session_fencing WHERE session_id=$1 FOR UPDATE", [
                this.lease.sessionId,
            ]);
            const {
                rows: [row],
            } = await client.query<{ result: string | null; remaining: number }>(
                `
                SELECT (SELECT content->>'result' AS result FROM pma_platform.tool_operations
                         WHERE session_id=$1 AND task_id=$2 AND operation_id=$3 AND state='completed') AS result,
                       ceil(extract(epoch FROM ($4::timestamptz-clock_timestamp())) * 1000)::float8 AS remaining
            `,
                [this.lease.sessionId, id, op.id, "deadline" in op && op.deadline !== null ? new Date(op.deadline) : null],
            );
            return {
                text: row.result === null ? undefined : (JSON.parse(row.result) as JobReply),
                remaining: row.remaining,
            };
        });
    }

    async receiveOnly(api: ToolExecutionApi, context: Context): Promise<ToolExecutionResult | ToolPark> {
        const op = await api.memo<Operation>(memo, context);
        if (!op || op.deadline === null) throw Error("Missing pending tool operation");
        const { text, remaining } = await this.result(api.taskId, op, !!api.wake);
        if (text !== undefined || remaining <= 0)
            return toolResult(text, "Timed out waiting for the result. Outcome unknown.");
        return { kind: "sleep", signals: [ready.key(op.id)], until: api.now() + remaining };
    }

    async workspace(
        api: ToolExecutionApi,
        context: Context,
        timeoutMs: number,
        command: ToolCommand,
        channel: WorkspaceChannel,
    ): Promise<ToolExecutionResult | ToolPark> {
        if (api.wake) return this.receiveOnly(api, context);
        const interrupted = async (op: Operation) => {
            const { text } = await this.result(api.taskId, op);
            return toolResult(text, "Tool delivery could not be confirmed. Outcome unknown. Do not automatically retry.");
        };
        const prior = await api.memo<Operation>(memo, context);
        if (prior) return interrupted(prior);

        const deadline = api.now() + timeoutMs;
        const { sessionId, epoch, leaseId } = this.lease;
        const signal = context.abortSignal;
        const notSent = () => toolResult(undefined, "Workspace dispatch stopped. No command was sent.");
        const ticket = await channel.take(this.lease, signal, timeoutMs, this.canSend).catch(() => "unavailable" as const);
        signal?.throwIfAborted();
        if (!ticket || !this.canSend()) return notSent();
        if (typeof ticket === "string") {
            if (ticket === "stopped" || ticket === "fenced") this.onRefusal(ticket);
            return toolResult(undefined, "Workspace preparation failed (" + ticket + "). No command was sent.");
        }
        const op = await api.memo(memo, { id: ticket.id, deadline, epoch, commandHash: commandHash(command) }, context);
        if (op.id !== ticket.id) return interrupted(op);
        signal?.throwIfAborted();
        if (!this.canSend()) return notSent();
        const address = { ...op, sessionId, taskId: api.taskId };
        // Stop abandons only this wait. Pi's abort hook checks for a saved reply under the Session lock.
        const sent = channel.send(ticket.route, { address, epoch, leaseId, command }).catch(() => undefined);
        const result = await awaitWithContext(sent, context);
        if (!result || result.decision === "unconfirmed") return interrupted(op);
        if (result.decision === "inline") return toolResult(result.reply, "");
        if (result.decision === "pending") return { kind: "sleep", signals: [ready.key(op.id)], until: op.deadline };
        if (result.decision === "fenced" || result.decision === "stopped") this.onRefusal(result.decision);
        return toolResult(undefined, "Workspace admission refused (" + result.decision + "). No command was sent.");
    }

    async wait(
        api: ToolExecutionApi,
        context: Context,
        timeoutMs: number | null,
        command: ToolCommand,
        submit: (request: ToolRequest) => Promise<Admission | Delivery>,
    ): Promise<ToolExecutionResult | ToolPark> {
        if (
            timeoutMs !== null &&
            (!Number.isSafeInteger(timeoutMs) || timeoutMs < 1 || api.now() + timeoutMs > 8.64e15)
        )
            throw new Error("Invalid job timeout");
        const id = randomUUID();
        const op = await api.memo(
            memo,
            {
                id,
                deadline: timeoutMs === null ? null : api.now() + timeoutMs,
                epoch: this.lease.epoch,
                commandHash: commandHash(command),
            },
            context,
        );
        if (command.name === "device" && op.id !== id) return this.receiveOnly(api, context);
        const received = await api.readSignal(ready, op.id, context);
        if (received || (op.deadline !== null && api.now() >= op.deadline)) {
            const { text, remaining } = await this.result(api.taskId, op, !!received);
            if (text === undefined && remaining > 0) {
                // Pi already consumed this signal key. A fast local clock must not move the PG deadline.
                return { kind: "sleep", until: api.now() + remaining };
            }
            return toolResult(text, "Timed out waiting for the result. Outcome unknown.");
        }
        const { sessionId, epoch, leaseId } = this.lease;
        let status: Admission | Delivery;
        context.abortSignal?.throwIfAborted();
        if (command.name === "device" && !this.canSend())
            return toolResult(undefined, "Device dispatch stopped. No command sent.");
        try {
            const sent = submit({ address: { ...op, sessionId, taskId: api.taskId }, epoch, leaseId, command });
            status = await awaitWithContext(sent, context);
        } catch {
            context.abortSignal?.throwIfAborted();
            const { text } = await this.result(api.taskId, op);
            return toolResult(text, "Tool delivery was not confirmed. Outcome unknown.");
        }
        if (typeof status === "object") {
            if (status.decision === "inline") return toolResult(status.reply, "");
            if (status.decision === "pending")
                return { kind: "sleep", signals: [ready.key(op.id)], until: op.deadline! };
            if (status.decision === "unconfirmed") return this.receiveOnly(api, context);
            if (status.decision === "fenced" || status.decision === "stopped") this.onRefusal(status.decision);
            return toolResult(undefined, "Device admission refused (" + status.decision + "). No command sent.");
        }
        if (status === "fenced" || status === "stopped") {
            this.onRefusal(status);
        } else if (status !== "accepted" && status !== "duplicate") {
            return { output: [{ type: "text", text: `Tool admission refused (${status}).` }], isError: true };
        } else if (this.local) {
            const text = await this.local.wait(api, op, context.abortSignal);
            if (text !== undefined) return toolResult(text, "");
        }
        return { kind: "sleep", signals: [ready.key(op.id)], ...(op.deadline === null ? {} : { until: op.deadline }) };
    }

    extension() {
        return defineExtension({
            name: "pma-jobs",
            hooks: [
                hook(ToolTask, {
                    afterTool: async (_call, result, api, context) => {
                        if (!result.diagnostics?.some((d) => d.code === "aborted")) return;
                        const op = await api.memo<Operation | PlatformOperation>(memo, context);
                        if (!op) return;
                        const { text } = await this.result(api.taskId, op);
                        return toolResult(text, "Stopped waiting. Outcome unknown.");
                    },
                }),
            ],
        });
    }
}
