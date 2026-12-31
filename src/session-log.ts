import type { Seq, StorageWrite, TaskId } from "@earendil-works/pi-durable";

export const maxSessionRecordBytes = 6 * 1024 * 1024;
export const maxToolGroup = 8;

type Writer = Readonly<{ sessionId: string; epoch: string }>;
export type CommitPart = Readonly<{ seq: Seq; nextId: number; writes: readonly StorageWrite[] }>;
export type SessionRecord = Writer & (
    | { readonly kind: "fence" }
    | { readonly kind: "work_parked"; readonly leaseId: string; readonly wakeAt?: number }
    | ({ readonly kind: "commit" } & CommitPart)
    | { readonly kind: "tool_group"; readonly parts: readonly CommitPart[] }
);

export function recordWeight(record: SessionRecord): number {
    return record.kind === "tool_group" ? record.parts.length : 1;
}

export function commitParts(record: SessionRecord): readonly CommitPart[] {
    if (record.kind === "tool_group") return record.parts;
    return record.kind === "commit" ? [record] : [];
}

export function executionTaskId(writes: readonly StorageWrite[]): TaskId | undefined {
    if (!Array.isArray(writes) || writes.length !== 1) return;
    const write = writes[0];
    if (write?.type !== "task" || write.value?.kind !== "pi.tool" || write.value.state?.status !== "running") return;
    const checkpoint = write.value.state.checkpoint;
    if (!checkpoint || typeof checkpoint !== "object" || !("phase" in checkpoint) || checkpoint.phase !== "execute") return;
    const id = write.value.id;
    return Number.isSafeInteger(id) && id > 0 ? id : undefined;
}

export type LogPosition = Readonly<{ partition: number; offset: bigint }>;
export type PublishSessionRecord = (record: SessionRecord) => Promise<LogPosition & { readonly bytes?: number }>;

const sessionIdFormat = /^[\da-f]{8}-(?:[\da-f]{4}-){3}[\da-f]{12}$/;
const writeKinds = new Set(["conversation", "entry", "task", "submission",
    "document.create", "document.copy", "document.change", "document.retire"]);

export function encodeSessionRecord(record: SessionRecord): Buffer {
    return Buffer.from(JSON.stringify({ version: 1, ...record }));
}

export function decodeSessionRecord(key: Buffer | string | null | undefined, content: Buffer | null): SessionRecord {
    const record = content && JSON.parse(content.toString()) as SessionRecord & { version: number };
    if (!record || record.version !== 1 || key?.toString() !== record.sessionId
        || !sessionIdFormat.test(record.sessionId) || typeof record.epoch !== "string"
        || !/^[1-9]\d{0,18}$/.test(record.epoch) || BigInt(record.epoch) > 9223372036854775807n) {
        throw new Error("Invalid Kafka Session record identity");
    }
    if (record.kind === "fence") return record;
    if (record.kind === "work_parked") {
        if (!sessionIdFormat.test(record.leaseId) || (record.wakeAt !== undefined &&
            (!Number.isSafeInteger(record.wakeAt) || record.wakeAt < 0 || record.wakeAt > 8.64e15))) {
            throw new Error("Invalid Session handoff");
        }
        return record;
    }
    if (record.kind === "tool_group") {
        const { parts } = record;
        if (!Array.isArray(parts) || parts.length < 2 || parts.length > maxToolGroup)
            throw new Error("Invalid Kafka tool group length");
        const ids = new Set<number>();
        for (const [i, part] of parts.entries()) {
            const id = executionTaskId(part?.writes);
            if (id === undefined || ids.has(id) || "kind" in part || "sessionId" in part || "epoch" in part
                || !Number.isSafeInteger(part.seq) || part.seq < 1 || !Number.isSafeInteger(part.nextId) || part.nextId <= id
                || (i > 0 && (part.seq !== parts[i - 1].seq + 1 || part.nextId < parts[i - 1].nextId)))
                throw new Error("Invalid Kafka tool group member");
            ids.add(id);
        }
        return record;
    }
    if (record.kind !== "commit" || !Number.isSafeInteger(record.seq) || record.seq < 1
        || !Number.isSafeInteger(record.nextId) || record.nextId < 2
        || !Array.isArray(record.writes) || record.writes.some((write) => !write || !writeKinds.has(write.type))) {
        throw new Error("Invalid Kafka native commit");
    }
    return record;
}
