import type { LogPosition } from "./session-log.ts";

type Advance = (delayMs: number) => void;
type Read = (partitions: number[]) => Promise<Map<number, bigint>>;

/** One Worker-local check for stalled views. Only a fresh renewal can authorize a refresh. */
export function projectionWaits(read: Read, onError?: (error: unknown) => void) {
    const pending = new Map<Advance, LogPosition>();
    let timer: NodeJS.Timeout | undefined;
    let checking: Promise<void> | undefined;
    let closed = false;

    function cancel(advance: Advance) {
        if (pending.delete(advance) && !pending.size) {
            clearInterval(timer);
            timer = undefined;
        }
    }

    async function check() {
        const snapshot = [...pending];
        const offsets = await read([...new Set(snapshot.map(([, p]) => p.partition))]);
        let ready = 0;
        for (const [advance, p] of snapshot) {
            if (pending.get(advance) !== p || (offsets.get(p.partition) ?? 0n) <= p.offset) continue;
            cancel(advance);
            // Spread the snapshot reads that follow successful renewal.
            advance(Math.floor(ready++ / 8) * 25);
        }
    }

    return {
        wait(advance: Advance, position: LogPosition) {
            if (closed) return;
            pending.set(advance, position);
            timer ??= setInterval(() => {
                checking ??= check().catch(e => onError?.(e)).finally(() => { checking = undefined; });
            }, 1000);
        },
        cancel,
        close() {
            closed = true;
            clearInterval(timer);
            pending.clear();
            return checking;
        },
    };
}
