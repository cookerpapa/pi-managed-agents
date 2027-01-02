// Keep the immutable invocation until even a delayed copy is expired. A collect
// frame reserves its ID without granting permission to start an action.
export function replayWindow(windowMs = 60_000) {
    let now = 0;
    let sweep = 0;
    const spent = new Map<string, number>();
    return (id: string, deadline?: number | null, task?: string) => {
        now = Math.max(now, Date.now());
        if (now >= sweep) {
            sweep = now + 1000;
            for (const [key, until] of spent) {
                if (until > now) break;
                spent.delete(key);
            }
        }
        if (spent.has(id) || (task && spent.has(task))) return "unconfirmed";
        if (deadline !== undefined && (!deadline || deadline <= now || deadline > now + windowMs)) return "expired";
        spent.set(id, now + windowMs);
        if (task) spent.set(task, now + windowMs);
    };
}
