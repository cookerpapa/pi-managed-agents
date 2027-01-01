import type { Draft } from "./Chat.tsx";

const prefix = (user: string) => "pma:draft:" + user + ":";

export function clearDrafts(user: string) {
    try {
        for (const key of Object.keys(localStorage)) if (key.startsWith(prefix(user))) localStorage.removeItem(key);
    } catch { /* Storage may be blocked by the browser. */ }
}

export class Drafts {
    private readonly key: string;
    private readonly drafts = new Map<string, Draft>();
    private readonly timers = new Map<string, number>();
    private disposed = false;

    constructor(user: string, tenant: string) {
        this.key = prefix(user) + tenant + ":";
    }

    get(id: string): Draft | undefined {
        const existing = this.drafts.get(id);
        if (existing) return existing;
        try {
            const value = JSON.parse(localStorage.getItem(this.key + id) ?? "null");
            if (typeof value?.text !== "string" || !["followUp", "steer"].includes(value.mode)) return;
            const { text, mode, retry } = value;
            const destination = !id && typeof value.workspace?.workspaceId === "string" && typeof value.workspace.cwd === "string"
                ? { workspaceId: value.workspace.workspaceId, cwd: value.workspace.cwd } : undefined;
            const personal = !id && value.personal === true;
            const d: Draft = { text, mode, workspace: destination, personal };
            if (typeof retry?.requestKey === "string" && typeof retry.sessionId === "string" &&
                (!id || retry.sessionId === id) && (personal ? retry.personal === true :
                    typeof retry.cwd === "string" && typeof retry.workspaceId === "string")) {
                d.retry = { sessionId: retry.sessionId, requestKey: retry.requestKey, content: text, mode,
                    ...(personal ? { personal } : { workspaceId: retry.workspaceId, cwd: retry.cwd }) };
            }
            this.drafts.set(id, d);
            return d;
        } catch { return; }
    }

    set(id: string, draft: Draft) {
        if (this.disposed || draft === this.drafts.get(id)) return;
        const previous = this.drafts.get(id);
        this.drafts.set(id, draft);
        if (!previous && !draft.text && !draft.retry) return;
        clearTimeout(this.timers.get(id));
        if (draft.retry || !draft.text) this.save(id);
        else this.timers.set(id, window.setTimeout(() => this.save(id), 300));
    }

    private save(id: string) {
        clearTimeout(this.timers.get(id));
        this.timers.delete(id);
        const d = this.drafts.get(id);
        const key = this.key + id;
        try {
            if (!d?.text) return localStorage.removeItem(key);
            const attempt = !d.attachments && d.retry;
            const retry = attempt && { sessionId: attempt.sessionId, requestKey: attempt.requestKey,
                workspaceId: attempt.workspaceId, cwd: attempt.cwd, personal: attempt.personal };
            localStorage.setItem(key, JSON.stringify({ text: d.text, mode: d.mode, personal: d.personal, workspace: d.workspace, retry: retry || undefined }));
        } catch { /* The in-memory draft stays usable. */ }
    }

    delete(id: string) {
        this.drafts.delete(id);
        this.save(id);
    }

    saved() {
        return [...this.drafts.keys()].filter(id => id && this.drafts.get(id)?.text);
    }

    flush = () => {
        for (const id of this.timers.keys()) this.save(id);
    };

    close() {
        this.flush();
        this.disposed = true;
    }
}
