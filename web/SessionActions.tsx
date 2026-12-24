import { useEffect, useRef, useState } from "react";
import { createPortal } from "react-dom";
import { Archive, ArchiveRestore, ChartPie, Download, PenLine, Pin, PinOff, Trash2 } from "lucide-react";
import { api, explain, Refusal } from "./feed.ts";
import type { Session } from "./model.ts";
import { Dialog } from "./Chat.tsx";

export type Selection = { id: string; anchor?: DOMRect };
type Mode = "menu" | "rename" | "delete" | "usage";
type Props = {
    selection: Selection;
    session: Session;
    path: string;
    close: () => void;
    refresh: () => Promise<void>;
    retired: (ids: string[]) => void;
};

export function SessionActions({ session, selection, path, close, refresh, retired }: Props) {
    const [mode, show] = useState<Mode>(selection.anchor ? "menu" : "usage");
    const menu = useRef<HTMLDivElement>(null);
    const [title, setTitle] = useState(session.title);
    const [error, fail] = useState("");
    const [busy, wait] = useState(false);
    const [revision, setRevision] = useState<string>();
    const [requestKey] = useState(crypto.randomUUID());
    const pinned = session.sidebar === "pinned", archived = session.sidebar === "archived";
    const [scope, setScope] = useState<{ ids: string[]; active: boolean }>();
    const {ids, active} = scope ?? {ids: [], active: false};
    useEffect(() => {
        if (mode !== "menu") return;
        menu.current?.querySelector("button")?.focus();
        const outside = (e: Event) => { if (!menu.current?.contains(e.target as Node)) close(); };
        const key = (e: KeyboardEvent) => { if (e.key === "Escape") close(); };
        document.addEventListener("pointerdown", outside);
        document.addEventListener("keydown", key);
        window.addEventListener("resize", close);
        return () => {
            document.removeEventListener("pointerdown", outside);
            document.removeEventListener("keydown", key);
            window.removeEventListener("resize", close);
        };
    }, [mode, close]);
    useEffect(() => {
        if (mode !== "delete") return;
        const controller = new AbortController();
        setRevision(undefined);
        void Promise.all([
            api<{revision: string | null}>(path + "/progress", undefined, controller.signal),
            api<{ids: string[]; active: boolean}>(path + "/subtree", undefined, controller.signal),
        ]).then(([r, subtree]) => {
            if (controller.signal.aborted) return;
            setScope(subtree);
            if (r.revision) setRevision(r.revision);
            else fail("会话正在同步，请稍后再试");
        })
            .catch(e => { if (!controller.signal.aborted) fail(explain(e)); });
        return () => controller.abort();
    }, [mode, path]);

    async function update(change: object) {
        wait(true);
        try {
            await api(path + "/display", change);
            await refresh();
            close();
        } catch (e) { fail(explain(e)); }
        finally { wait(false); }
    }
    async function remove() {
        wait(true);
        fail("");
        try {
            const receipt = await api<{state: string}>(path + "/delete", { revision, requestKey });
            if (receipt.state === "pending") {
                for (let i = 0; i < 12; i++) {
                    await new Promise(r => setTimeout(r, Math.min(2000, 180 * 2 ** i)));
                    try {
                        const state = await api<{revision?: string}>(path + "/progress");
                        if (state.revision || i === 11) throw new Refusal(409);
                    } catch (e) {
                        if (e instanceof Refusal && e.code === 404) break;
                        throw e;
                    }
                }
            }
            retired(ids);
            close();
            await refresh();
        } catch (e) {
            fail(e instanceof Refusal && e.code === 409 ? "会话状态已变化或仍有待处理的消息，请刷新后重试。" : explain(e));
        } finally { wait(false); }
    }
    if (mode === "menu") {
        const anchor = selection.anchor!;
        return createPortal(
            <div className="session-menu" ref={menu} aria-label="会话操作"
                style={{ left: Math.min(anchor.left, innerWidth - 200), top: Math.max(8, Math.min(anchor.bottom, innerHeight - 286)) }}>
                <button onClick={() => show("rename")}><PenLine/>重命名</button>
                {!session.parentSessionId && <>
                    {!archived && <button disabled={busy} onClick={() => void update({sidebar: pinned ? "normal" : "pinned"})}>
                        {pinned ? <PinOff/> : <Pin/>}{pinned ? "取消置顶" : "置顶"}
                    </button>}
                    <button disabled={busy} onClick={() => void update({sidebar: archived ? "normal" : "archived"})}>
                        {archived ? <ArchiveRestore/> : <Archive/>}{archived ? "取消归档" : "归档"}
                    </button>
                </>}
                <button onClick={() => show("usage")}><ChartPie/>上下文与用量</button>
                <a href={"/v1/" + path + "/export"} download onClick={close}><Download/>导出 Markdown</a>
                <hr/>
                <button className="danger-text" onClick={() => show("delete")}><Trash2/>删除会话</button>
                {error && <span role="alert">{error}</span>}
            </div>, document.body,
        );
    }
    if (mode === "usage") return <Usage path={path} session={session} close={close} refresh={refresh}/>;
    if (mode === "rename") return <Dialog title="重命名会话" close={close}>
        <form onSubmit={e => { e.preventDefault(); void update({ title }); }}>
            <input aria-label="会话名称" autoFocus onFocus={e => e.currentTarget.select()} value={title}
                onChange={e => setTitle(e.target.value)} placeholder="留空恢复默认名称" maxLength={96}/>
            <p className="muted tiny">{session.parentSessionId ? "只更改显示名称，Agent 地址保持不变。" : "留空可恢复默认名称。"}</p>
            {error && <p role="alert">{error}</p>}
            <div className="row"><button type="button" className="secondary" onClick={close}>取消</button>
            <button className="primary" disabled={busy}>保存</button></div>
        </form>
    </Dialog>;
    return <Dialog title="删除会话？" close={close}>
        {!scope ? <p>正在检查子会话…</p> : <p className="delete-label">「{session.title || "未命名会话"}」{ids.length > 1 && "及其 " + (ids.length - 1) + " 个子会话"}的历史和定时计划将被删除，无法撤销。独立分支和工作区文件会保留。</p>}
        {active && <p className="muted">请等会话和子会话全部空闲后再删除。</p>}
        {error && <p role="alert">{error}</p>}
        <div className="row"><button className="secondary" onClick={close}>取消</button>
        <button className="primary remove-session" disabled={busy || active || !revision} onClick={() => void remove()}>
            {busy ? "正在删除…" : "确认删除"}
        </button></div>
    </Dialog>;
}

type Summary = {
    context: number; limit: number | null; modelId: string; revision?: string;
    usage: { input: number; output: number; cacheRead: number; cacheWrite: number; measured: number; missing: number; total: number };
    compacting: boolean; busy: boolean; lastCompact?: string; compactResult?: "completed" | "unchanged" | "failed";
};

function Usage({ path, session, close, refresh }: Pick<Props,"path" | "session" | "close" | "refresh">) {
    const [data, set] = useState<Summary>();
    const [error, fail] = useState("");
    const [tick, read] = useState(0);
    const [request, setRequest] = useState<{ previous?: string }>();
    const retry = useRef<{revision: string; requestKey: string} | undefined>(undefined);
    const [waiting, wait] = useState(false);
    const usage = data?.usage;
    const percent = data?.limit ? Math.round(data.context / data.limit * 100) : undefined;
    useEffect(() => {
        const ctrl = new AbortController();
        api<Summary>(path + "/usage", undefined, ctrl.signal).then(result => {
            set(result);
            fail("");
        }).catch(e => { if (!ctrl.signal.aborted) fail(explain(e)); });
        return () => ctrl.abort();
    }, [path, tick, session.state]);
    useEffect(() => {
        if (!data?.compacting) return;
        const ctrl = new AbortController();
        let timer: number;
        async function check() {
            try {
                const progress = await api<{compacting: boolean}>(path + "/progress", undefined, ctrl.signal);
                if (!progress.compacting) { read(n => n + 1); return; }
                timer = window.setTimeout(check, 4000);
            } catch (e) { if (!ctrl.signal.aborted) fail(explain(e)); }
        }
        timer = window.setTimeout(check, 4000);
        return () => { ctrl.abort(); clearTimeout(timer); };
    }, [data, path]);
    async function compact() {
        if (!data?.revision) return;
        if (retry.current?.revision !== data.revision)
            retry.current = { revision: data.revision, requestKey: crypto.randomUUID() };
        wait(true);
        try {
            await api(path + "/compact", retry.current);
            retry.current = undefined;
            setRequest({ previous: data.lastCompact });
            read(n => n + 1);
            await refresh();
        } catch (e) { fail(explain(e)); }
        finally { wait(false); }
    }
    return <Dialog title="上下文与用量" close={close}>
        {error && <p role="alert">{error}</p>}
        {data && usage ? <div className="usage">
            <div className="usage-title"><strong>{data.modelId}</strong><span>{percent !== undefined && percent + "%"}</span></div>
            {data.limit && <progress value={data.context} max={data.limit}/>}
            <div className="tiny">上下文估计 {data.context.toLocaleString()}{data.limit ? " / " + data.limit.toLocaleString() : ""} tokens</div>
            <dl>{[["输入", usage.input], ["输出", usage.output], ["缓存读取", usage.cacheRead], ["缓存写入", usage.cacheWrite],
                ["合计", usage.total]].map(([label, n]) => <div key={label}><dt>{label}</dt><dd>{usage.measured ? n.toLocaleString() : "—"}</dd></div>)}</dl>
            <div className="tiny">统计可见历史中有用量记录的模型回答，含继承历史。{usage.missing > 0 && usage.missing + " 条未报告。"}不用于计费。</div>
            <hr/>
            <p>压缩较早的上下文，保留最近的消息。网页历史不会删除。</p>
            {request && !data.compacting && data.lastCompact !== request.previous &&
                <p role="status">{{completed:"压缩完成",unchanged:"上下文较短，无需压缩。",failed:"压缩未完成，请重试。"}[data.compactResult ?? "failed"]}</p>}
            {data.busy && !data.compacting && <p className="muted tiny">会话空闲且未暂停时可以压缩。</p>}
            <button className="primary" onClick={() => void compact()} disabled={waiting || data.busy || !data.revision}>
                {data.compacting || waiting ? "正在压缩…" : "压缩上下文"}
            </button>
        </div> : !error && <p className="muted">读取中…</p>}
    </Dialog>;
}
