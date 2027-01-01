import { useCallback, useEffect, useMemo, useRef, useState } from "react";
import { createRoot } from "react-dom/client";
import { lookup, sessionTree, type Directory, type Branches, type SessionTree } from "./agents.ts";
import { Archive, ChevronRight, CornerDownRight, Ellipsis, LogOut, PanelLeftClose, Plus, Search, UserRound, X } from "lucide-react";
import { api, explain, Refusal } from "./feed.ts";
import type { Account, Session, Space, Workspace } from "./model.ts";
import { Logo } from "./Thread.tsx";
import { Chat } from "./Chat.tsx";
import { Drafts, clearDrafts } from "./drafts.ts";
import { SessionActions, type Selection } from "./SessionActions.tsx";
import { SearchResults } from "./SearchResults.tsx";
import "./style.css";
import "./library.css";

const openRegistration = document.querySelector<HTMLMetaElement>("meta[name=registration]")?.content === "true";

function Login({ signedIn }: { signedIn: (account: Account) => void }) {
    const [register, toggle] = useState(false);
    const [error, fail] = useState("");
    const [busy, wait] = useState(false);
    return (
        <div className="login">
            <form
                onSubmit={async (e) => {
                    e.preventDefault();
                    if (busy) return;
                    const values = Object.fromEntries(new FormData(e.currentTarget));
                    wait(true);
                    fail("");
                    try {
                        if (register) await api("auth/register", values);
                        await api("auth/login", values);
                        signedIn(await api("me"));
                    } catch (error) {
                        fail(
                            error instanceof Refusal && error.code === 401
                                ? "用户名或密码错误"
                                : register && error instanceof Refusal && error.code === 400
                                  ? "无法注册，请检查用户名和密码"
                                  : explain(error),
                        );
                    } finally {
                        wait(false);
                    }
                }}
            >
                <div className="row brand">
                    <Logo />
                    <span className="mark">Pi Managed Agents</span>
                </div>
                <h1>{register ? "创建账号" : "登录"}</h1>
                <label>
                    用户名
                    <input
                        autoComplete="username"
                        name="username"
                        required
                        pattern="[a-zA-Z0-9_]{3,30}"
                        title="3 至 30 位英文字母、数字或下划线"
                        autoFocus
                    />
                </label>
                <label>
                    密码
                    <input
                        type="password"
                        autoComplete={register ? "new-password" : "current-password"}
                        name="password"
                        minLength={12}
                        maxLength={128}
                        required
                    />
                </label>
                {register && <div className="tiny">用户名支持 3–30 位字母、数字或下划线。密码至少 12 位。</div>}
                {error && (
                    <div className="error" role="alert">
                        {error}
                    </div>
                )}
                <button className="primary" disabled={busy}>
                    {busy ? "请稍候…" : register ? "注册并登录" : "登录"}
                </button>
                {openRegistration && (
                    <button
                        type="button"
                        className="link"
                        disabled={busy}
                        onClick={() => {
                            toggle(!register);
                            fail("");
                        }}
                    >
                        {register ? "使用已有账号登录" : "创建账号"}
                    </button>
                )}
            </form>
        </div>
    );
}

export function label(s: Session) {
    return s.title || "会话 " + s.sessionId.slice(0, 6);
}

type Item = { session: Session; depth: number; branch: boolean; pager?: boolean };
function groups(tree: SessionTree, search: string, expanded: Branches, next: Directory["next"], archived: boolean) {
    const { roots, children, addresses } = tree;
    if (search) {
        const matches = roots.filter((s) =>
            [label(s), addresses.get(s.sessionId)].some((value) =>
                value?.toLowerCase().includes(search.toLowerCase()),
            ),
        );
        const items: Item[] = matches.map((session) => ({ session, depth: 0, branch: false }));
        return items.length ? [["搜索结果", items] as const] : [];
    }
    const now = new Date();
    const today = now.setHours(0, 0, 0, 0);
    const yesterday = now.setDate(now.getDate() - 1);
    const buckets = new Map<string, Item[]>();
    function append(session: Session, list: Item[], depth: number) {
        const id = session.sessionId;
        list.push({ session, depth, branch: session.hasChildren });
        const cursors = expanded.get(id);
        if (!cursors) return;
        for (const child of children.get(id) ?? []) append(child, list, depth + 1);
        if (cursors.length > 1 || next[id]) list.push({ session, depth: depth + 1, branch: false, pager: true });
    }
    for (const root of roots) {
        if ((root.sidebar === "archived") !== archived) continue;
        const time = root.lastActiveAt ? Date.parse(root.lastActiveAt) : 0;
        const key = archived ? "已归档" : root.sidebar === "pinned" ? "置顶" :
            time >= today ? "今天" : time >= yesterday ? "昨天" : time ? "更早" : "其他会话";
        const list = buckets.get(key) ?? [];
        append(root, list, 0);
        buckets.set(key, list);
    }
    return Array.from(buckets).sort(([a],[b]) => Number(b === "置顶") - Number(a === "置顶"));
}

const spaceName = (space: Space) => (space.personal ? "个人空间" : space.name);
function go(space: Space, session = "") {
    window.location.hash = "/" + space.tenantId + "/" + session;
}

function Client({
    user,
    space,
    selected,
    logout,
}: {
    user: Account;
    space: Space;
    selected: string;
    logout: () => void;
}) {
    const [data, set] = useState<{
        sessions: Session[]; workspaces: Workspace[]; focus: string; next: Directory["next"]; expanded: Branches;
    }>();
    const requested = useRef<Branches>(new Map());
    const [error, fail] = useState("");
    const [query, search] = useState("");
    const [collapsed, collapse] = useState(false);
    const [drawer, show] = useState(false);
    const input = useRef<HTMLInputElement>(null);
    const [drafts] = useState(() => new Drafts(user.userId, space.tenantId));
    const [menu, select] = useState<Selection>();
    const close = useCallback(() => select(undefined), []);
    const [archive, showArchive] = useState(false);
    const [jump, target] = useState<{ sessionId: string; position: number }>();
    useEffect(() => {
        window.addEventListener("pagehide", drafts.flush);
        const signedOut = () => { drafts.close(); clearDrafts(user.userId); };
        window.addEventListener("signed-out", signedOut);
        return () => {
            window.removeEventListener("pagehide", drafts.flush);
            window.removeEventListener("signed-out", signedOut);
            drafts.close();
        };
    }, [drafts, user.userId]);
    const current = useRef<{ controller: AbortController; full: boolean } | undefined>(undefined);
    const base = "tenants/" + space.tenantId + "/";
    const read = useCallback(async (full: boolean) => {
        full ||= !!current.current?.full;
        current.current?.controller.abort();
        const controller = new AbortController();
        const { signal } = controller;
        current.current = { controller, full };
        const expanded = requested.current;
        const branches = [...expanded].map(([id, cursors]) => ({ id, after: cursors.at(-1) }));
        const saved = full ? drafts.saved() : [];
        try {
            const [page, workspaces, retained] = await Promise.all([
                api<Directory>(base + "directory", { roots: full, focus: selected || undefined, branches: branches.slice(0,128) }, signal),
                full && api<Workspace[]>(base + "workspaces", undefined, signal),
                lookup(base, saved, signal),
            ]);
            for (let i=128; i<branches.length; i+=128) {
                const part = await api<Directory>(base + "directory", {branches: branches.slice(i,i+128)}, signal);
                page.members.push(...part.members);
                Object.assign(page.next,part.next);
            }
            if (signal.aborted) return;
            for (const id of saved) if (!retained.has(id)) drafts.delete(id);
            set(old => {
                const members = new Map(page.members.map(s => [s.sessionId,s]));
                if (!full) for (const s of old?.sessions ?? [])
                    if (!s.parentSessionId && !members.has(s.sessionId)) members.set(s.sessionId,s);
                const sessions = [...members.values()];
                sessions.sort((a,b) => a.parentSessionId && b.parentSessionId
                    ? (a.agentName ?? "").localeCompare(b.agentName ?? "")
                    : Number(!!a.parentSessionId)-Number(!!b.parentSessionId) ||
                        (b.lastActiveAt ?? "").localeCompare(a.lastActiveAt ?? "") || a.sessionId.localeCompare(b.sessionId));
                return { sessions, workspaces: workspaces || old!.workspaces, focus: selected, next: page.next, expanded };
            });
            fail("");
        } catch (err) {
            if (signal.aborted) return;
            if (!full) throw err;
            if (err instanceof Refusal && err.code === 404) {
                set(undefined);
                fail("当前空间不可用，请切换空间或重新登录");
            } else fail(explain(err));
        } finally {
            if (!signal.aborted) current.current = undefined;
        }
    }, [base, drafts, selected]);
    const reload = useCallback(() => read(true), [read]);
    const family = useCallback(() => read(false), [read]);
    const unavailable = useCallback(() => {
        go(space);
        void reload();
    }, [space, reload]);
    const open = useCallback(
        (id = "", position?: number) => {
            show(false);
            search("");
            target(position ? { sessionId: id, position } : undefined);
            if (!id) showArchive(false);
            go(space, id);
        },
        [space],
    );
    useEffect(() => {
        void reload();
        window.addEventListener("focus", reload);
        return () => {
            current.current?.controller.abort();
            window.removeEventListener("focus", reload);
        };
    }, [reload]);
    useEffect(() => {
        function key(e: KeyboardEvent) {
            if (document.querySelector("dialog[open]") || e.isComposing) return;
            if (e.key === "Escape" && drawer) show(false);
            if (!e.ctrlKey && !e.metaKey) return;
            if (e.key.toLowerCase() === "k") {
                e.preventDefault();
                collapse(false);
                show(matchMedia("(max-width:780px)").matches);
                requestAnimationFrame(() => input.current?.focus());
            } else if (e.key.toLowerCase() === "n" && e.altKey) {
                e.preventDefault();
                open();
            }
        }
        window.addEventListener("keydown", key);
        return () => window.removeEventListener("keydown", key);
    }, [open, drawer]);
    const tree = useMemo(() => sessionTree(data?.sessions ?? []), [data?.sessions]);
    const session = tree.nodes.get(selected);
    const expanded = data?.expanded ?? new Map<string,string[]>();
    function browse(next: Branches) {
        requested.current = next;
        void family().catch(e => fail(explain(e)));
    }
    function turnPage(id: string, direction: "toggle" | "next" | "back") {
        const next = new Map(requested.current);
        const stack = next.get(id);
        if (!stack) next.set(id, [""]);
        else {
            for (const child of next.keys()) {
                let node = tree.nodes.get(child);
                while (node?.parentSessionId && node.parentSessionId !== id) node = tree.nodes.get(node.parentSessionId);
                if (node?.parentSessionId === id) next.delete(child);
            }
            if (direction === "toggle") next.delete(id);
            if (direction === "next" && data?.next[id]) next.set(id, stack.concat(data.next[id]));
            if (direction === "back" && stack.length > 1) next.set(id, stack.slice(0,-1));
        }
        browse(next);
    }
    const reveal = session?.sessionId;
    useEffect(() => {
        if (!reveal) return;
        const next = new Map(requested.current);
        for (let s: Session | undefined = session; s?.parentSessionId; s = tree.nodes.get(s.parentSessionId)) {
            if (!next.has(s.parentSessionId)) next.set(s.parentSessionId, [""]);
        }
        if (next.size !== requested.current.size) browse(next);
    }, [reveal]);
    const choice = menu && tree.nodes.get(menu.id);
    const sections = groups(tree, query.trim(), expanded, data?.next ?? {}, archive);
    const archives = tree.roots.filter(r => r.sidebar === "archived").length;
    return (
        <div className={"shell" + (collapsed ? " collapsed" : "") + (drawer ? " drawer" : "")}>
            <button id="shade" aria-label="关闭菜单" onClick={() => show(false)} />
            <aside>
                <div className="row brand">
                    <Logo />
                    <span className="mark">Pi Managed Agents</span>
                    <span className="fill" />
                    <button
                        className="icon"
                        title="收起侧栏"
                        onClick={() => {
                            if (!drawer) collapse(true);
                            show(false);
                        }}
                    >
                        <PanelLeftClose />
                    </button>
                </div>
                <button className="new" onClick={() => open()}>
                    <Plus />
                    新会话
                    <span className="fill" />
                    <kbd>Ctrl Alt N</kbd>
                </button>
                <div className="row search">
                    <Search />
                    <input
                        ref={input}
                        aria-label="搜索会话"
                        placeholder="搜索会话和消息"
                        maxLength={128}
                        value={query}
                        onChange={(e) => search(e.target.value)}
                    />
                    {query ? (
                        <button title="清除搜索" onClick={() => search("")}>
                            <X />
                        </button>
                    ) : (
                        <kbd>Ctrl K</kbd>
                    )}
                </div>
                <nav aria-label="会话列表">
                    {sections.map(([title, items]) => (
                        <section key={title}>
                            <h2>{title}</h2>
                            {items.map(({ session: s, depth, branch, pager }) => {
                                const id = s.sessionId;
                                const path = tree.addresses.get(id);
                                if (pager) return <div key={id + "-page"} className="child-pages"
                                    style={{paddingLeft: Math.min(depth,6)*16}}>
                                    {(expanded.get(id)?.length ?? 0)>1 && <button onClick={() => turnPage(id,"back")}>上一页</button>}
                                    {data?.next[id] && <button onClick={() => turnPage(id,"next")}>下一页</button>}
                                </div>;
                                const sub = !!s.parentSessionId;
                                const status = s.state || (s.paused ? "paused" : "idle");
                                const stateLabel = {
                                    running: "正在运行",
                                    queued: "排队中",
                                    sleeping: "等待中",
                                    idle: "空闲",
                                    paused: "已停止",
                                }[status];
                                const title = sub && path ? (s.renamed ? label(s) + " · " + path : path) : label(s);
                                return (
                                    <div
                                        key={id}
                                        className="tree-row"
                                        style={{ paddingLeft: Math.min(depth, 6) * 16 }}
                                    >
                                        {branch && (
                                            <button
                                                className="fold-agent"
                                                aria-expanded={expanded.has(id)}
                                                aria-label={(expanded.has(id) ? "收起 " : "展开 ") + title}
                                                onClick={() => turnPage(id,"toggle")}
                                            >
                                                <ChevronRight />
                                            </button>
                                        )}
                                        <button
                                            title={title}
                                            className={
                                                "sess" +
                                                (sub ? " child" : "") +
                                                (selected === id ? " active" : "")
                                            }
                                            aria-current={selected === id ? "page" : undefined}
                                            onClick={() => open(id)}
                                        >
                                            {sub && !branch && <CornerDownRight />}
                                            {!sub && s.personal && <UserRound aria-label="个人助手" />}
                                            <span>{query.trim() && sub ? title : label(s)}</span>
                                            {(sub || branch || status !== "idle") && (
                                                <i
                                                    className={"dot state-" + status}
                                                    role="img"
                                                    title={stateLabel}
                                                    aria-label={stateLabel}
                                                />
                                            )}
                                        </button>
                                        <button className="session-more" title="会话操作" aria-label={"管理会话 " + title}
                                            aria-expanded={menu?.id === id}
                                            onClick={e => select({ id, anchor: e.currentTarget.getBoundingClientRect() })}>
                                            <Ellipsis/>
                                        </button>
                                    </div>
                                );
                            })}
                        </section>
                    ))}
                    {query.trim() && <SearchResults key={query.trim()} tree={tree} base={base} query={query.trim()} jump={open}/>}
                    {!sections.length && !query.trim() && (
                        <div className="nav-empty">
                            {archive ? "暂无归档会话" : data ? "还没有会话" : "正在加载…"}
                        </div>
                    )}
                </nav>
                {(archives > 0 || archive) && <button className="archive-filter" onClick={() => {
                    search(""); showArchive(!archive);
                }}><Archive/>{archive ? "返回会话列表" : "已归档 · " + archives}</button>}
                <div className="row profile">
                    <span className="avatar">{user.username[0].toUpperCase()}</span>
                    <div className="fill">
                        <strong>{user.username}</strong>
                        {user.spaces.length === 1 ? (
                            <div className="tiny">{spaceName(space)}</div>
                        ) : (
                            <select
                                className="tiny"
                                aria-label="切换空间"
                                value={space.tenantId}
                                onChange={(e) => go(user.spaces[e.currentTarget.selectedIndex])}
                            >
                                {user.spaces.map((s) => (
                                    <option value={s.tenantId} key={s.tenantId}>
                                        {spaceName(s)}
                                    </option>
                                ))}
                            </select>
                        )}
                    </div>
                    <button className="icon" title="退出登录" onClick={() => { drafts.flush(); logout(); }}>
                        <LogOut />
                    </button>
                </div>
            </aside>
            <main>
                {error && (
                    <button className="error" onClick={reload}>
                        {error} · 重试
                    </button>
                )}
                {!data ? (
                    <p className="empty muted">{error ? " " : "正在连接…"}</p>
                ) : selected && !session && data.focus !== selected ? (
                    <p className="empty muted">正在打开会话…</p>
                ) : selected && !session ? (
                    <div className="empty">
                        <p>会话不可用</p>
                        <button className="link" onClick={unavailable}>
                            返回新会话
                        </button>
                    </div>
                ) : (
                    <Chat
                        key={selected}
                        base={base}
                        session={session}
                        title={session ? label(session) : "新会话"}
                        workspaces={data.workspaces}
                        tree={tree}
                        family={family}
                        filesEnabled={user.workspaceFiles}
                        mcpEnabled={user.mcpEnabled}
                        deviceUrl={user.devicesEnabled ? user.deviceUrl : undefined}
                        models={user.models}
                        drafts={drafts}
                        target={jump?.sessionId === selected ? jump : undefined}
                        inspect={() => select({ id: selected })}
                        reload={reload}
                        open={open}
                        unavailable={unavailable}
                        sidebar={() => {
                            collapse(false);
                            show(matchMedia("(max-width:780px)").matches);
                        }}
                    />
                )}
            </main>
            {choice && menu && <SessionActions key={menu.id} selection={menu} session={choice}
                path={base + "sessions/" + menu.id} close={close} refresh={reload}
                retired={ids => {
                    for (const id of ids) drafts.delete(id);
                    const [, tenant, id] = location.hash.split("/");
                    if (tenant === space.tenantId && ids.includes(id)) go(space);
                }}/>}
        </div>
    );
}

function App() {
    const [user, set] = useState<Account | null>();
    const [route, routeTo] = useState(location.hash);
    const [error, fail] = useState("");
    useEffect(() => {
        function signedOut() {
            set(null);
            location.hash = "";
        }
        function navigate() {
            routeTo(location.hash);
        }
        window.addEventListener("signed-out", signedOut);
        window.addEventListener("hashchange", navigate);
        api<Account>("me")
            .then(set)
            .catch((err) => {
                if (!(err instanceof Refusal && err.code === 401)) fail(explain(err));
            });
        return () => {
            window.removeEventListener("signed-out", signedOut);
            window.removeEventListener("hashchange", navigate);
        };
    }, []);
    async function logout() {
        try {
            await api("auth/logout", {});
            if (user) clearDrafts(user.userId);
            location.hash = "";
            set(null);
        } catch {
            fail("无法退出，请检查网络后重试");
        }
    }
    if (error)
        return (
            <div className="empty">
                {error}{" "}
                <button className="link" onClick={() => location.reload()}>
                    重新加载
                </button>
            </div>
        );
    if (user === undefined)
        return (
            <div className="empty">
                <Logo />
            </div>
        );
    if (!user) return <Login signedIn={set} />;
    const [, tenant, selected] = route.split("/");
    const space = user.spaces.find((s) => s.tenantId === tenant);
    if (!user.spaces.length)
        return (
            <div className="empty">
                没有可用的空间 <button onClick={logout}>退出登录</button>
            </div>
        );
    return (
        <Client
            key={user.userId + (space ?? user.spaces[0]).tenantId}
            user={user}
            space={space ?? user.spaces[0]}
            selected={(space && selected) || ""}
            logout={logout}
        />
    );
}

createRoot(document.getElementById("app")!).render(<App />);
