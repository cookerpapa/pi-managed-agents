import { useCallback, useEffect, useMemo, useRef, useState } from "react";
import { createRoot } from "react-dom/client";
import { replaceFamily, sessionTree, type SessionTree } from "./agents.ts";
import { Archive, ChevronRight, CornerDownRight, Ellipsis, LogOut, PanelLeftClose, Plus, Search, X } from "lucide-react";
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

type Item = { session: Session; depth: number; branch: boolean };
function groups(tree: SessionTree, search: string, folded: Set<string>, archived: boolean) {
    const { roots, children, nodes, addresses } = tree;
    if (search) {
        const matches = [...nodes.values()].filter((s) =>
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
        const members = children.get(session.sessionId);
        list.push({ session, depth, branch: !!members });
        if (members && !folded.has(session.sessionId))
            for (const child of members) append(child, list, depth + 1);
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
    const [data, set] = useState<{ sessions: Session[]; workspaces: Workspace[] }>();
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
    const current = useRef<AbortController | null>(null);
    const base = "tenants/" + space.tenantId + "/";
    const reload = useCallback(async () => {
        current.current?.abort();
        const task = new AbortController();
        current.current = task;
        try {
            const [sessions, workspaces] = await Promise.all([
                api<Session[]>(base + "sessions", undefined, task.signal),
                api<Workspace[]>(base + "workspaces", undefined, task.signal),
            ]);
            if (!task.signal.aborted) {
                drafts.prune(new Set(sessions.map(session => session.sessionId)));
                set({ sessions, workspaces });
                fail("");
            }
        } catch (err) {
            if (task.signal.aborted) return;
            if (err instanceof Refusal && err.code === 404) {
                set(undefined);
                fail("当前空间不可用，请切换空间或重新登录");
            } else fail(explain(err));
        }
    }, [base, drafts]);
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
            current.current?.abort();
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
    const [folded, fold] = useState(new Set<string>());
    const family = useCallback((members: Session[]) => {
        set((old) => old && { ...old, sessions: replaceFamily(old.sessions, members) });
    }, []);
    const reveal = session?.sessionId;
    useEffect(() => {
        if (!reveal) return;
        fold((old) => {
            const next = new Set(old);
            for (
                let s: Session | undefined = session;
                s?.parentSessionId;
                s = tree.nodes.get(s.parentSessionId)
            )
                next.delete(s.parentSessionId);
            return next.size === old.size ? old : next;
        });
    }, [reveal]);
    const choice = menu && tree.nodes.get(menu.id);
    const sections = groups(tree, query.trim(), folded, archive);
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
                            {items.map(({ session: s, depth, branch }) => {
                                const id = s.sessionId;
                                const path = tree.addresses.get(id);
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
                                                aria-expanded={!folded.has(id)}
                                                aria-label={(folded.has(id) ? "展开 " : "收起 ") + title}
                                                onClick={() =>
                                                    fold((old) => {
                                                        const next = new Set(old);
                                                        if (next.has(id)) next.delete(id);
                                                        else next.add(id);
                                                        return next;
                                                    })
                                                }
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
                        sessions={data.sessions}
                        tree={tree}
                        family={family}
                        filesEnabled={user.workspaceFiles}
                        mcpEnabled={user.mcpEnabled}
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
                tree={tree} path={base + "sessions/" + menu.id} close={close} refresh={reload}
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
