import { useEffect, useState } from "react";
import { api, explain } from "./feed.ts";
import { lookup, type Directory, type SessionTree } from "./agents.ts";
import type { Session } from "./model.ts";

type Hit = { sessionId: string; position: number; label: string; snippet: string };
type Result = { hits: Hit[]; next?: Pick<Hit, "sessionId" | "position"> };

export function SearchResults({ base, query, tree, jump }: {
    base: string; query: string; tree: SessionTree; jump: (id: string, position?: number) => void;
}) {
    const [matches, display] = useState<Session[]>([]);
    const [after, advance] = useState<string>();
    const [more, pageAfter] = useState<string>();
    const [related, add] = useState(new Map<string, Session>());
    const [result, set] = useState<Result>({ hits: [] });
    const [cursor, next] = useState<Result["next"]>();
    const [busy, wait] = useState(true);
    const [error, fail] = useState("");
    useEffect(() => {
        const controller = new AbortController();
        const timer = setTimeout(() => {
            api<Directory>(base + "directory", { query, after }, controller.signal)
                .then(page => {
                    if (controller.signal.aborted) return;
                    display(old => old.concat(page.members));
                    pageAfter(page.more);
                })
                .catch(e => { if (!controller.signal.aborted) fail(explain(e)); });
        }, after ? 0 : 250);
        return () => { controller.abort(); clearTimeout(timer); };
    }, [query, after, base]);
    useEffect(() => {
        const controller = new AbortController();
        const timer = setTimeout(() => {
            api<Result>(base + "search", { query, cursor }, controller.signal)
                .then(async page => {
                    const ids = [...new Set(page.hits.map(h => h.sessionId))].filter(id => !tree.nodes.has(id));
                    const members = await lookup(base,ids,controller.signal);
                    if (controller.signal.aborted) return;
                    add(old => new Map([...old,...members]));
                    set(old => ({ next: page.next, hits: old.hits.concat(page.hits) }));
                })
                .catch(e => { if (!controller.signal.aborted) fail(explain(e)); })
                .finally(() => { if (!controller.signal.aborted) wait(false); });
        }, cursor ? 0 : 300);
        return () => { controller.abort(); clearTimeout(timer); };
    }, [query, cursor, base]);
    return <section className="body-results">
        {matches.length > 0 && <h2>子会话</h2>}
        {matches.map(s => <button key={s.sessionId} title={s.address} onClick={() => jump(s.sessionId)}>
            {s.renamed && <small>{s.title}</small>}
            <span>{s.address}</span>
        </button>)}
        {more && <button className="link" onClick={() => advance(more)}>更多子会话</button>}
        <h2>消息内容</h2>
        {result.hits.map(hit => {
            const session = tree.nodes.get(hit.sessionId) ?? related.get(hit.sessionId);
            if (!session) return null;
            const index = hit.snippet.toLowerCase().indexOf(query.toLowerCase());
            return <button key={hit.sessionId + "/" + hit.position} onClick={() => jump(hit.sessionId, hit.position)}>
                <small>{session.title || "会话 " + session.sessionId.slice(0, 6)} · {hit.label}</small>
                <span>{index < 0 ? hit.snippet : <>
                    {hit.snippet.slice(0,index)}<mark>{hit.snippet.slice(index,index + query.length)}</mark>
                    {hit.snippet.slice(index + query.length)}
                </>}</span>
            </button>;
        })}
        {error ? <p role="alert">{error}</p> : busy ? <p>正在搜索…</p> :
            result.next ? <button className="link" onClick={() => { wait(true); next(result.next); }}>更多结果</button> :
                !result.hits.length && <p>没有匹配的消息</p>}
    </section>;
}
