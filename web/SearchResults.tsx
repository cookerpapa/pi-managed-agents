import { useEffect, useState } from "react";
import { api, explain } from "./feed.ts";
import type { SessionTree } from "./agents.ts";

type Hit = { sessionId: string; position: number; label: string; snippet: string };
type Result = { hits: Hit[]; next?: Pick<Hit, "sessionId" | "position"> };

export function SearchResults({ base, query, tree, jump }: {
    base: string; query: string; tree: SessionTree; jump: (id: string, position: number) => void;
}) {
    const [result, set] = useState<Result>({ hits: [] });
    const [cursor, next] = useState<Result["next"]>();
    const [busy, wait] = useState(true);
    const [error, fail] = useState("");
    useEffect(() => {
        const controller = new AbortController();
        const timer = setTimeout(() => {
            api<Result>(base + "search", { query, cursor }, controller.signal)
                .then(page => set(old => ({ next: page.next, hits: old.hits.concat(page.hits) })))
                .catch(e => { if (!controller.signal.aborted) fail(explain(e)); })
                .finally(() => { if (!controller.signal.aborted) wait(false); });
        }, cursor ? 0 : 300);
        return () => { controller.abort(); clearTimeout(timer); };
    }, [query, cursor, base]);
    return <section className="body-results">
        <h2>消息内容</h2>
        {result.hits.map(hit => {
            const session = tree.nodes.get(hit.sessionId);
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
