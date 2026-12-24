import { useEffect, useState } from "react";
import { api } from "./feed.ts";
import type { Row, Session } from "./model.ts";

export type Directory = { members: Session[]; next: Record<string,string>; more?: string };
export type Branches = Map<string, string[]>;

export async function lookup(base: string, ids: string[], signal: AbortSignal) {
    const members = new Map<string, Session>();
    for (let i = 0; i < ids.length; i += 128) {
        const page = await api<Directory>(base + "directory", { ids: ids.slice(i, i+128) }, signal);
        for (const member of page.members) members.set(member.sessionId,member);
    }
    return members;
}

export function useReferences(base: string, tree: SessionTree, rows: Row[]) {
    const [links, set] = useState(new Map<string, Session>());
    const missing = new Set<string>();
    const consider = (id?: string) => {
        if (id && !tree.nodes.has(id)) missing.add(id);
    };
    for (const item of rows) {
        if (item.type === "input") consider(item.senderSessionId);
        if (item.type === "assistant") for (const part of item.parts)
            if (part.type === "toolCall") consider(part.result?.agentSessionId);
    }
    const key = [...missing].join(",");
    useEffect(() => {
        const controller = new AbortController();
        if (key) void lookup(base,key.split(","),controller.signal).then(members => {
            if (!controller.signal.aborted) set(members);
        }).catch(() => { if (!controller.signal.aborted) set(new Map()); });
        return () => controller.abort();
    }, [base,key,tree]);
    return links;
}

export function sessionTree(sessions: Session[]) {
    const nodes = new Map(sessions.map((s) => [s.sessionId, s]));
    const children = new Map<string, Session[]>();
    const roots: Session[] = [];
    for (const s of sessions) {
        const parent = s.parentSessionId;
        if (!parent) roots.push(s);
        else {
            const group = children.get(parent) ?? [];
            group.push(s);
            children.set(parent, group);
        }
    }
    const addresses = new Map(sessions.map(s => [s.sessionId, s.address]));
    return { nodes, children, roots, addresses };
}

export type SessionTree = ReturnType<typeof sessionTree>;
export type Navigation = {
    current: Session;
    sessionPath?: string;
    tree: SessionTree;
    base: string;
    links?: Map<string,Session>;
    open: (id: string) => void;
};

export function agentLink(nav: Navigation, id?: string, child = false) {
    if (!id || id === nav.current.sessionId) return;
    const member = nav.tree.nodes.get(id) ?? nav.links?.get(id);
    if (!member || member.rootSessionId !== nav.current.rootSessionId) return;
    if (child && member.parentSessionId !== nav.current.sessionId) return;
    return { address: member.address, open: () => nav.open(id) };
}
