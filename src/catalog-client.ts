import { ControlError } from "./control-error.ts";
import type { McpTool } from "./mcp-remote.ts";
import type { SkillItem } from "./skill-source.ts";
import type { SessionLease } from "./session-leases.ts";

export type Catalog<T> = {
    catalog(lease: SessionLease, signal?: AbortSignal): Promise<T[]>;
};

// Stop can abandon a read even if an embedded catalog ignores cancellation.
export async function readCatalog<T>(access: Catalog<T>, lease: SessionLease, signal?: AbortSignal) {
    if (!signal) return access.catalog(lease);
    signal.throwIfAborted();
    let cancel!: () => void;
    const cancelled = new Promise<never>((_, reject) => {
        cancel = () => reject(signal.reason);
        signal.addEventListener("abort", cancel, { once: true });
    });
    try {
        return await Promise.race([access.catalog(lease, signal), cancelled]);
    } finally {
        signal.removeEventListener("abort", cancel);
    }
}

function catalog<T>(kind: "skills" | "mcp") {
    return (url: string, secret: string) =>
        async ({ sessionId, leaseId, epoch }: SessionLease, signal?: AbortSignal) => {
            const result = await catalogEndpoint(url, secret, kind, { lease: { sessionId, leaseId, epoch } }, false, signal);
            return (result as { items: T[] }).items;
        };
}
export const skillCatalog = catalog<SkillItem>("skills");
export const mcpCatalog = catalog<McpTool>("mcp");

export async function catalogEndpoint(
    url: string,
    secret: string,
    kind: "skills" | "mcp",
    request: object,
    web = false,
    signal?: AbortSignal,
) {
    const endpoint = new URL((web ? "/files/" : "/") + kind, url);
    if (
        secret.length < 32 ||
        endpoint.username ||
        endpoint.password ||
        !(
            endpoint.protocol === "https:" ||
            (endpoint.protocol === "http:" && ["127.0.0.1", "[::1]", "localhost"].includes(endpoint.hostname))
        )
    )
        throw Error("Invalid catalog endpoint");
    const timeout = AbortSignal.timeout(web ? 90000 : 8000);
    const res = await fetch(endpoint, {
        method: "POST",
        redirect: "error",
        signal: signal ? AbortSignal.any([signal, timeout]) : timeout,
        headers: { authorization: "Bearer " + secret, "content-type": "application/json" },
        body: JSON.stringify(request),
    });
    if (!res.ok) {
        await res.body?.cancel();
        throw new ControlError(res.status);
    }
    return res.json();
}
