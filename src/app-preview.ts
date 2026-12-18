import { defineExtension, defineTool, ROOT_CONVERSATION_ID } from "@earendil-works/pi-durable";
import { Type } from "typebox";
import type { SessionLease } from "./session-leases.ts";
import type { sandboxClient } from "./sandbox-protocol.ts";

export type AppPreview = { allocation: string; port: number; path: string; title: string };

export function applicationPort(port: unknown): port is number {
    // Keep privileged ports and the provider's management range out of the tool.
    return typeof port === "number" && Number.isInteger(port) && port >= 1024 && port <= 49151;
}

export function applicationPath(value: unknown): value is string {
    if (typeof value !== "string" || value.length > 2048 || !value.startsWith("/") ||
        value.startsWith("//") || /[\\\x00-\x1f\x7f]/.test(value)) return false;
    const url = new URL(value, "http://localhost");
    return !url.pathname.startsWith("//") && url.pathname !== "/.pma-preview";
}

export function appPreview(details: unknown): AppPreview | undefined {
    const p = (details as { preview?: AppPreview } | undefined)?.preview;
    if (p && applicationPort(p.port) && applicationPath(p.path) && typeof p.title === "string" &&
        p.title.length <= 100 && typeof p.allocation === "string" && /^[a-f0-9-]{36}$/.test(p.allocation)) return p;
}

export function previewExtension(lease: SessionLease, client: Pick<ReturnType<typeof sandboxClient>, "probe">) {
    return defineExtension({
        name: "pma-application-preview",
        tools: [
            defineTool({
                name: "preview",
                description: "Show a private Open preview button for a running HTTP app in this workspace. Start the server in a previous bash call in the background with stdin, stdout and stderr redirected. Wait for it to listen first. Supply a port, a short title and an optional root-relative path. Never send the user a localhost link. Viewing does not keep the sandbox alive.",
                parameters: Type.Object({
                    port: Type.Integer({ minimum: 1024, maximum: 49151 }),
                    title: Type.Optional(Type.String({ maxLength: 100 })),
                    path: Type.Optional(Type.String({ maxLength: 2048 })),
                }, { additionalProperties: false }),
                replay: "safe",
                async execute({ port, title, path = "/" }, api, ctx) {
                    const fail = (text: string) => ({ output: [{ type: "text" as const, text }], isError: true });
                    if (api.conversationId !== ROOT_CONVERSATION_ID || !applicationPort(port) || !applicationPath(path))
                        return fail("Use an application port and a root-relative path such as / or /docs.");
                    const allocation = await client.probe(lease, port, ctx.abortSignal).catch(() => undefined);
                    ctx.abortSignal?.throwIfAborted();
                    if (!allocation) return fail("No reachable application on this port. Check the running server and port.");
                    const preview = { allocation, port, title: title?.trim() || "应用预览", path };
                    return {
                        output: [{ type: "text" as const, text: "Preview available on port " + port + ". The user can open it from this tool result." }],
                        details: { preview },
                    };
                },
            }),
        ],
    });
}
