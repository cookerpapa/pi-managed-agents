import { createHmac, randomBytes, timingSafeEqual } from "node:crypto";
import { Agent, createServer, type IncomingMessage, type ServerResponse } from "node:http";
import type { Socket } from "node:net";
import { createProxyServer } from "httpxy";
import type { FileService } from "./file-transfer.ts";
import type { AppPreview } from "./app-preview.ts";
import { previewConnection, type PreviewAccess } from "./preview-connect.ts";
import { ControlError } from "./tenant-control.ts";

const entry = "/.pma-preview";
const cookie = "pma_preview";
const lifetime = 3600_000;
type Ticket = { viewer: PreviewAccess; host: string; expires: number; path?: string };

function reserved(name: string) {
    return /^(?:__Secure-|__Host-)?pma[._]/i.test(name.trim());
}

function sanitize(reply: IncomingMessage, origin: string) {
    const h = reply.headers;
    if (h["set-cookie"]) h["set-cookie"] = h["set-cookie"].filter(c => !reserved(c.split("=")[0]))
        .map(c => c.replace(/;\s*domain\s*=[^;]*/ig, ""));
    for (const name of Object.keys(h)) {
        if (name.startsWith("access-control-") || ["service-worker-allowed", "clear-site-data", "alt-svc"].includes(name))
            delete h[name];
    }
    h["referrer-policy"] = "no-referrer";
    h["cache-control"] = "no-store";
    h["cross-origin-resource-policy"] = "same-origin";
    h["cross-origin-opener-policy"] = "same-origin";
    h["x-content-type-options"] = "nosniff";
    h["content-security-policy"] = "frame-ancestors 'none'; base-uri 'self'; form-action 'self'; object-src 'none'; connect-src 'self' " +
        origin.replace(/^http/, "ws");
}

export function previewGateway(base: string, main: string, secret: string, service: FileService) {
    const root = new URL(base);
    const site = new URL(main);
    const secure = root.protocol === "https:";
    if (root.origin !== base || (!secure && !(root.protocol === "http:" && root.hostname === "localhost")) ||
        site.hostname === root.hostname || site.hostname.endsWith("." + root.hostname) ||
        root.hostname.endsWith("." + site.hostname) || secret.length < 32)
        throw Error("Configure a separate preview domain");
    const key = createHmac("sha256", secret).update("pma/preview/v1").digest();
    const mac = (s: string) => createHmac("sha256", key).update(s).digest();
    function sign(ticket: Ticket) {
        const body = Buffer.from(JSON.stringify(ticket)).toString("base64url");
        return body + "." + mac(body).toString("base64url");
    }
    function verify(token: string, host: string) {
        const match = /^([\w-]{1,8192})\.([\w-]{43})$/.exec(token);
        if (!match || !timingSafeEqual(mac(match[1]), Buffer.from(match[2], "base64url")))
            throw new ControlError(403);
        const ticket: Ticket = JSON.parse(Buffer.from(match[1], "base64url").toString());
        if (ticket.host !== host || ticket.expires <= Date.now()) throw new ControlError(403);
        return ticket;
    }
    const proxy = createProxyServer({ changeOrigin: true, prependPath: false, followRedirects: false });
    const origins = new WeakMap<IncomingMessage, string>();
    proxy.on("proxyRes", (reply, req) => sanitize(reply, origins.get(req)!));
    proxy.on("proxyReqWs", (out, req) => {
        const clean = (reply: IncomingMessage) => sanitize(reply, origins.get(req)!);
        out.prependOnceListener("upgrade", clean);
        out.prependOnceListener("response", clean);
    });
    const sockets = new Set<Socket>();
    async function serve(req: IncomingMessage, res?: ServerResponse, head?: Buffer) {
        const socket = req.socket;
        const host = req.headers.host ?? "";
        const origin = root.protocol + "//" + host;
        const target = req.url ?? "";
        const control = new AbortController();
        const lifetimeEnd = () => control.abort();
        const output = res ?? socket;
        output.once("close", lifetimeEnd);
        let upstream: Socket | undefined;
        let timer: NodeJS.Timeout | undefined;
        try {
            if (!host.endsWith("." + root.host) || !target.startsWith("/") || target.startsWith("//") ||
                req.headers["service-worker"] || (req.headers.origin && req.headers.origin !== origin))
                throw new ControlError(403);
            if (res && target.startsWith(entry + "?")) {
                if (req.method !== "GET") throw new ControlError(403);
                const { viewer, path } = verify(target.slice(entry.length + 1), host);
                if (!path) throw new ControlError(403);
                const token = sign({ viewer, host, expires: Date.now() + lifetime });
                const url = new URL(path, origin);
                res.writeHead(303, {
                    "set-cookie": cookie + "=" + token + "; Path=/; HttpOnly; SameSite=Lax" + (secure ? "; Secure" : ""),
                    "referrer-policy": "no-referrer", "cache-control": "no-store",
                    location: url.href,
                }).end();
                return;
            }
            if (!res && (req.headers.upgrade?.toLowerCase() !== "websocket" || req.headers.origin !== origin))
                throw new ControlError(403);
            if (req.headers["sec-fetch-site"] && req.headers["sec-fetch-site"] !== "same-origin" &&
                req.headers["sec-fetch-site"] !== "none" && req.headers["sec-fetch-mode"] !== "navigate")
                throw new ControlError(403);
            const pairs = (req.headers.cookie ?? "").split(";").map(v => v.trim());
            const token = pairs.find(v => v.startsWith(cookie + "="))?.slice(cookie.length + 1);
            const ticket = verify(token ?? "", host);
            if (ticket.path) throw new ControlError(403);
            const pass = pairs.filter(v => v && !reserved(v.split("=")[0])).join("; ");
            if (pass) req.headers.cookie = pass;
            else delete req.headers.cookie;
            for (const name of Object.keys(req.headers)) {
                if (/^(?:authorization$|proxy-|forwarded$|x-forwarded-|x-pma-|pma-)/i.test(name)) delete req.headers[name];
            }
            upstream = await previewConnection(service, ticket.viewer, control.signal);
            if (output.destroyed) return;
            timer = setTimeout(() => upstream?.destroy(), ticket.expires - Date.now()).unref();
            const agent = new Agent({ keepAlive: false });
            const pipe = upstream;
            agent.createConnection = () => pipe;
            origins.set(req, origin);
            const opts = { target: "http://127.0.0.1:" + ticket.viewer.port, agent };
            if (req.headers.origin) req.headers.origin = opts.target;
            if (res) await proxy.web(req, res, opts);
            else await proxy.ws(req, socket, opts, head);
        } catch (error) {
            if (!res || res.headersSent || res.destroyed) return void output.destroy();
            const code = error instanceof ControlError ? error.status : 502;
            res.writeHead(code, { "content-type": "text/plain; charset=utf-8", "cache-control": "no-store" });
            res.end(code === 410 ? "预览已失效。开发环境已释放或不再可用，请让 Agent 重新启动应用。" :
                code === 403 ? "请从会话中重新打开预览。" : "应用暂时无法连接，请检查服务是否仍在运行。");
        } finally {
            output.off("close", lifetimeEnd);
            clearTimeout(timer);
            upstream?.destroy();
        }
    }
    const server = createServer((req, res) => void serve(req, res));
    server.on("upgrade", (req, _socket, head) => void serve(req, undefined, head));
    server.on("connection", socket => {
        sockets.add(socket);
        socket.on("error", () => socket.destroy());
        socket.once("close", () => sockets.delete(socket));
    });
    return {
        server,
        open(viewer: Omit<PreviewAccess, "allocation" | "port">, app: AppPreview) {
            const host = randomBytes(16).toString("hex") + "." + root.host;
            const ticket = sign({ host, expires: Date.now() + 30000, path: app.path,
                viewer: { ...viewer, allocation: app.allocation, port: app.port } });
            return root.protocol + "//" + host + entry + "?" + ticket;
        },
        async close() {
            for (const socket of sockets) socket.destroy();
            if (server.listening) await new Promise<void>(resolve => server.close(() => resolve()));
        },
    };
}
