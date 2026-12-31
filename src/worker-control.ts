import { timingSafeEqual } from "node:crypto";
import { readFile } from "node:fs/promises";
import type { RequestListener } from "node:http";
import type { startSessionWorker } from "./session-worker.ts";

const actions = ["drain", "resume", "seal"] as const;

export function workerControl(worker: ReturnType<typeof startSessionWorker>, secret: string): RequestListener {
    const auth = Buffer.from("Bearer " + secret);
    return (request, response) => {
        response.setHeader("Cache-Control", "no-store");
        const token = Buffer.from(request.headers.authorization ?? "");
        if (!secret || token.length !== auth.length || !timingSafeEqual(token, auth)) {
            response.writeHead(401).end();
            return;
        }
        const action = actions.find(name => request.url === "/worker/" + name);
        if (action && request.method === "POST") {
            const expected = request.headers["x-pma-revision"];
            if (typeof expected !== "string" || !worker.changeAdmission(action, expected))
                response.statusCode = 409;
        } else if (request.url !== "/worker" || request.method !== "GET") {
            response.writeHead(404).end();
            return;
        }
        response.setHeader("Content-Type", "application/json");
        response.end(JSON.stringify(worker.admission));
    };
}

if (import.meta.main) {
    const [command, revision, extra] = process.argv.slice(2);
    const status = command === "status";
    if (extra !== undefined || (status ? revision !== undefined : !actions.some(a => a === command) || !revision))
        throw new Error("Use status, drain <revision>, resume <revision> or seal <revision>");
    const port = Number(process.env.PMA_LIVENESS_PORT);
    const file = process.env.PMA_WORKER_SECRET_FILE;
    if (!file || !Number.isInteger(port) || port < 1 || port > 65535)
        throw new Error("Run inside the Worker with PMA_LIVENESS_PORT and PMA_WORKER_SECRET_FILE");
    const secret = (await readFile(file, "utf8")).trim();
    const response = await fetch(`http://127.0.0.1:${port}/worker` + (status ? "" : "/" + command), {
        method: status ? "GET" : "POST",
        headers: { Authorization: "Bearer " + secret, ...(!status && { "X-PMA-Revision": revision }) },
        redirect: "error", signal: AbortSignal.timeout(3000),
    });
    if (response.status !== 200 && response.status !== 409) throw new Error("Worker control HTTP " + response.status);
    console.log(JSON.stringify(await response.json()));
    if (!response.ok) process.exitCode = 1;
}
