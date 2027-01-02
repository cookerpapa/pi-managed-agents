import { createHash } from "node:crypto";
import type { IncomingMessage, ServerResponse } from "node:http";
import { pipeline } from "node:stream/promises";
import type { Pool } from "pg";
import type { Destination } from "./device-protocol.ts";
import { uploadSize } from "./file-transfer.ts";
import { inTransaction } from "./postgres.ts";

export type FileHandler = (req: IncomingMessage, res: ServerResponse) => Promise<void>;
type Relay = { path: string; target: Destination; deadline: number };
type Receipt = { size: number; sha256: string };
type Download = (relay: Relay, stream: FileHandler, signal: AbortSignal) => Promise<{ text: string; isError: boolean }>;

// Consume the one destination send permit before issuing the command. Both endpoints are
// resolved from the original operation. No client supplies a destination URL or a second path.
async function claim(pool: Pool, gateway: string, session: string, operation: string) {
    return inTransaction(pool, "write", async (db) => {
        const {
            rows: [relay],
        } = await db.query<Relay>(
            `
            UPDATE pma_platform.tool_operations o SET content=o.content #- '{relay,available}'
            FROM pma_platform.device_access a,pma_platform.device_access b,pma_platform.turns t
            WHERE o.session_id=$1 AND o.operation_id=$2 AND o.state='waiting'
              AND o.content#>>'{relay,available}'='true'
              AND (o.content->>'deadline')::timestamptz>clock_timestamp()
              AND t.session_id=o.session_id AND t.state IN ('running','queued','sleeping') AND NOT t.stop_requested
              AND a.session_id=o.session_id AND a.device_id=(o.content#>>'{relay,from}')::uuid
              AND a.revision=(o.content#>>'{relay,revision}')::uuid AND a.connection_id=(o.content#>>'{relay,link}')::uuid
              AND b.session_id=o.session_id AND b.device_id=(o.content#>>'{relay,target,deviceId}')::uuid
              AND b.revision=(o.content#>>'{relay,target,revision}')::uuid
              AND b.connection_id=(o.content#>>'{relay,target,connectionId}')::uuid
              AND b.gateway_id=$3 AND b.gateway_id=o.content#>>'{relay,target,gateway}'
              AND NOT EXISTS(SELECT FROM pi_durable.tasks n WHERE n.session_id=o.session_id AND n.id=o.task_id AND n.status='terminal')
            RETURNING o.content#>>'{relay,path}' AS path, o.content#>'{relay,target}' AS target,
                (extract(epoch FROM (o.content->>'deadline')::timestamptz)*1000)::float8 AS deadline
        `,
            [session, operation, gateway],
        );
        if (!relay) throw Error("Transfer expired");
        return relay;
    });
}

export async function streamToDevice(
    req: IncomingMessage,
    res: ServerResponse,
    relay: Relay,
    download: Download,
): Promise<Receipt> {
    const size = uploadSize(req);
    const hash = createHash("sha256");
    const abort = new AbortController();
    const stop = () => abort.abort();
    const timer = setTimeout(stop, relay.deadline - Date.now());
    res.once("close", stop);
    try {
        if (req.destroyed || res.destroyed || relay.deadline <= Date.now()) throw Error("Transfer expired");
        let sent = 0;
        async function* chunks() {
            for await (const bytes of req) {
                sent += bytes.length;
                if (sent > size) throw Error("Excess bytes");
                hash.update(bytes);
                yield bytes;
            }
            if (!req.complete || sent !== size) throw Error("Truncated body");
        }
        let digest: string | undefined;
        const reply = await download(
            relay,
            async (_, out) => {
                out.writeHead(200, { "Content-Type": "application/octet-stream", "Content-Length": size });
                await pipeline(chunks(), out, { signal: abort.signal });
                digest = hash.digest("hex");
            },
            abort.signal,
        );
        if (reply.isError || !digest) throw Error("Transfer unconfirmed");
        const receipt = JSON.parse(reply.text);
        if (receipt.size !== size || receipt.sha256 !== digest) throw Error("Transfer mismatch");
        return { size, sha256: digest };
    } finally {
        stop();
        clearTimeout(timer);
        res.off("close", stop);
    }
}

export function deviceRelay(
    pool: Pool,
    gateway: string,
    secret: string,
    download: (session: string, op: string) => Download,
) {
    async function receive(req: IncomingMessage, res: ServerResponse, session: string, op: string) {
        uploadSize(req);
        const relay = await claim(pool, gateway, session, op);
        const result = await streamToDevice(req, res, relay, download(session, op));
        res.writeHead(201, { "content-type": "application/json" }).end(JSON.stringify(result));
    }
    function transfer(session: string, op: string, deadline: number, remote?: string): FileHandler {
        if (!remote) return (req, res) => receive(req, res, session, op);
        return async (req, res) => {
            const size = uploadSize(req);
            const abort = new AbortController();
            const stop = () => abort.abort();
            res.once("close", stop);
            try {
                const response = await fetch(remote + "/private/relay", {
                    method: "POST",
                    redirect: "error",
                    signal: AbortSignal.any([abort.signal, AbortSignal.timeout(Math.max(0, deadline - Date.now()))]),
                    headers: {
                        Authorization: "Bearer " + secret,
                        "Content-Length": String(size),
                        "Content-Type": "application/octet-stream",
                        "x-pma-session": session,
                        "x-pma-operation": op,
                    },
                    body: size ? req : undefined,
                    duplex: "half",
                } as RequestInit);
                if (response.status !== 201) {
                    await response.body?.cancel();
                    throw Error("Transfer refused");
                }
                const { size: count, sha256 } = (await response.json()) as Receipt;
                if (count !== size || !/^[a-f0-9]{64}$/.test(sha256)) throw Error("Transfer unconfirmed");
                res.writeHead(201, { "content-type": "application/json" }).end(JSON.stringify({ size, sha256 }));
            } finally {
                res.off("close", stop);
                stop();
            }
        };
    }
    return { receive, transfer };
}
