import type { ChildProcessWithoutNullStreams } from "node:child_process";
import { createHash } from "node:crypto";
import { once } from "node:events";
import { createInterface } from "node:readline";
import { json } from "node:stream/consumers";
import { pipeline } from "node:stream/promises";

export type Transfer = { url: string; token: string; signal: AbortSignal };
type Helper = (action: string, args: string[]) => ChildProcessWithoutNullStreams;
const limit = 256 * 1024 * 1024;

async function withHelper<T>(child: ChildProcessWithoutNullStreams, signal: AbortSignal, use: () => Promise<T>) {
    const done = once(child, "close").then(
        ([code]) => code,
        () => -1,
    );
    const stop = () => {
        child.kill("SIGKILL");
    };
    child.stdin.on("error", stop);
    signal.addEventListener("abort", stop, { once: true });
    try {
        signal.throwIfAborted();
        const value = await use();
        if ((await done) !== 0) throw Error("Device helper failed");
        return value;
    } finally {
        signal.removeEventListener("abort", stop);
        if (child.exitCode === null && child.signalCode === null) stop();
        await done;
    }
}
export function discover(helper: Helper) {
    const child = helper("discover", []);
    return withHelper(child, AbortSignal.timeout(4000), () => json(child.stdout));
}
function length(raw?: string | null) {
    const n = Number(raw);
    if (!raw || !Number.isSafeInteger(n) || n < 0 || n > limit) throw Error("Invalid transfer length");
    return n;
}
export async function transferFile(
    helper: Helper,
    action: "upload" | "download",
    path: string,
    { url, token, signal }: Transfer,
) {
    const headers = { authorization: "Bearer " + token, "accept-encoding": "identity" };
    const options = { redirect: "error" as const, signal };
    try {
        if (action === "upload") {
            const child = helper(action, [path]);
            return await withHelper(child, signal, async () => {
                const lines = createInterface({ input: child.stderr });
                const size = length((await lines[Symbol.asyncIterator]().next()).value);
                const request = {
                    ...options,
                    method: "POST",
                    headers: { ...headers, "content-type": "application/octet-stream", "content-length": String(size) },
                    body: size ? child.stdout : undefined,
                    duplex: "half",
                };
                const response = await fetch(url, request as RequestInit);
                if (response.status !== 201) {
                    await response.body?.cancel();
                    throw Error("Upload refused");
                }
                const receipt = (await response.json()) as { size: number; sha256: string };
                if (receipt.size !== size || !/^[a-f0-9]{64}$/.test(receipt.sha256)) throw Error("Missing receipt");
                return { text: JSON.stringify({ size, sha256: receipt.sha256 }), isError: false };
            });
        }
        const response = await fetch(url, { ...options, headers });
        if (!response.ok || !response.body) {
            await response.body?.cancel();
            throw Error("Download refused");
        }
        const size = length(response.headers.get("content-length"));
        const child = helper(action, [path, String(size)]);
        return await withHelper(child, signal, async () => {
            const hash = createHash("sha256");
            let total = 0;
            async function* checked() {
                for await (const block of response.body!) {
                    total += block.length;
                    if (total > size) throw Error("Excess data");
                    hash.update(block);
                    yield block;
                }
            }
            await pipeline(checked(), child.stdin, { end: false, signal });
            if (total !== size) throw Error("Incomplete transfer");
            const sha256 = hash.digest("hex");
            child.stdin.end(sha256);
            return { text: JSON.stringify({ size, sha256 }), isError: false };
        });
    } catch {
        return {
            text: "Transfer not confirmed. Check the source, target and permission before retrying.",
            isError: true,
        };
    }
}
