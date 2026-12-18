import { Duplex, Readable, Writable } from "node:stream";
import { applicationPort } from "./app-preview.ts";

// A provider can deliver stdout as arbitrary pieces of UTF-8 text. Frame binary data inside the Guest.
export function relayArgs(port: number) {
    if (!applicationPort(port)) throw Error("Invalid application port");
    return ["-e", String.raw`
const { Transform } = require('node:stream');
const socket = require('node:net').connect({ host: '127.0.0.1', port: Number(process.argv[1]) });
const timer = setTimeout(() => process.exit(1), 4000);
socket.on('error', () => process.exit(1));
socket.on('connect', () => {
    clearTimeout(timer);
    process.stdout.write("ready\n");
    process.stdin.pipe(socket);
    socket.pipe(new Transform({
        transform(buf, _, cb) { cb(null, buf.toString("base64") + "\n"); }
    })).pipe(process.stdout);
});
socket.on('close', () => process.stdin.destroy());
`, String(port)];
}

type Relay = {
    output: AsyncIterable<string>;
    write(data: Buffer): Promise<void>;
    close(): Promise<void>;
};

export async function relayStream(io: Relay, signal: AbortSignal): Promise<Duplex> {
    let closed = false;
    function close() {
        if (closed) return;
        closed = true;
        void io.close().catch(() => {});
    }
    async function* lines() {
        let tail = "";
        for await (const chunk of io.output) {
            tail += chunk;
            let end;
            while ((end = tail.indexOf("\n")) >= 0) {
                if (end > 256 * 1024) throw Error("Oversized application frame");
                const line = tail.slice(0, end);
                tail = tail.slice(end + 1);
                yield line;
            }
            if (tail.length > 256 * 1024) throw Error("Oversized application frame");
        }
        if (tail) throw Error("Partial application frame");
    }
    const frames = lines();
    const abort = () => close();
    signal.addEventListener("abort", abort, { once: true });
    try {
        signal.throwIfAborted();
        if ((await frames.next()).value !== "ready") throw Error("Application unavailable");
        signal.throwIfAborted();
        const readable = Readable.from((async function* () {
            for await (const frame of frames) yield Buffer.from(frame, "base64");
        })(), { objectMode: false });
        const writable = new Writable({
            write(data, _, done) {
                io.write(data).then(() => done(), done);
            },
            destroy(error, done) {
                close();
                done(error);
            },
        });
        const stream = Duplex.from({ readable, writable });
        const stop = () => stream.destroy();
        signal.addEventListener("abort", stop, { once: true });
        stream.once("close", () => {
            signal.removeEventListener("abort", stop);
            close();
        });
        return stream;
    } catch (error) {
        close();
        throw error;
    } finally {
        signal.removeEventListener("abort", abort);
    }
}
