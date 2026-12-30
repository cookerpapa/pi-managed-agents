import { Connection, RemoteError, type Transport, type TransportEvents } from "@earendil-works/pi-env";
import type { GuestRequest, Instance, MountCheck } from "./sandbox-provider.ts";

export const guestPath = "/usr/bin/pma-guest";
export type GuestIO = {
    output: AsyncIterable<string>;
    write(data: Buffer): Promise<void>;
    close(): Promise<void>;
};
type Start = (target: Instance, args: string[], signal: AbortSignal) => Promise<GuestIO>;
const maxCalls = 24;
const mountTimeoutMs = 2000;
const maxQueuedBytes = 4 * 1024 * 1024;

async function timed<T>(work: Promise<T>, ms: number): Promise<T> {
    let timer: NodeJS.Timeout | undefined;
    try {
        return await Promise.race([work, new Promise<never>((_, reject) => {
            timer = setTimeout(() => reject(Error("Guest channel timed out")), ms);
        })]);
    } finally {
        clearTimeout(timer);
    }
}

// BoxLite exposes stdout as text. One Pi frame can span many lines and provider chunks.
async function receive(io: GuestIO, events: TransportEvents, token: string, ready: () => void) {
    let tail = "", synced = false;
    for await (const part of io.output) {
        tail += part;
        let nl;
        while ((nl = tail.indexOf("\n")) !== -1) {
            if (!nl || nl > 16384) throw Error("Invalid Guest line");
            const line = tail.slice(0, nl);
            tail = tail.slice(nl + 1);
            const data = Buffer.from(line, "base64");
            if (data.toString("base64") !== line) throw Error("Invalid Guest encoding");
            if (!synced) {
                if (!data.equals(Buffer.from("PI-ENV " + token + "\n"))) throw Error("Invalid Guest handshake");
                synced = true;
                ready();
            }
            events.data(data);
        }
        if (tail.length > 16384) throw Error("Oversized Guest line");
    }
}

function pipe(io: GuestIO, events: TransportEvents, token: string, retire: () => void, deadlines: Map<number, number>): Transport {
    let ended = false, queued = 0;
    // Cube's first Start event supplies the PID for SendInput. Wait for the sync line as well.
    let ready!: () => void;
    let writes = new Promise<void>(resolve => { ready = resolve; });
    function lost() {
        if (!ended) events.end("Guest disconnected");
    }
    void receive(io, events, token, ready).then(lost, lost);
    return {
        write(chunk) {
            if (ended) return;
            queued += chunk.byteLength;
            if (queued > maxQueuedBytes) return lost();
            // Pi v1 writes one frame at a time. A slow SendInput must not release a stale
            // mutation after its caller timed out. Always pass through hello, cancel and ping.
            const packet = Buffer.from(chunk);
            const deadline = packet[4] === 1 ? deadlines.get(packet.readUInt32BE(5)) : undefined;
            writes = writes.then(async () => {
                if (!ended && (deadline === undefined || Date.now() < deadline)) await timed(io.write(packet), 15000);
                queued -= chunk.byteLength;
            });
            void writes.catch(lost);
        },
        async close() {
            ended = true;
            ready();
            retire();
            await io.close();
        },
    };
}

type Channel = {
    instance: string;
    connection: Connection;
    session: Promise<number>;
    calls: number;
    deadlines: Map<number, number>;
};

async function request(channel: Channel, session: number, op: "pma.mount" | "pma.tool",
    data: Record<string, unknown>, deadline: number) {
    const remaining = deadline - Date.now();
    if (remaining <= 0) throw Error("Guest deadline expired");
    let id: number | undefined;
    try {
        const reply = await channel.connection.request(op, data, {
            session, signal: AbortSignal.timeout(remaining),
            onStart(requestId) {
                id = requestId;
                channel.deadlines.set(id, deadline);
            },
        });
        if (reply.payload.length) throw Error("Unexpected Guest payload");
        return reply.json;
    } finally {
        if (id !== undefined) channel.deadlines.delete(id);
    }
}

/** Only the owning backend opens the process. A new call may reopen it, never an in-flight call. */
export class GuestChannels {
    private readonly open: Start;
    private readonly active = new Map<string, Channel>();
    private closed = false;

    constructor(open: Start) {
        this.open = open;
    }

    private launch(target: Instance): Channel {
        const key = target.allocation;
        const retire = () => {
            if (this.active.get(key) === channel) this.active.delete(key);
        };
        const deadlines = new Map<number, number>();
        const connection = new Connection({
            transport: async (token, events, signal) => {
                const args = ["serve", "--token", token, "--text-out"];
                const io = await this.open(target, args, signal);
                if (signal.aborted) {
                    await io.close();
                    throw Error("Guest start cancelled");
                }
                return pipe(io, events, token, retire, deadlines);
            },
        });
        const session = timed(Promise.all([connection.info(), connection.session()]), 12000)
            .then(([info, generation]) => {
                if (!Array.isArray(info.features) || !info.features.includes("pma.tool.v1") ||
                    !info.features.includes("pma.mount.v1"))
                    throw Error("Incompatible Guest version");
                return generation;
            });
        const channel = { connection, session, deadlines, instance: target.instance, calls: 0 };
        this.active.set(key, channel);
        void session.catch(() => {
            retire();
            void connection.close().catch(() => {});
        });
        return channel;
    }

    private channel(target: Instance) {
        if (this.closed) throw Error("Sandbox backend closed");
        const channel = this.active.get(target.allocation) ?? this.launch(target);
        if (channel.instance !== target.instance) throw Error("Guest instance changed");
        return channel;
    }

    async checkMount(target: Instance, check: MountCheck) {
        const channel = this.channel(target);
        const session = await channel.session;
        const deadline = Date.now() + mountTimeoutMs;
        // Pi can still return a result during its cancellation grace period.
        const proof = await timed(request(channel, session, "pma.mount", {
            ...check, timeoutMs: mountTimeoutMs,
        }, deadline), mountTimeoutMs);
        if (Date.now() >= deadline || this.active.get(target.allocation) !== channel ||
            typeof proof.workspace !== "string" || !(proof.skills === null || typeof proof.skills === "string"))
            throw Error("Invalid Guest mount reply");
        return { workspace: proof.workspace, skills: proof.skills };
    }

    async execute(target: Instance, { cwd, command, deadline, timeoutMs }: GuestRequest) {
        const expired = { text: "Deadline expired before dispatch.", isError: true };
        const busy = { text: "Sandbox is busy. Command not started.", isError: true };
        const budget = deadline - Date.now();
        if (budget <= 0) return expired;
        const channel = this.channel(target);
        if (channel.calls >= maxCalls) return busy;
        channel.calls++;
        try {
            const session = await timed(channel.session, budget);
            const remaining = deadline - Date.now();
            if (remaining <= 300) return expired;
            return await request(channel, session, "pma.tool", {
                command, cwd, timeoutMs: Math.min(timeoutMs, remaining - 300),
            }, deadline);
        } catch (e) {
            if (e instanceof RemoteError && e.code === "EBUSY") return busy;
            throw Error("Guest response unavailable");
        } finally {
            channel.calls--;
        }
    }

    async detach(target: Instance) {
        const active = this.active.get(target.allocation);
        if (!active || active.instance !== target.instance) return;
        this.active.delete(target.allocation);
        await timed(active.connection.close(), 5000).catch(() => {});
    }

    async close() {
        this.closed = true;
        await Promise.all([...this.active].map(([allocation, { instance }]) => this.detach({ allocation, instance })));
    }
}
