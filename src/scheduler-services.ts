import { setTimeout as delay } from "node:timers/promises";
import { Client, type Pool } from "pg";
import { commandChannel } from "./platform-command.ts";
import { startPlatformCommands } from "./platform-executor.ts";
import { SESSION_WAKE_CHANNEL } from "./session-wake-notifier.ts";
import { startTurnTimers } from "./turn-timers.ts";

// One PG subscription for the co-located command loop and Worker router.
export function startSchedulerServices(options: {
    databaseUrl: string;
    pool: Pool;
    signal: AbortSignal;
    directTimerMs?: number;
    queueReady: () => void;
    ownerHint: (payload: string) => void;
    onError?: (error: unknown) => void;
}) {
    const { signal } = options;
    const commands = startPlatformCommands(options.databaseUrl, options.onError);
    const stopTimers = options.directTimerMs === undefined
        ? undefined : startTurnTimers(options.pool, options.directTimerMs, options.onError);
    let listening = false;

    async function listen(): Promise<void> {
        while (!signal.aborted) {
            const client = new Client({ connectionString: options.databaseUrl, connectionTimeoutMillis: 2_000 });
            const disconnected = new Promise<void>((resolve) => {
                client.once("end", resolve);
                client.on("error", (error) => {
                    if (!signal.aborted) options.onError?.(error);
                    resolve();
                });
            });
            const stop = () => { void client.end().catch(() => {}); };
            signal.addEventListener("abort", stop, { once: true });
            client.on("notification", ({ channel, payload }) => {
                if (channel === commandChannel) return commands.wake();
                if (channel !== SESSION_WAKE_CHANNEL) return;
                if (payload) options.ownerHint(payload);
                else options.queueReady();
            });
            try {
                await client.connect();
                await client.query("LISTEN " + SESSION_WAKE_CHANNEL);
                await client.query("LISTEN " + commandChannel);
                commands.wake();
                listening = true;
                options.queueReady();
                if (!signal.aborted) await disconnected;
            } catch (error) {
                if (!signal.aborted) options.onError?.(error);
            } finally {
                listening = false;
                signal.removeEventListener("abort", stop);
                await client.end().catch(() => {});
            }
            await delay(500, undefined, { signal }).catch(() => {});
        }
    }

    const listener = listen();
    return {
        get listening() { return listening; },
        async close() {
            await listener;
            await Promise.all([commands.close(), stopTimers?.()]);
        },
    };
}
