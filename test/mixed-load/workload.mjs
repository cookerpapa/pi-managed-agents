import { createHash } from "node:crypto";

export const profiles = ["chat", "inspect", "change", "build", "team", "device", "reminder"];
export function random(seed) {
    let x = createHash("sha256").update(String(seed)).digest().readUInt32LE(0) || 1;
    return () => {
        x ^= x << 13;
        x ^= x >>> 17;
        x ^= x << 5;
        return (x >>> 0) / 4294967296;
    };
}
const between = (rng, a, b) => a + Math.floor(rng() * (b - a + 1));

function shuffle(rows, rng) {
    for (let i = rows.length - 1; i > 0; i--) {
        const j = between(rng, 0, i);
        [rows[i], rows[j]] = [rows[j], rows[i]];
    }
    return rows;
}

export function population(n, seed, only, order = "mixed", lifecycle = false) {
    const limits = lifecycle ? [0.1, 0.3, 0.6, 0.75, 0.85, 0.95, 1] : [0.2, 0.5, 0.8, 0.95, 1];
    const rng = random(seed);
    const rows = Array.from({ length: n }, (_, i) => {
        const p = (i + 0.5) / n;
        const profile = only || profiles[limits.findIndex((limit) => p <= limit)];
        return { profile, index: i };
    });
    shuffle(rows, rng);
    const depths = rows.map(
        (_, i) => [0, 4, 14, 30, 74][[0.3, 0.65, 0.85, 0.95, 1].findIndex((limit) => (i + 0.5) / n <= limit)],
    );
    if (order === "mixed") shuffle(depths, random(seed + "/depth"));
    return rows.map((r, i) => ({ ...r, history: depths[i] }));
}

export function parseReadWidths(value) {
    if (value === undefined) return;
    const widths = value.split(",").map(Number);
    if (!widths.every((n) => Number.isInteger(n) && n >= 1 && n <= 32))
        throw Error("--read-widths expects comma-separated integers from 1 to 32");
    return widths;
}

export function devicePlan(deviceId, name) {
    const times = [450, 490, 499, 500, 501, 510, 550, 3000, 15000];
    return [
        [{ name: "select_environments", args: { ids: [deviceId] } }],
        ...times.map((ms) => [{ name, device: true, ms, bytes: 128 }]),
    ];
}

export function plan(profile, seed, readWidth) {
    if (profile === "reminder") return [];
    const rng = random(seed);
    const count = { chat: [0, 2], inspect: [5, 30], change: [10, 60], build: [10, 100], team: [3, 8], child: [2, 6] }[
        profile
    ];
    const rounds = [];
    if (profile === "team") {
        for (const context of ["branch", "fresh"]) {
            rounds.push([
                {
                    name: "subagent",
                    args: { context, task: "Review error paths, read the relevant files and send findings to parent." },
                },
            ]);
        }
    }
    let remaining = readWidth ?? (profile === "chat" && rng() < 0.72 ? 0 : between(rng, ...count));
    while (remaining > 0) {
        const parallel = readWidth !== undefined || (profile === "inspect" && rng() < 0.54);
        const width = readWidth ?? (parallel ? Math.min(between(rng, 2, rng() < 0.9 ? 4 : 8), remaining) : 1);
        const batch = [];
        for (let i = 0; i < width; i++) {
            const r = rng();
            const name =
                parallel || profile === "chat"
                    ? "read"
                    : profile === "change"
                      ? r < 0.34
                          ? "read"
                          : r < 0.63
                            ? "edit"
                            : r < 0.77
                              ? "write"
                              : "bash"
                      : r < (profile === "build" ? 0.2 : 0.72)
                        ? "read"
                        : "bash";
            // Slow jobs and larger returns are concentrated in builds and file reads.
            const slow = name === "bash" && profile === "build";
            const x = rng();
            const ms =
                slow && x < 0.08
                    ? between(rng, 60000, 600000)
                    : slow && x < 0.41
                      ? between(rng, 5000, 59999)
                      : slow && x < 0.76
                        ? between(rng, 601, 4999)
                        : x < 0.1
                          ? between(rng, 400, 600)
                          : x < 0.36
                            ? between(rng, 101, 399)
                            : x < 0.4
                              ? between(rng, 601, 4999)
                              : between(rng, 10, 100);
            const image = name === "read" && rng() < 0.022;
            const small = name === "edit" || name === "write";
            const y = rng();
            const bytes = image
                ? 0
                : small || y < 0.34
                  ? between(rng, 70, 1024)
                  : y < 0.68
                    ? between(rng, 1025, 8192)
                    : y < 0.94
                      ? between(rng, 8193, 31744)
                      : 32768;
            batch.push({ name, ms, bytes });
        }
        remaining -= width;
        rounds.push(batch);
    }
    if (profile === "child")
        rounds.push([
            {
                name: "send_message",
                args: { target: "parent", message: "Review complete. Check input validation.", mode: "steer" },
            },
        ]);
    return rounds;
}

export function generation(profile, key, final) {
    const rng = random(key);
    const first = rng() < 0.08 ? between(rng, 2000, 5000) : between(rng, 200, 1350);
    const thinking = rng() < 0.07 ? between(rng, 500, 15000) : 0;
    const tokens = final
        ? profile === "chat" && rng() < 0.25
            ? between(rng, 1000, 4000)
            : between(rng, 50, 300)
        : rng() < 0.2
          ? 0
          : between(rng, 12, 115);
    return { first: first + thinking, tokens, rate: between(rng, 30, 150) };
}
