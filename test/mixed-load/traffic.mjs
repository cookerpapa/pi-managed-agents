import { randomUUID as uuid } from "node:crypto";
import { provisionUser } from "../../src/authentication.ts";
import { now } from "./meter.mjs";
import { random } from "./workload.mjs";

async function request(origin, path, body, cookie = "") {
    const r = await fetch(origin + path, {
        method: body ? "POST" : "GET",
        headers: { origin, cookie, "content-type": "application/json" },
        body: body && JSON.stringify(body),
        signal: AbortSignal.timeout(30000),
    });
    if (!r.ok) throw Error(`HTTP ${r.status} on ${path}`);
    const text = await r.text();
    return { data: text ? JSON.parse(text) : null, cookie: r.headers.get("set-cookie")?.split(";")[0] };
}

export async function actors(pool, cfg) {
    const { origin, secret, roots } = cfg;
    const users = [];
    const devices = roots.filter((r) => r.profile === "device").length;
    const count = Math.min(roots.length, Math.max(2, Math.ceil(devices / 64)));
    for (let i = 0; i < count; i++) {
        const creds = { username: "tester" + i, password: uuid() };
        const u = await provisionUser({ pool, origin, secret }, creds);
        const [{ tenant_id }] = (
            await pool.query("SELECT tenant_id FROM pma_platform.tenant_members WHERE user_id=$1", [u.userId])
        ).rows;
        const { cookie } = await request(origin, "/v1/auth/login", creds);
        const path = "/v1/tenants/" + tenant_id;
        const spaces = [];
        for (let j = 0; j < Math.min(16, Math.ceil(roots.length / 2)); j++)
            spaces.push((await request(origin, path + "/workspaces", { name: "test-" + j }, cookie)).data.workspaceId);
        users.push({ path, cookie, spaces });
    }
    const owners = [];
    let paired = 0;
    for (const [i, r] of roots.entries()) {
        const u = users[(r.profile === "device" ? paired++ : i) % users.length];
        const workspaceId = u.spaces[Math.floor(i / users.length) % u.spaces.length];
        let token, grant;
        if (r.profile === "device") {
            const path = u.path + "/devices";
            const { data } = await request(origin, path, { action: "pair", name: "sensor-" + i }, u.cookie);
            r.deviceId = data.id;
            token = data.token;
            grant = async () => {
                const { rows: [row] } = await pool.query(
                    "SELECT workspace_id FROM pma_platform.sessions WHERE session_id=$1", [r.id]);
                await request(origin, path, {
                    action: "grant", mode: "full", id: r.deviceId, sessionId: r.id,
                    workspaceId: row.workspace_id, crossWorkspace: false, revision: null,
                }, u.cookie);
            };
        }
        owners.push({ ...r, path: u.path + "/sessions", cookie: u.cookie, workspaceId, token, grant });
    }
    return owners;
}

async function watch(root, origin, write, signal) {
    const sid = root.id;
    const from = now();
    try {
        const res = await fetch(origin + root.path + "/" + sid + "/events?live=1", {
            headers: { origin, cookie: root.cookie },
            signal,
        });
        if (!res.ok) throw Error("SSE " + res.status);
        let buffer = "";
        for await (const chunk of res.body.pipeThrough(new TextDecoderStream())) {
            buffer += chunk;
            let next;
            while ((next = buffer.indexOf("\n\n")) >= 0) {
                const event = buffer.slice(0, next);
                buffer = buffer.slice(next + 2);
                if (event.startsWith("event:"))
                    write("sse", {
                        sid,
                        from,
                        name: event.split("\n", 1)[0].slice(6).trim(),
                        bytes: Buffer.byteLength(event),
                        text: event.includes('"draft"') && event.includes('"text"'),
                    });
            }
        }
    } catch (e) {
        if (!signal.aborted) throw e;
    }
}

export function traffic(cfg, owners, write, fail, granted) {
    const { origin, ramp, viewers, seed, n, rate } = cfg;
    const rng = random(seed + "/traffic");
    let closing = false;
    const jobs = new Set(),
        watchers = new Map();
    function submit(p) {
        jobs.add(p);
        p.catch(fail).finally(() => jobs.delete(p));
    }
    const controls = [];
    const post = async (r, due, kind, turnId) => {
        const sid = r.id,
            from = now();
        const url = r.path + (kind === "start" ? "" : "/" + sid + (kind === "stop" ? "/stop" : "/messages"));
        const body =
            kind === "stop"
                ? { turnId }
                : {
                      mode: kind === "steer" ? "steer" : "followUp",
                      requestKey: uuid(),
                      content:
                          kind === "start"
                              ? "Review the repository and verify the latest changes."
                              : "Verify the latest checks and summarize.",
                      ...(kind === "start" ? { sessionId: sid, ...(r.deviceId ? { personal: true } : { workspaceId: r.workspaceId }) } : {}),
                  };
        const { data } = await request(origin, url, body, r.cookie);
        write("post", { sid, kind, due, from, status: data.status, turn: turnId });
        if (kind === "start") {
            if (r.grant) {
                await r.grant();
                granted(sid);
            }
            r.started = true;
            r.sentAt = now();
            if (r.listen && !closing) {
                const c = new AbortController();
                watchers.set(r, c);
                submit(watch(r, origin, write, c.signal));
            }
        }
    };
    async function reminder(r, due, fire) {
        const from = now();
        const at = new Date(Date.now() + Math.round(fire - from)).toISOString();
        await request(
            origin,
            r.path + "/" + r.id + "/schedules",
            { action: "create", name: "report-" + Math.round(fire), at, mode: "followUp", message: "Summarize the latest check." },
            r.cookie,
        );
        write("post", { sid: r.id, kind: "schedule", due, from, fire });
    }
    async function branch(r) {
        const path = r.path + "/" + r.id;
        const from = now();
        const { data } = await request(origin, path + "/messages", null, r.cookie);
        const answer = data.entries.find((e) => e.type === "assistant" && e.outcome === "complete");
        if (!answer) return;
        await request(origin, path + "/fork", { position: answer.position, sessionId: uuid() }, r.cookie);
        write("post", { sid: r.id, kind: "fork", from, due: from });
    }
    function schedule(start, measure, end) {
        const duration = end - start;
        for (const [i, r] of owners.entries()) {
            r.listen = rng() < viewers;
            r.fork = r.profile === "chat" && rng() < 0.18;
            if (!cfg.lifecycle && !cfg.burst && i < n && i % 10 === 0 && duration >= 45000)
                controls.push({ r, due: start + ramp + 6000, fire: start + duration * 0.68, kind: "schedule" });
            const due = i < n ? start + (ramp * (i + rng())) / n : measure + (1000 * (i - n)) / rate;
            controls.push({ r, due, kind: "start" });
            const chance = rng();
            if (cfg.burst || i >= n) continue;
            if (r.profile === "reminder") {
                if (end - measure >= 15000) {
                    for (const fraction of [0.2, 0.5, 0.8]) {
                        const fire = measure + (end - measure) * fraction;
                        controls.push({ r, due: Math.max(due + 1200, fire - 5000), fire, kind: "schedule" });
                    }
                }
                continue;
            }
            if (r.profile === "device") continue;
            if (chance < 0.28)
                controls.push({
                    r,
                    due: due + 2500 + rng() * duration * 0.55,
                    kind: chance < 0.17 ? "steer" : "followUp",
                });
            if (r.listen && rng() < 0.3) controls.push({ r, due: due + duration * 0.55, kind: "reconnect" });
            if (chance > 0.97 && r.profile !== "team" && i % 10 !== 0)
                controls.push({ r, due: due + duration * 0.4, kind: "stop" });
        }
        // A timed letter can open a Turn between the idle sample and the Fork transaction.
        for (const { kind, r } of controls)
            if (kind === "schedule" || kind === "steer" || kind === "followUp") r.fork = false;
        controls.sort((a, b) => a.due - b.due);
    }
    let offset = 0;
    function tick(busy) {
        while (offset < controls.length && controls[offset].due <= now()) {
            const { r, due, kind, fire } = controls[offset++];
            if (kind !== "start" && !r.started) {
                write("missed", { kind });
                continue;
            }
            if (kind === "schedule") {
                submit(reminder(r, due, fire));
                continue;
            }
            if (kind === "reconnect") {
                watchers.get(r)?.abort();
                const c = new AbortController();
                watchers.set(r, c);
                submit(watch(r, origin, write, c.signal));
                continue;
            }
            const turn = busy.get(r.id);
            if (kind === "stop" && !turn) {
                write("missed", { kind });
                continue;
            }
            submit(post(r, due, kind, turn));
        }
    }
    function refill(busy, checkedAt) {
        for (const r of owners) {
            if (!r.started || r.profile === "team" || r.profile === "reminder" || busy.has(r.id) || r.sending || checkedAt <= r.sentAt) continue;
            r.sending = true;
            const next = r.fork ? branch(r) : post(r, checkedAt, "resume");
            r.fork = false;
            submit(
                next.finally(() => {
                    r.sentAt = now();
                    r.sending = false;
                }),
            );
        }
    }
    return {
        schedule,
        tick,
        refill,
        async close() {
            closing = true;
            if (offset < controls.length) write("unsent", { count: controls.length - offset });
            for (const c of watchers.values()) c.abort();
            await Promise.allSettled(jobs);
        },
    };
}
