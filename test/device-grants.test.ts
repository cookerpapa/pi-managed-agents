import { randomUUID } from "node:crypto";
import { fauxAssistantMessage as answer, fauxToolCall as call } from "@earendil-works/pi-ai/providers/faux";
import type { Harness } from "@earendil-works/pi-durable";
import { Pool } from "pg";
import { afterEach, beforeEach, describe, expect, it } from "vitest";
import { provisionUser } from "../src/authentication.ts";
import { devices } from "../src/device-control.ts";
import { historyVersion } from "../src/history-edits.ts";
import { agentControl, createPlatformMailDelivery, listAgents, migratePostgres, PlatformMailbox,
    PostgresStorage, SessionLeases } from "../src/index.ts";
import { createOrganization, TenantControl } from "../src/tenant-control.ts";
import { context, openHarness } from "./fixtures/harness.ts";
import { drivePlatform } from "./fixtures/platform.ts";

const base = process.env.PMA_TEST_DATABASE_URL;
type Actor = { userId: string; tenantId: string };
describe.skipIf(!base)("account device grant boundaries", () => {
    let pool: Pool, admin: Pool, name: string, api: TenantControl;
    const network = { routes: {}, secret: randomUUID() };
    const control = (actor: Actor, input: Record<string, unknown>) => devices(pool, network, actor, input);
    const access = async () => (await pool.query(
        "SELECT session_id,mode,revision FROM pma_platform.device_access ORDER BY session_id")).rows;
    beforeEach(async () => {
        name = "grant_" + randomUUID().replaceAll("-", "");
        admin = new Pool({ connectionString: base });
        await admin.query("CREATE DATABASE " + name);
        const url = new URL(base!);
        url.pathname = "/" + name;
        pool = new Pool({ connectionString: url.href });
        await migratePostgres(pool);
        api = new TenantControl(pool, { agent: { model: { provider: "pma-test", modelId: "faux-1" } } });
    });
    afterEach(async () => {
        await pool.end();
        await admin.query("DROP DATABASE " + name);
        await admin.end();
    });

    async function account(username: string): Promise<Actor> {
        const { userId } = await provisionUser({ pool, secret: randomUUID(), origin: "https://example.test" },
            { username, password: randomUUID() });
        return { userId, tenantId: (await api.spaces(userId))[0].tenantId };
    }
    async function root(actor: Actor, personal = false) {
        const sessionId = randomUUID();
        await api.request(actor, "POST", ["sessions"], {
            sessionId, requestKey: randomUUID(), mode: "followUp", content: "start", personal,
        });
        const { workspaceId } = (await api.request(actor, "GET", ["sessions"], {}))
            .find((s: { sessionId: string }) => s.sessionId === sessionId);
        const pair = await control(actor, { action: "pair", name: "Debian" });
        if (!("id" in pair) || !pair.id) throw Error("Device invitation missing");
        const grant = { action: "grant", id: pair.id, sessionId, workspaceId, crossWorkspace: false };
        await expect(control(actor, grant)).rejects.toMatchObject({ status: 404 });
        await pool.query("UPDATE pma_platform.devices SET pair_until=NULL WHERE id=$1", [pair.id]);
        await expect(control(actor, { ...grant, workspaceId: undefined })).rejects.toMatchObject({ status: 409 });
        await control(actor, grant);
        return grant;
    }

    // Use the normal Pi delegation and mailbox paths to create both levels of the family.
    async function run(sessionId: string, child?: "fresh" | "branch") {
        const [lease] = await new SessionLeases(pool, 30000).claimBatch(1, [], sessionId);
        expect(lease.sessionId).toBe(sessionId);
        let harness: Harness;
        const delivery = createPlatformMailDelivery(new PlatformMailbox(pool), sessionId, () => harness, lease);
        const h = await openHarness(await PostgresStorage.open(pool, sessionId, lease), {
            subagents: agentControl(pool, lease), extensions: [delivery.extension],
        });
        harness = h.harness;
        try {
            await drivePlatform(harness, context, { pool, sessionId });
            harness.observeCommits({ advance: delivery.observe, end() {} });
            h.faux.setResponses([
                ...(child ? [answer(call("subagent", { name: child, context: child, task: "test" }), { stopReason: "toolUse" })] : []),
                answer("done"),
            ]);
            await delivery.start(context, false);
            harness.resume();
            await harness.waitForIdle(context);
            return lease;
        } finally {
            await harness.close(context);
        }
    }

    it("reads device lists and approval counts while membership and root rows are locked", async () => {
        const actor = await account("reader");
        const { sessionId } = await root(actor, true);
        const locked = await pool.connect();
        const reader = new Pool({ ...pool.options, options: "-c lock_timeout=250" });
        try {
            await locked.query("BEGIN");
            await locked.query("SELECT FROM pma_platform.tenant_members FOR UPDATE");
            await locked.query("SELECT FROM pma_platform.sessions WHERE session_id=$1 FOR UPDATE", [sessionId]);
            const list = { action: "list", sessionId };
            expect(await devices(reader, network, actor, list)).toMatchObject({
                rootSessionId: sessionId, devices: [{ name: "Debian", mode: "full" }],
            });
            expect(await devices(reader, network, actor, { ...list, approvalsOnly: true })).toEqual({ approvalCount: 0 });
        } finally {
            await locked.query("ROLLBACK");
            locked.release();
            await reader.end();
        }
    });

    it("freezes per-session environment selection for a whole Turn and preserves user choices on upgrade", async () => {
        const owner = await account("owner");
        const { sessionId } = await root(owner);
        const endpoint = ["sessions", sessionId, "environment-selection"];
        const set = (enabled: boolean) => api.request(owner, "POST", endpoint, { enabled });
        const list = () => control(owner, { action: "list", sessionId });
        const grants = await access();
        await expect(list()).resolves.toMatchObject({ environmentSelection: false });
        await expect(set(true)).rejects.toMatchObject({ status: 409 });
        await expect(run(sessionId)).resolves.toMatchObject({ environmentSelection: false });

        const personal = await root(owner, true);
        await expect(run(personal.sessionId)).resolves.toMatchObject({ environmentSelection: true });
        await pool.query("ALTER TABLE pma_platform.sessions DROP COLUMN environment_selection");
        await migratePostgres(pool);
        await expect(list()).resolves.toMatchObject({ environmentSelection: false });
        await expect(control(owner, { action: "list", sessionId: personal.sessionId }))
            .resolves.toMatchObject({ environmentSelection: true });
        await expect(api.request(owner, "POST", endpoint, { enabled: "yes" })).rejects.toMatchObject({ status: 400 });
        await expect(set(true)).resolves.toEqual({ environmentSelection: true });
        await api.request(owner, "POST", ["sessions", personal.sessionId, "environment-selection"], { enabled: false });
        await migratePostgres(pool);
        await expect(list()).resolves.toMatchObject({ environmentSelection: true });
        await expect(control(owner, { action: "list", sessionId: personal.sessionId }))
            .resolves.toMatchObject({ environmentSelection: false });
        expect((await access()).filter(g => g.session_id === sessionId)).toEqual(grants);

        await api.request(owner, "POST", ["sessions", sessionId, "messages"], {
            requestKey: randomUUID(), mode: "steer", content: "next Turn",
        });
        const [claim] = await new SessionLeases(pool, 30000).claimBatch(1);
        expect(claim).toMatchObject({ sessionId, environmentSelection: true, scheduleEnabled: false });
        await expect(set(false)).rejects.toMatchObject({ status: 409 });
    }, 15000);

    it("shares a Personal grant down the tree, isolates a fork and invalidates stale updates", async () => {
        const owner = await account("alice");
        const grant = await root(owner, true);
        const [{ revision }] = await access();
        await expect(run(grant.sessionId, "branch")).resolves.toMatchObject({ environmentSelection: true });
        const [child] = await listAgents(pool, grant.sessionId);
        await expect(run(child.sessionId, "fresh")).resolves.toMatchObject({ environmentSelection: false });
        const leaf = (await listAgents(pool, grant.sessionId)).find(a => a.parentSessionId === child.sessionId)!;
        await run(leaf.sessionId);
        const fork = randomUUID();
        const { rows: [last] } = await pool.query("SELECT max(id) AS id FROM pi_durable.entries WHERE session_id=$1", [grant.sessionId]);
        await api.request(owner, "POST", ["sessions", grant.sessionId, "fork"], { sessionId: fork, position: Number(last.id) });
        const members = [grant.sessionId, child.sessionId, leaf.sessionId].sort();
        expect(await access()).toEqual(members.map(session_id => ({session_id, mode: "full", revision})));
        expect((await pool.query("SELECT FROM pma_platform.device_grants")).rowCount).toBe(1);
        await expect(control(owner, { action: "list", sessionId: fork })).resolves
            .toMatchObject({ environmentSelection: false, devices: [{ mode: null, revision: null }] });
        await expect(control(owner, { action: "list", sessionId: leaf.sessionId })).resolves
            .toMatchObject({ rootSessionId: grant.sessionId, personal: true, environmentSelection: false,
                devices: [{ mode: "full", revision }] });
        await api.request(owner, "POST", ["sessions", leaf.sessionId, "environment-selection"], { enabled: true });
        await expect(control(owner, { action: "list", sessionId: child.sessionId })).resolves
            .toMatchObject({ environmentSelection: false });

        const change = { ...grant, sessionId: leaf.sessionId, revision, mode: "read" };
        await control(owner, change);
        const [{ revision: updated }] = await access();
        expect(updated).not.toBe(revision);
        await expect(control(owner, change)).rejects.toMatchObject({ status: 409 });
        await expect(control(owner, { ...change, action: "ungrant" })).rejects.toMatchObject({ status: 409 });
        expect(await access()).toEqual(members.map(session_id => ({session_id, mode: "read", revision: updated})));

        const other = await api.request(owner, "POST", ["workspaces"], { name: "Other" });
        await api.request(owner, "POST", ["sessions", leaf.sessionId, "workspace"], { workspaceId: other.workspaceId });
        expect((await access()).map(r => r.session_id)).toEqual([grant.sessionId, child.sessionId].sort());
        await api.request(owner, "POST", ["sessions", grant.sessionId, "workspace"], { workspaceId: other.workspaceId });
        expect((await access()).map(r => r.session_id)).toEqual([child.sessionId]);
        await expect(control(owner, { ...grant, revision: updated, crossWorkspace: true })).rejects.toMatchObject({ status: 409 });
        await control(owner, { ...grant, workspaceId: other.workspaceId, revision: updated, crossWorkspace: true, mode: "ask" });
        expect((await access()).map(r => r.session_id)).toEqual(members);
        const [{ revision: shared }] = await access();
        await control(owner, { ...grant, action: "ungrant", revision: shared });
        expect(await access()).toEqual([]);
        await control(owner, { ...grant, workspaceId: other.workspaceId });
        await api.request(owner, "POST", ["sessions", grant.sessionId, "delete"], {
            requestKey: randomUUID(), revision: await historyVersion(pool, grant.sessionId),
        });
        expect((await pool.query("SELECT FROM pma_platform.device_grants")).rowCount).toBe(0);
        await expect(control(owner, { action: "list", sessionId: fork })).resolves.toMatchObject({ devices: [{ mode: null }] });
    }, 15000);

    it("limits a coding grant to its member and tenant and removes access with the device", async () => {
        const alice = await account("owner"), bob = await account("guest");
        const { tenantId } = await createOrganization(pool, alice.userId, "Team");
        const admin = { ...alice, tenantId }, member = { ...bob, tenantId };
        const membership = ["members", bob.userId];
        await api.request(admin, "POST", [...membership, "add"], {});
        const grant = await root(member);
        expect(await access()).toMatchObject([{ session_id: grant.sessionId, mode: "read" }]);
        for (const other of [admin, bob]) {
            await expect(control(other, { action: "list" })).resolves.toMatchObject({ devices: [] });
            await expect(api.request(other, "POST", ["sessions", grant.sessionId, "environment-selection"],
                { enabled: true })).rejects.toMatchObject({ status: 404 });
            await expect(control(other, { ...grant, mode: "full" })).rejects.toMatchObject({ status: 404 });
            const sessionId = randomUUID();
            const [home] = await api.request(other, "GET", ["workspaces"], {});
            await api.request(other, "POST", ["sessions"], {
                sessionId, requestKey: randomUUID(), mode: "steer", content: "different root",
            });
            await expect(control(other, { ...grant, sessionId, workspaceId: home.workspaceId })).rejects.toMatchObject({ status: 404 });
            await expect(control(other, { action: "remove", id: grant.id })).rejects.toMatchObject({ status: 404 });
        }
        await api.request(admin, "POST", [...membership, "disable"], {});
        expect(await access()).toEqual([]);
        await expect(control(member, {action: "list"})).rejects.toMatchObject({ status: 403 });
        await api.request(admin, "POST", [...membership, "enable"], {});
        await control(member, {action: "remove", id: grant.id});
        expect((await pool.query("SELECT FROM pma_platform.device_grants")).rowCount).toBe(0);
        expect(await access()).toEqual([]);
    });
});
