import { readFile } from "node:fs/promises";
import { DatabaseError, type Pool, type PoolClient } from "pg";

export type SqlValue = string | number | boolean | null | readonly number[];

/** All storage queries bind the physical Pi Session as their first parameter. */
export class SessionQueries {
    private readonly connection: Pool | PoolClient;
    private readonly sessionId: string;

    constructor(connection: Pool | PoolClient, sessionId: string) {
        this.connection = connection;
        this.sessionId = sessionId;
    }

    async all<T extends object>(sql: string, ...values: SqlValue[]): Promise<T[]> {
        return (await this.connection.query<T>(sql, [this.sessionId, ...values])).rows;
    }

    async get<T extends object>(sql: string, ...values: SqlValue[]): Promise<T | undefined> {
        return (await this.all<T>(sql, ...values))[0];
    }

    async run(sql: string, ...values: SqlValue[]): Promise<void> {
        await this.all(sql, ...values);
    }
}

export class ProjectionLockTimeout extends Error {}

function projectionTimeout(error: unknown): boolean {
    return error instanceof DatabaseError && error.severity === "ERROR" && error.code === "55P03";
}

export async function inTransaction<T>(
    pool: Pool,
    mode: "write" | "snapshot" | "projection",
    work: (client: PoolClient) => Promise<T>,
): Promise<T> {
    const client = await pool.connect();
    let discard = false;
    // PG can terminate an idle transaction between two queries on a checked-out client.
    let disconnected: Error | undefined;
    const lost = (error: Error) => { disconnected ??= error; };
    client.on("error", lost);
    try {
        try {
            await client.query(mode === "snapshot" ? "BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY" : "BEGIN");
        } catch (error) {
            discard = true;
            throw error;
        }
        let result: T;
        try {
            if (mode === "write") await client.query("SET LOCAL synchronous_commit = on");
            if (mode === "projection") await client.query(
                "SET LOCAL synchronous_commit = off; SET LOCAL pma.projecting = 'on'; SET LOCAL lock_timeout = '2s'; SET LOCAL statement_timeout = '10s'",
            );
            result = await work(client);
        } catch (error) {
            if (disconnected) throw disconnected;
            try {
                await client.query("ROLLBACK");
            } catch (rollbackError) {
                discard = true;
                throw new AggregateError([error, rollbackError], "PostgreSQL rollback failed");
            }
            if (mode === "projection" && !disconnected && projectionTimeout(error)) {
                throw new ProjectionLockTimeout("Projection rolled back on lock timeout", { cause: error });
            }
            throw error;
        }
        if (disconnected) throw disconnected;
        try {
            await client.query("COMMIT");
        } catch (error) {
            discard = true;
            // Deferred triggers and NOTIFY acquire locks during COMMIT. A server ERROR
            // here aborts the transaction. A missing reply gives no such guarantee.
            if (mode === "projection" && !disconnected && projectionTimeout(error)) {
                throw new ProjectionLockTimeout("Projection commit rejected on lock timeout", { cause: error });
            }
            throw new Error("PostgreSQL commit outcome is uncertain", { cause: error });
        }
        return result;
    } finally {
        client.off("error", lost);
        client.release(discard || !!disconnected);
    }
}

const runtimeContract = 1;

export async function checkPostgres(pool: Pool): Promise<void> {
    try {
        const { rows: [row] } = await pool.query("SELECT pma_platform.runtime_contract() AS version");
        if (row.version === runtimeContract) return;
    } catch (error) {
        if (!["42883", "3F000"].includes((error as { code: string }).code)) throw error;
    }
    throw Error("Database contract mismatch. Run node src/main.ts migrate with the matching release.");
}

export async function migratePostgres(pool: Pool): Promise<void> {
    await inTransaction(pool, "write", async (client) => {
        await client.query("SELECT pg_advisory_xact_lock(795281, 1)");
        const install = async (...names: string[]) => {
            for (const name of names) {
                await client.query(await readFile(new URL(`./${name}.sql`, import.meta.url), "utf8"));
            }
        };
        const { rows: [schema] } = await client.query<{
            fresh: boolean; managed: boolean; manual_compaction: boolean; schedules: boolean;
            mcp: boolean; tree: boolean; agentCommands: boolean; active_turn_index: boolean;
            dispatch: boolean; delayed_reply: boolean; tool_lookup: boolean; legacy_dispatch: boolean; sandboxes: boolean; sandbox_periods: boolean; legacy_sandbox_type: boolean;
            commandState: boolean; turn_model: boolean; queue_index: boolean; history_indexes: boolean;
            task_index: boolean; session_events: boolean; sleeping: boolean; single_reservation: boolean;
            legacy_input: boolean; legacy_draft_start: boolean; stop_settlement: boolean; pause_id: boolean; native_fields: boolean;
        }>(`
            SELECT NOT EXISTS (
                    SELECT FROM pg_class WHERE relnamespace IN (to_regnamespace('pi_durable'),
                        to_regnamespace('pma_platform'),to_regnamespace('pma_auth')) AND relkind IN ('r','p')
                ) AS fresh,
                to_regclass('pma_platform.sessions') IS NOT NULL
                    AND to_regclass('pma_platform.turns') IS NOT NULL
                    AND to_regclass('pma_platform.session_fencing') IS NOT NULL
                    AND to_regclass('pma_platform.tool_operations') IS NOT NULL
                    AND to_regclass('pma_platform.history_edits') IS NOT NULL
                    AND to_regclass('pi_durable.projection_offsets') IS NOT NULL AS managed,
                to_regprocedure('pma_platform.settle_stopped_turn(uuid,uuid,bigint,uuid,bigint[])') IS NOT NULL AS stop_settlement,
                EXISTS (SELECT FROM pg_attribute WHERE attrelid=to_regclass('pma_platform.sessions')
                    AND attname='pause_id' AND NOT attisdropped) AS pause_id,
                to_regclass('pma_platform.schedules') IS NOT NULL AS schedules,
                to_regprocedure('pma_platform.agent_path(uuid)') IS NOT NULL AS tree,
                to_regprocedure('pma_platform.apply_agent_command(uuid,bigint,uuid)') IS NOT NULL AS "agentCommands",
                to_regclass('pma_platform.mcp_grants') IS NOT NULL AS mcp,
                EXISTS (SELECT FROM pg_attribute WHERE attrelid=to_regclass('pma_platform.turns')
                    AND attname='manual_compaction' AND NOT attisdropped) AS manual_compaction,
                EXISTS(SELECT FROM pg_index WHERE indrelid=to_regclass('pma_platform.turns')
                    AND indexrelid=to_regclass('pma_platform.platform_turns_one_active')
                    AND indisvalid AND indisunique AND indnkeyatts=1
                    AND pg_get_indexdef(indexrelid,1,true)='session_id'
                    AND pg_get_expr(indpred,indrelid,true)=
                        $pred$state = ANY (ARRAY['queued'::text, 'running'::text, 'sleeping'::text])$pred$) AS active_turn_index,
                to_regprocedure('pma_platform.find_tool_operation(uuid,bigint,uuid)') IS NOT NULL AS tool_lookup,
                to_regprocedure('pma_platform.save_delayed_reply(uuid,bigint,uuid,bigint,timestamptz,bytea,uuid,text)') IS NOT NULL AS delayed_reply,
                to_regprocedure('pma_platform.prepare_sandbox(uuid,bigint,uuid,text,uuid)') IS NOT NULL AS dispatch,
                to_regprocedure('pma_platform.check_sandbox_dispatch(uuid,bigint,uuid,bigint,uuid,timestamptz,bytea,text,uuid,uuid)')
                    IS NOT NULL AS legacy_dispatch,
                to_regclass('pma_platform.workspace_allocations') IS NOT NULL AS sandboxes,
                to_regclass('pma_platform.sandbox_service_periods') IS NOT NULL AS sandbox_periods,
                EXISTS(SELECT FROM pg_attribute WHERE attrelid=to_regclass('pma_platform.sessions')
                    AND attname='sandbox_type' AND NOT attisdropped) AS legacy_sandbox_type,
                EXISTS (SELECT FROM pg_attribute WHERE attrelid=to_regclass('pma_platform.tool_operations')
                    AND attname='state' AND NOT attisdropped) AS "commandState",
                EXISTS(SELECT 1 FROM pg_attribute WHERE attrelid=to_regclass('pma_platform.turns')
                       AND attname='model_snapshot' AND NOT attisdropped) AS turn_model,
                to_regclass('pma_platform.platform_turns_queued') IS NOT NULL
                    AND to_regclass('pma_platform.platform_turns_claimable') IS NULL AS queue_index,
                (SELECT count(*)=6 FROM pg_index i JOIN pg_class c ON c.oid=i.indexrelid
                 WHERE c.relnamespace=to_regnamespace('pi_durable') AND i.indisvalid AND i.indpred IS NOT NULL
                   AND c.relname IN ('conversations_by_owner_conversation','conversations_by_owner_task',
                                     'entries_by_conversation','submissions_by_conversation',
                                     'submissions_by_status','document_revisions_by_kind')) AS history_indexes,
                to_regclass('pi_durable.tasks_active') IS NOT NULL
                    AND to_regclass('pi_durable.tasks_by_status') IS NULL
                    AND to_regclass('pi_durable.tasks_by_conversation') IS NULL
                    AND to_regclass('pi_durable.tasks_by_kind') IS NULL
                    AND to_regclass('pi_durable.tasks_by_abort_requested') IS NULL
                    AND to_regclass('pi_durable.tasks_by_background') IS NULL AS task_index,
                to_regclass('pma_platform.platform_messages_one_sending') IS NOT NULL AS single_reservation,
                EXISTS(SELECT 1 FROM pg_constraint WHERE conrelid=to_regclass('pi_durable.tasks')
                    AND conname='tasks_status_check' AND strpos(pg_get_constraintdef(oid), '''sleeping''')>0) AS sleeping,
                to_regprocedure('pma_platform.mail_entry_id(text)') IS NOT NULL AS session_events,
                to_regprocedure('pma_platform.native_metadata(text)') IS NOT NULL AS native_fields,
                EXISTS(SELECT 1 FROM pg_attribute
                    WHERE attrelid=to_regclass('pi_durable.documents') AND attname='kafka_draft_start'
                      AND NOT attisdropped) AS legacy_draft_start,
                EXISTS(SELECT 1 FROM pg_constraint
                    WHERE conrelid=to_regclass('pma_platform.user_or_agent_messages')
                      AND conname='user_or_agent_messages_mode_check'
                      AND strpos(pg_get_constraintdef(oid), '''input''')>0) AS legacy_input
        `);
        if (!schema.fresh && (!schema.managed || !schema.active_turn_index)) {
            throw new Error("Unsupported or partial Pi database. See docs/runtime.md before upgrading a pre-tenant installation.");
        }
        if (schema.fresh) {
            await install("schema", "auth-schema", "tenants", "history-ranges", "turn-leases");
        } else {
            await install("turn-lease-check");
            if (!schema.pause_id) await install("pause-upgrade");
        }
        if (!schema.stop_settlement) await install("fence-projection");
        if (!schema.fresh && !schema.sleeping) await client.query(`
            ALTER TABLE pi_durable.tasks DROP CONSTRAINT tasks_status_check,
            ADD CONSTRAINT tasks_status_check CHECK (status IN ('pending','running','waiting','sleeping','completing','terminal'));
        `);
        if (!schema.fresh && !schema.task_index) await client.query(`
            CREATE INDEX IF NOT EXISTS tasks_active
                ON pi_durable.tasks (session_id, status, id) WHERE status <> 'terminal';
            DROP INDEX IF EXISTS pi_durable.tasks_by_status, pi_durable.tasks_by_conversation,
                pi_durable.tasks_by_kind, pi_durable.tasks_by_abort_requested, pi_durable.tasks_by_background;
        `);
        if (schema.legacy_input) await client.query(`
            ALTER TABLE pma_platform.user_or_agent_messages DROP CONSTRAINT user_or_agent_messages_mode_check;
            UPDATE pma_platform.user_or_agent_messages SET mode='followUp' WHERE mode='input';
            ALTER TABLE pma_platform.user_or_agent_messages ADD CONSTRAINT user_or_agent_messages_mode_check
                CHECK(mode IN ('steer','followUp'));
        `);
        if (schema.legacy_draft_start) await client.query("ALTER TABLE pi_durable.documents DROP COLUMN kafka_draft_start");
        if (!schema.sleeping) await install("document-delta");
        if (schema.turn_model) await client.query(`
            ALTER TABLE pma_platform.sessions RENAME COLUMN desired_model TO desired_agent;
            UPDATE pma_platform.sessions SET desired_agent=jsonb_build_object('model',desired_agent);
            ALTER TABLE pma_platform.turns DROP COLUMN model_snapshot;
        `);
        if (!schema.history_indexes) await install("history-indexes");

        const upgradeCommands = !schema.commandState || !schema.agentCommands || !schema.tree;
        const upgradeDispatch = !schema.delayed_reply || !schema.dispatch || !schema.sandboxes || schema.legacy_dispatch;
        if (!schema.fresh && (upgradeCommands || (schema.sandboxes && upgradeDispatch))) await client.query(`
            LOCK TABLE pma_platform.turns IN SHARE ROW EXCLUSIVE MODE;
            DO $$ BEGIN
                IF EXISTS (SELECT FROM pma_platform.turns WHERE state IN ('queued','running','sleeping') OR lease_id IS NOT NULL)
                    OR EXISTS (SELECT FROM pma_platform.session_fencing WHERE epoch_reserved)
                    OR EXISTS (SELECT FROM pma_platform.history_edits WHERE finished_at IS NULL)
                    OR EXISTS (SELECT FROM pma_platform.tool_operations)
                THEN RAISE EXCEPTION 'Drain Turns, outstanding jobs, fences and edits before switching tool delivery'; END IF;
            END $$;
        `);
        if (!schema.schedules || !schema.pause_id) await install("schedules");
        if (!schema.tree) await install("agent-tree");
        await install("native-fields", "turn-locks", "turn-parking");
        if (upgradeCommands || !schema.session_events) await install("turn-stop");
        await install("history-gaps", "history-edits");
        await client.query(`CREATE INDEX IF NOT EXISTS history_gc_pending
            ON pma_platform.history_edits(finished_at,request_id,session_id)
            WHERE finished_at IS NOT NULL AND cardinality(gc_sources)>0`);
        if (schema.fresh) await client.query(`
            CREATE TRIGGER guard_history_link BEFORE UPDATE OR DELETE ON pma_platform.history_links
                FOR EACH ROW EXECUTE FUNCTION pma_platform.guard_history_link()
        `);
        await client.query(`CREATE INDEX IF NOT EXISTS user_mail_activity
            ON pma_platform.user_or_agent_messages(session_id, created_at, id)
            WHERE source='user' AND content IS NOT NULL AND state<>'withdrawn'`);
        if (schema.fresh || schema.legacy_sandbox_type) await install("workspace-choice");
        if (!schema.commandState) await install("tool-operations");
        if (!schema.fresh && !schema.manual_compaction) {
            await client.query(`
                ALTER TABLE pma_platform.sessions ADD COLUMN display_title text CHECK(length(display_title) BETWEEN 1 AND 96),
                    ADD COLUMN sidebar text NOT NULL DEFAULT 'normal' CHECK(sidebar IN ('normal','pinned','archived'));
                ALTER TABLE pma_platform.turns ADD COLUMN manual_compaction boolean NOT NULL DEFAULT false;
                DROP FUNCTION IF EXISTS pma_platform.claim_turns(integer,uuid[],uuid,text,bigint);
            `);
        }
        await install("personal", "claim-turns", "worker-queries");
        if (!schema.mcp) await install("mcp");
        if (!schema.sandboxes) await install("sandbox");
        if (!schema.sandbox_periods) await install("sandbox-periods");
        await install("sandbox-expiry", "bind-workspace", "prepare-sandbox");
        if (!schema.tool_lookup || !schema.commandState) await install("tool-lookup");
        if (!schema.native_fields || !schema.tool_lookup || !schema.commandState || upgradeDispatch)
            await install("tool-admission", "delayed-reply");
        if (!schema.pause_id) await install("turn-continue");
        if (!schema.pause_id || schema.turn_model) await install("turn-admission");
        if (!schema.queue_index) await client.query(`
            CREATE INDEX IF NOT EXISTS platform_turns_queued
                ON pma_platform.turns (created_at, session_id) WHERE state='queued';
            DROP INDEX IF EXISTS pma_platform.platform_turns_claimable;
        `);
        await install("turn-lease-expiry", "mail-admission");
        if (schema.single_reservation) {
            await client.query(`
                DROP INDEX pma_platform.platform_messages_one_sending;
                UPDATE pma_platform.user_or_agent_messages m SET state='sending'
                FROM pi_durable.submissions s
                WHERE s.status='queued' AND m.state='handed_off'
                  AND s.session_id=m.session_id AND s.conversation_id=1
                  AND s.request_id=to_json('platform-mail:' || m.id::text)::text
            `);
        }
        if (!schema.pause_id || !schema.stop_settlement || !schema.manual_compaction || !schema.commandState || !schema.session_events || !schema.sleeping || schema.single_reservation) {
            await install("turn-settlement");
        }
        if (schema.single_reservation) {
            await client.query(`SELECT pma_platform.open_next_turn(session_id)
                FROM (SELECT DISTINCT session_id FROM pma_platform.user_or_agent_messages WHERE state IN ('pending','sending')) waiting`);
        }
        if (!schema.fresh && (!schema.stop_settlement || !schema.pause_id)) await install("stop-recovery");
        if (upgradeCommands && !schema.fresh) await client.query(`
            ALTER TABLE pma_platform.user_or_agent_messages DROP CONSTRAINT IF EXISTS user_or_agent_messages_source_check;
            ALTER TABLE pma_platform.user_or_agent_messages ADD CONSTRAINT user_or_agent_messages_source_check
                CHECK (source IN ('user','agent','schedule','system'));
            DROP TRIGGER IF EXISTS route_agent_result ON pi_durable.entries;
            DROP FUNCTION IF EXISTS pma_platform.route_agent_result();
            DROP FUNCTION IF EXISTS pma_platform.run_agent_tool(uuid,bigint,jsonb,bigint,uuid,json);
        `);
        await install("agent-routing", "devices", "stream-revocation");
        if (schema.fresh) await install("native-projection");
        await client.query(`CREATE OR REPLACE FUNCTION pma_platform.runtime_contract()
            RETURNS integer LANGUAGE sql IMMUTABLE AS $$ SELECT ${runtimeContract} $$`);
    });
}
