CREATE OR REPLACE FUNCTION pma_platform.expire_sandbox_uses(batch integer DEFAULT 128)
RETURNS TABLE(target uuid, action text) LANGUAGE plpgsql AS $$
DECLARE a record;
BEGIN
    PERFORM set_config('synchronous_commit','on',true);
    IF batch IS NULL OR batch<1 OR batch>1024 THEN RAISE EXCEPTION 'invalid batch size'; END IF;
    FOR a IN
        WITH due AS MATERIALIZED (
           SELECT u.turn_id,u.allocation_id FROM pma_platform.sandbox_turn_uses u
           WHERE u.release_at<=statement_timestamp() ORDER BY u.release_at,u.allocation_id LIMIT batch
        ), grouped AS (
           SELECT allocation_id,array_agg(turn_id) AS ids FROM due GROUP BY allocation_id
        )
        SELECT x.allocation_id,x.phase,g.ids FROM grouped g
        JOIN pma_platform.workspace_allocations x ON x.allocation_id=g.allocation_id
        ORDER BY x.allocation_id FOR UPDATE OF x SKIP LOCKED
    LOOP
        -- Keep the final deadlines visible to the retirement trigger until the state changes.
        IF EXISTS(SELECT FROM pma_platform.sandbox_turn_uses WHERE allocation_id=a.allocation_id
            AND (turn_id<>ALL(a.ids) OR release_at IS NULL OR release_at>statement_timestamp())) THEN
            action:='kept';
        ELSIF a.phase='reserved' THEN
            DELETE FROM pma_platform.workspace_allocations WHERE allocation_id=a.allocation_id;
            action:='cancelled';
        ELSE
            UPDATE pma_platform.workspace_allocations SET phase='retiring' WHERE allocation_id=a.allocation_id;
            action:='retiring';
        END IF;
        DELETE FROM pma_platform.sandbox_turn_uses WHERE turn_id=ANY(a.ids)
            AND allocation_id=a.allocation_id AND release_at<=statement_timestamp();
        target:=a.allocation_id;
        RETURN NEXT;
    END LOOP;
END $$;

CREATE TABLE pma_platform.sandbox_service_periods (
    allocation_id uuid NOT NULL,
    started_at timestamptz NOT NULL,
    ended_at timestamptz,
    end_reason text,
    tenant_id uuid NOT NULL,
    user_id uuid NOT NULL,
    workspace_id text NOT NULL,
    backend_id text NOT NULL,
    cpu_milli integer CHECK (cpu_milli>0),
    memory_mib integer CHECK (memory_mib>0),
    price jsonb,
    PRIMARY KEY (allocation_id,started_at),
    CHECK ((ended_at IS NULL)=(end_reason IS NULL) AND ended_at>=started_at)
);
CREATE UNIQUE INDEX sandbox_open_period ON pma_platform.sandbox_service_periods(allocation_id)
    WHERE ended_at IS NULL;
CREATE INDEX sandbox_periods_by_tenant ON pma_platform.sandbox_service_periods(tenant_id,started_at);

CREATE FUNCTION pma_platform.sandbox_deadline(a uuid) RETURNS timestamptz LANGUAGE sql STABLE AS $$
    SELECT CASE WHEN count(*)=count(release_at) THEN max(release_at) END
    FROM pma_platform.sandbox_turn_uses WHERE allocation_id=a
$$;

-- Supply the verified provider snapshot only to this activation, including recovery from a recheck.
CREATE FUNCTION pma_platform.activate_sandbox(a uuid, instance text, backend text, check_id uuid, spec jsonb)
RETURNS boolean LANGUAGE plpgsql AS $$
BEGIN
    PERFORM set_config('pma.sandbox_spec',spec::text,true);
    UPDATE pma_platform.workspace_allocations SET phase='ready',recheck_id=NULL
        WHERE allocation_id=a AND backend_id=backend AND instance_id=instance
        AND phase IN ('starting','ready') AND recheck_id IS NOT DISTINCT FROM check_id;
    RETURN FOUND;
END $$;

CREATE FUNCTION pma_platform.record_sandbox_service() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    available boolean := TG_OP<>'DELETE' AND NEW.phase='ready' AND NEW.recheck_id IS NULL;
    was_available boolean := OLD.phase='ready' AND OLD.recheck_id IS NULL;
    at_time timestamptz := clock_timestamp();
    deadline timestamptz;
    deleted timestamptz;
    spec jsonb;
BEGIN
    IF available=was_available THEN RETURN NULL; END IF;
    IF available THEN
        spec:=nullif(current_setting('pma.sandbox_spec',true),'')::jsonb;
        INSERT INTO pma_platform.sandbox_service_periods
            (allocation_id,started_at,tenant_id,user_id,workspace_id,backend_id,cpu_milli,memory_mib,price)
        SELECT NEW.allocation_id,at_time,w.tenant_id,w.assigned_user_id,w.workspace_id,NEW.backend_id,
            (spec->>'cpuMilli')::integer,(spec->>'memoryMib')::integer,spec->'price'
        FROM pma_platform.workspaces w WHERE w.workspace_id=NEW.workspace_id;
    ELSE
        deadline:=pma_platform.sandbox_deadline(OLD.allocation_id);
        SELECT deleted_at INTO deleted FROM pma_platform.workspaces WHERE workspace_id=OLD.workspace_id;
        UPDATE pma_platform.sandbox_service_periods
        SET ended_at=greatest(started_at,least(at_time,deadline,deleted)),
            end_reason=CASE
                WHEN deadline<=least(at_time,deleted) THEN 'idle'
                WHEN deleted IS NOT NULL THEN 'deleted'
                WHEN TG_OP='DELETE' OR NEW.recheck_id IS NOT NULL THEN 'unavailable'
                ELSE 'manual' END
        WHERE allocation_id=OLD.allocation_id AND ended_at IS NULL;
    END IF;
    RETURN NULL;
END $$;
CREATE TRIGGER record_sandbox_service AFTER UPDATE OF phase,recheck_id OR DELETE
    ON pma_platform.workspace_allocations FOR EACH ROW EXECUTE FUNCTION pma_platform.record_sandbox_service();

-- Report only the intersection with the requested interval. A delayed sweep cannot extend an idle estimate.
CREATE FUNCTION pma_platform.sandbox_usage(tenant uuid, since_at timestamptz, until_at timestamptz,
    owner_id uuid DEFAULT NULL, workspace text DEFAULT NULL, allocation uuid DEFAULT NULL)
RETURNS TABLE(allocation_id uuid,workspace_id text,backend_id text,revision text,
              seconds numeric,vcpu_hours numeric,gib_hours numeric,estimated_usd numeric)
LANGUAGE sql STABLE AS $$
    WITH periods AS (
        SELECT p.*, greatest(p.started_at,since_at) AS lo,
          least(until_at,statement_timestamp(),coalesce(p.ended_at,pma_platform.sandbox_deadline(p.allocation_id))) AS hi
        FROM pma_platform.sandbox_service_periods p
        WHERE p.tenant_id=tenant AND (owner_id IS NULL OR p.user_id=owner_id)
          AND (workspace IS NULL OR p.workspace_id=workspace)
          AND (allocation IS NULL OR p.allocation_id=allocation)
          AND p.started_at<until_at AND (p.ended_at IS NULL OR p.ended_at>since_at)
    ), elapsed AS (
        SELECT p.*,extract(epoch FROM hi-lo) AS duration FROM periods p WHERE hi>lo
    )
    SELECT p.allocation_id,p.workspace_id,p.backend_id,p.price->>'revision',duration,
        duration*cpu_milli/3600000, duration*memory_mib/3686400,
        duration*((price->>'vcpuHour')::numeric*cpu_milli/1000+
                  (price->>'gibHour')::numeric*memory_mib/1024)/3600
    FROM elapsed p
$$;
