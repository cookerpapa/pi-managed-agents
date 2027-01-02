CREATE TABLE IF NOT EXISTS pma_platform.devices (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id uuid NOT NULL,
    user_id uuid NOT NULL,
    name text NOT NULL CHECK(length(name) BETWEEN 1 AND 64),
    credential_hash bytea NOT NULL CHECK(octet_length(credential_hash)=32),
    pair_until timestamptz,
    writable boolean NOT NULL DEFAULT false,
    gateway_id text,
    connection_id uuid,
    CHECK ((gateway_id IS NULL)=(connection_id IS NULL)),
    CHECK (pair_until IS NULL OR connection_id IS NULL),
    FOREIGN KEY(tenant_id,user_id) REFERENCES pma_platform.tenant_members(tenant_id,user_id)
);
ALTER TABLE pma_platform.devices ADD COLUMN IF NOT EXISTS development boolean NOT NULL DEFAULT false;
ALTER TABLE pma_platform.devices ADD COLUMN IF NOT EXISTS actions jsonb NOT NULL DEFAULT '[]';
ALTER TABLE pma_platform.devices ADD COLUMN IF NOT EXISTS host_mcp boolean NOT NULL DEFAULT false;
DO $$
DECLARE previous name;
BEGIN
    IF NOT EXISTS (SELECT FROM pg_constraint WHERE conrelid='pma_platform.devices'::regclass AND conname='device_capabilities') THEN
        SELECT conname INTO previous FROM pg_constraint WHERE conrelid='pma_platform.devices'::regclass
            AND contype='c' AND pg_get_constraintdef(oid) LIKE '%jsonb_array_length(actions)%';
        IF FOUND THEN EXECUTE format('ALTER TABLE pma_platform.devices DROP CONSTRAINT %I', previous); END IF;
        ALTER TABLE pma_platform.devices ADD CONSTRAINT device_capabilities CHECK (
            jsonb_typeof(actions)='array' AND
            CASE WHEN actions='[]'::jsonb THEN NOT host_mcp ELSE NOT writable AND NOT development END);
    END IF;
END $$;
CREATE INDEX IF NOT EXISTS devices_owner ON pma_platform.devices(tenant_id,user_id);
CREATE UNIQUE INDEX IF NOT EXISTS device_connections ON pma_platform.devices(connection_id) WHERE connection_id IS NOT NULL;
CREATE TABLE IF NOT EXISTS pma_platform.device_grants (
    root_session_id uuid REFERENCES pma_platform.sessions(session_id) ON DELETE CASCADE,
    device_id uuid REFERENCES pma_platform.devices(id) ON DELETE CASCADE,
    workspace_id text REFERENCES pma_platform.workspaces(workspace_id),
    mode text NOT NULL CHECK (mode IN ('read','ask','auto','full')),
    revision uuid NOT NULL DEFAULT gen_random_uuid(),
    PRIMARY KEY(root_session_id,device_id)
);
CREATE INDEX IF NOT EXISTS grants_on_device ON pma_platform.device_grants(device_id);
CREATE INDEX IF NOT EXISTS pending_device_reviews ON pma_platform.tool_operations
    ((content->>'deviceId')) WHERE state='waiting' AND content->>'kind'='review';

CREATE INDEX IF NOT EXISTS pending_device_copy_reviews ON pma_platform.tool_operations
    ((content#>>'{peer,deviceId}')) WHERE state='waiting' AND content->>'kind'='review' AND content ? 'peer';

-- An outstanding approval belongs to one connection on one grant. Don't leave a
-- sleeping Task waiting for a decision that can no longer be used.
CREATE OR REPLACE FUNCTION pma_platform.invalidate_device_reviews() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE peer uuid; tag uuid; connection uuid; family uuid; r record;
BEGIN
    IF TG_TABLE_NAME='device_grants' THEN
        peer:=OLD.device_id;
        tag:=OLD.revision;
        family:=OLD.root_session_id;
    ELSE
        peer:=OLD.id;
        connection:=OLD.connection_id;
        IF connection IS NULL THEN RETURN NULL; END IF;
        IF TG_OP='DELETE' OR NEW.connection_id IS NOT NULL THEN
            PERFORM pg_notify('pma_device_drop', connection::text);
        END IF;
    END IF;
    -- Invalidate only the retired version. Running owners update the next prompt locally.
    PERFORM pg_notify('pma_turn_ready','environment:'||m.id||':'||peer||':'||coalesce(tag,connection))
    FROM (WITH roots AS (
        SELECT family AS id WHERE family IS NOT NULL
        UNION ALL SELECT g.root_session_id FROM pma_platform.device_grants g
        WHERE family IS NULL AND g.device_id=peer
    ), members AS (
        SELECT id FROM roots
        UNION ALL SELECT l.child_session_id FROM roots JOIN pma_platform.agent_links l ON l.root_session_id=roots.id
    )
    SELECT id FROM members) m JOIN pma_platform.turns t ON t.session_id=m.id AND t.state='running'
        JOIN pma_platform.sessions s ON s.session_id=m.id AND s.environment_selection;
    -- Serialize with a concurrent park before changing a review. Even a running
    -- Turn can be in the process of going to sleep.
    PERFORM FROM pma_platform.turns t JOIN pma_platform.tool_operations o USING(session_id)
        WHERE t.state IN ('running','queued','sleeping') AND o.state='waiting' AND o.content->>'kind'='review'
        AND ((o.content->>'deviceId'=peer::text AND (o.content->>'revision'=tag::text OR o.content->>'connectionId'=connection::text))
          OR (o.content ? 'peer' AND o.content#>>'{peer,deviceId}'=peer::text
            AND (o.content#>>'{peer,revision}'=tag::text OR o.content#>>'{peer,connectionId}'=connection::text)))
        ORDER BY t.session_id FOR UPDATE OF t;
    FOR r IN UPDATE pma_platform.tool_operations SET state='completed',content=content||'{"result":false}'::jsonb
        WHERE state='waiting' AND content->>'kind'='review'
        AND ((content->>'deviceId'=peer::text AND (content->>'revision'=tag::text OR content->>'connectionId'=connection::text))
          OR (content ? 'peer' AND content#>>'{peer,deviceId}'=peer::text
            AND (content#>>'{peer,revision}'=tag::text OR content#>>'{peer,connectionId}'=connection::text)))
        RETURNING session_id,content
    LOOP
        PERFORM pg_notify('pma_turn_ready',json_build_array(json_build_array(r.session_id,'reply'))::text);
        PERFORM pg_notify('pma_approval_changed',r.content->>'rootId');
    END LOOP;
    RETURN NULL;
END $$;
CREATE OR REPLACE TRIGGER invalidate_connection AFTER UPDATE OF connection_id OR DELETE ON pma_platform.devices
FOR EACH ROW EXECUTE FUNCTION pma_platform.invalidate_device_reviews();
CREATE OR REPLACE TRIGGER invalidate_grant AFTER UPDATE OR DELETE ON pma_platform.device_grants
FOR EACH ROW EXECUTE FUNCTION pma_platform.invalidate_device_reviews();

-- One indexed root lookup, including grandchildren. Aliases and device IDs never confer access.
CREATE OR REPLACE VIEW pma_platform.device_access AS
SELECT s.session_id,s.workspace_id,g.root_session_id,g.revision,g.mode,
       d.id AS device_id,d.writable,d.name,d.gateway_id,d.connection_id,d.development,d.actions,d.host_mcp
FROM pma_platform.sessions s
LEFT JOIN pma_platform.agent_links a ON a.child_session_id=s.session_id
JOIN pma_platform.device_grants g ON g.root_session_id=coalesce(a.root_session_id,s.session_id)
    AND (g.workspace_id IS NULL OR g.workspace_id=s.workspace_id)
JOIN pma_platform.devices d ON d.id=g.device_id AND d.tenant_id=s.tenant_id AND d.user_id=s.assigned_user_id
WHERE d.pair_until IS NULL AND pma_platform.available(s);

-- The review and remote execution share one Task row, in sequence.
CREATE OR REPLACE FUNCTION pma_platform.admit_device(
    s uuid, t bigint, op uuid, issued bigint, due timestamptz, digest bytea,
    generation bigint, owner uuid, guard jsonb, action text
) RETURNS text LANGUAGE plpgsql AS $$
DECLARE
    permission record;
    other jsonb := guard->'peer';
    other_mode text;
    decision text;
    needs_review boolean;
BEGIN
    PERFORM set_config('synchronous_commit','on',true);
    PERFORM 1 FROM pma_platform.session_fencing WHERE session_id=s AND epoch=generation AND NOT epoch_reserved FOR UPDATE;
    IF NOT FOUND THEN RETURN 'fenced'; END IF;
    SELECT v.mode,d.writable,d.development,v.workspace_id,d.actions<>'[]'::jsonb AS tools_only INTO permission FROM pma_platform.device_access v
        JOIN pma_platform.devices d ON d.id=v.device_id
        JOIN pma_platform.device_grants g ON g.root_session_id=v.root_session_id AND g.device_id=v.device_id
        WHERE v.session_id=s AND d.id=(guard->>'deviceId')::uuid
            AND EXISTS (SELECT FROM pma_platform.sessions x WHERE x.session_id=s AND x.environment_selection)
            AND d.connection_id=(guard->>'connectionId')::uuid AND d.gateway_id=guard->>'gateway'
            AND g.revision=(guard->>'revision')::uuid
            AND (guard->>'deadline')::bigint > extract(epoch FROM clock_timestamp())*1000
        FOR SHARE OF d,g;
    IF NOT FOUND THEN RETURN 'conflict'; END IF;
    IF (action='copy') IS DISTINCT FROM (other IS NOT NULL) THEN RETURN 'conflict'; END IF;
    IF (action='invoke') IS DISTINCT FROM permission.tools_only THEN RETURN 'conflict'; END IF;
    IF action='invoke' THEN
        IF permission.mode='read' THEN RETURN 'conflict'; END IF;
    ELSIF action='copy' THEN
        SELECT g.mode INTO other_mode FROM pma_platform.device_access v
            JOIN pma_platform.devices d ON d.id=v.device_id
            JOIN pma_platform.device_grants g USING(root_session_id,device_id)
            WHERE v.session_id=s AND d.id=(other->>'deviceId')::uuid AND d.id<>(guard->>'deviceId')::uuid
                AND d.connection_id=(other->>'connectionId')::uuid AND d.gateway_id=other->>'gateway'
                AND g.revision=(other->>'revision')::uuid AND d.development AND d.writable AND g.mode<>'read'
            FOR SHARE OF d,g;
        IF NOT FOUND OR NOT permission.development OR permission.mode='read' OR
            nullif(guard->>'destinationPath','') IS NULL THEN RETURN 'conflict'; END IF;
    ELSIF action NOT IN ('read','bash','edit','write') AND
       (NOT permission.development OR action NOT IN ('exec','exec_write','upload','download')) THEN RETURN 'conflict'; END IF;
    IF action IN ('edit','write','exec_write','download') AND
       (permission.mode='read' OR NOT permission.writable) THEN RETURN 'conflict'; END IF;
    IF action='upload' AND permission.mode='read' THEN RETURN 'conflict'; END IF;
    needs_review:=action NOT IN ('read','bash') AND (permission.mode='ask' OR coalesce(other_mode='ask',false) OR
        (permission.mode='auto' AND NOT permission.development AND action='write'));
    IF needs_review IS DISTINCT FROM (guard->>'review')::boolean THEN RETURN 'conflict'; END IF;
    IF needs_review THEN
        IF NOT EXISTS (SELECT FROM pma_platform.turns WHERE session_id=s AND state='running'
            AND lease_id=owner AND lease_until>clock_timestamp() AND NOT stop_requested) THEN RETURN 'fenced'; END IF;
        DELETE FROM pma_platform.tool_operations o WHERE o.session_id=s AND o.task_id=t AND o.state='completed'
            AND o.operation_id=(guard->>'id')::uuid AND o.content @> (guard-'workspacePath'-'destinationPath')
            AND o.content->>'kind'='review' AND o.content->'result'='true'::jsonb;
        IF NOT FOUND THEN RETURN 'conflict'; END IF;
    END IF;
    SELECT a.decision INTO decision FROM pma_platform.admit_tool(s,t,op,issued,due,digest,generation,owner) a;
    IF decision='accepted' AND action IN ('upload','download') THEN
        UPDATE pma_platform.tool_operations SET content=content||jsonb_build_object('file',
            jsonb_build_object('workspaceId',permission.workspace_id,'deviceId',guard->>'deviceId',
                'revision',guard->>'revision','connectionId',guard->>'connectionId',
                'operation',CASE WHEN action='upload' THEN 'publish' ELSE 'download' END,'path',guard->>'workspacePath'))
        WHERE session_id=s AND task_id=t AND operation_id=op;
    ELSIF decision='accepted' AND action='copy' THEN
        UPDATE pma_platform.tool_operations SET content=content||jsonb_build_object('relay', jsonb_build_object(
            'available',true,'from',guard->>'deviceId','revision',guard->>'revision','link',guard->>'connectionId',
            'target',other,'path',guard->>'destinationPath'))
        WHERE session_id=s AND task_id=t AND operation_id=op;
    END IF;
    RETURN decision;
END $$;


CREATE OR REPLACE FUNCTION pma_platform.expire_review_notice() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    PERFORM pg_notify('pma_approval_changed', OLD.content->>'rootId');
    RETURN NULL;
END $$;
CREATE OR REPLACE TRIGGER expire_review_notice AFTER DELETE ON pma_platform.tool_operations
FOR EACH ROW WHEN (OLD.state='waiting' AND OLD.content->>'kind'='review')
EXECUTE FUNCTION pma_platform.expire_review_notice();
