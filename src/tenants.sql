CREATE TABLE pma_platform.tenants (
    tenant_id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    name text NOT NULL CHECK (length(btrim(name)) BETWEEN 1 AND 128),
    personal boolean NOT NULL DEFAULT false,
    created_at timestamptz NOT NULL DEFAULT now()
);
CREATE TABLE pma_platform.tenant_members (
    tenant_id uuid NOT NULL REFERENCES pma_platform.tenants,
    user_id uuid NOT NULL REFERENCES pma_auth."user",
    role text NOT NULL CHECK (role IN ('admin','member')),
    disabled_at timestamptz,
    PRIMARY KEY (tenant_id,user_id)
);
CREATE INDEX memberships_by_user ON pma_platform.tenant_members(user_id,tenant_id);
CREATE TABLE pma_platform.workspaces (
    workspace_id text PRIMARY KEY DEFAULT gen_random_uuid()::text,
    tenant_id uuid NOT NULL,
    assigned_user_id uuid NOT NULL,
    name text NOT NULL CHECK (length(btrim(name)) BETWEEN 1 AND 128),
    created_at timestamptz NOT NULL DEFAULT now(),
    deleted_at timestamptz,
    FOREIGN KEY (tenant_id,assigned_user_id) REFERENCES pma_platform.tenant_members(tenant_id,user_id),
    UNIQUE (tenant_id,assigned_user_id,workspace_id)
);
CREATE UNIQUE INDEX active_workspace_name ON pma_platform.workspaces(tenant_id,assigned_user_id,name)
    WHERE deleted_at IS NULL;

CREATE FUNCTION pma_platform.initialize_member() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF (SELECT personal FROM pma_platform.tenants WHERE tenant_id=NEW.tenant_id FOR UPDATE)
       AND (NEW.role<>'admin' OR EXISTS(SELECT FROM pma_platform.tenant_members
            WHERE tenant_id=NEW.tenant_id AND user_id<>NEW.user_id)) THEN
        RAISE EXCEPTION 'Personal tenant cannot add members';
    END IF;
    INSERT INTO pma_platform.workspaces(tenant_id,assigned_user_id,name) VALUES(NEW.tenant_id,NEW.user_id,'Default');
    RETURN NULL;
END $$;
CREATE TRIGGER initialize_member AFTER INSERT ON pma_platform.tenant_members
    FOR EACH ROW EXECUTE FUNCTION pma_platform.initialize_member();

CREATE FUNCTION pma_platform.initialize_user() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE personal_id uuid;
BEGIN
    PERFORM set_config('synchronous_commit','on',true);
    INSERT INTO pma_platform.tenants(name,personal) VALUES('Personal',true) RETURNING tenant_id INTO personal_id;
    INSERT INTO pma_platform.tenant_members(tenant_id,user_id,role) VALUES(personal_id,NEW.id,'admin');
    RETURN NULL;
END $$;
CREATE TRIGGER initialize_user AFTER INSERT ON pma_auth."user"
    FOR EACH ROW EXECUTE FUNCTION pma_platform.initialize_user();

CREATE TABLE pma_platform.sessions (
    session_id uuid CONSTRAINT session_settings_pkey PRIMARY KEY,
    desired_agent jsonb NOT NULL,
    auto_wake_paused boolean NOT NULL DEFAULT false,
    tenant_id uuid,
    assigned_user_id uuid,
    workspace_id text,
    cwd text,
    display_title text CHECK (length(display_title) BETWEEN 1 AND 96),
    sidebar text NOT NULL DEFAULT 'normal' CHECK (sidebar IN ('normal','pinned','archived')),
    CHECK ((tenant_id IS NULL)=(assigned_user_id IS NULL)),
    FOREIGN KEY (tenant_id,assigned_user_id,workspace_id)
        REFERENCES pma_platform.workspaces(tenant_id,assigned_user_id,workspace_id)
);
CREATE INDEX sessions_by_member ON pma_platform.sessions(tenant_id,assigned_user_id,session_id)
    WHERE tenant_id IS NOT NULL;

CREATE FUNCTION pma_platform.available(s pma_platform.sessions) RETURNS boolean LANGUAGE sql STABLE AS $$
    SELECT s.tenant_id IS NULL OR EXISTS (
        SELECT FROM pma_platform.tenant_members m JOIN pma_platform.workspaces w
          ON (m.tenant_id,m.user_id)=(w.tenant_id,w.assigned_user_id)
        WHERE m.tenant_id=s.tenant_id AND m.user_id=s.assigned_user_id AND m.disabled_at IS NULL
            AND w.workspace_id=s.workspace_id AND w.deleted_at IS NULL)
$$;
