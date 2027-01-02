CREATE OR REPLACE FUNCTION pma_platform.revoke_login_streams() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    PERFORM pg_notify('pma_stream_revoked', OLD.id::text);
    RETURN NULL;
END $$;

CREATE OR REPLACE TRIGGER revoke_login_streams AFTER DELETE ON pma_auth.session
FOR EACH ROW EXECUTE FUNCTION pma_platform.revoke_login_streams();
