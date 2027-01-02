DO $$
BEGIN
    IF NOT EXISTS (SELECT FROM pg_attribute WHERE attrelid='pma_platform.sessions'::regclass
        AND attname='schedule_enabled' AND NOT attisdropped) THEN
        ALTER TABLE pma_platform.sessions
            ADD COLUMN personal boolean NOT NULL DEFAULT false,
            ADD COLUMN schedule_enabled boolean NOT NULL DEFAULT false;
    END IF;
    IF NOT EXISTS (SELECT FROM pg_attribute WHERE attrelid='pma_platform.sessions'::regclass
        AND attname='environment_selection' AND NOT attisdropped) THEN
        ALTER TABLE pma_platform.sessions ADD COLUMN environment_selection boolean NOT NULL DEFAULT false;
        UPDATE pma_platform.sessions SET environment_selection=true WHERE personal;
        DROP FUNCTION IF EXISTS pma_platform.claim_turns(integer,uuid[],uuid,text,bigint);
    END IF;
END $$;
