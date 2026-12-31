-- Older installations used an unnamed, sleeping-only check. Its generated name
-- depends on which other constraints were present when parking was installed.
DO $$
DECLARE
    old_check name;
    validated boolean;
BEGIN
    SELECT convalidated INTO validated FROM pg_constraint
    WHERE conrelid='pma_platform.turns'::regclass AND contype='c'
      AND conname='turns_lease_requires_running'
      AND pg_get_expr(conbin,conrelid,true) = $expr$state = 'running'::text OR lease_id IS NULL$expr$;
    IF NOT FOUND THEN
        ALTER TABLE pma_platform.turns ADD CONSTRAINT turns_lease_requires_running
            CHECK (state = 'running' OR lease_id IS NULL);
    ELSIF NOT validated THEN
        ALTER TABLE pma_platform.turns VALIDATE CONSTRAINT turns_lease_requires_running;
    END IF;

    SELECT conname INTO old_check FROM pg_constraint
    WHERE conrelid='pma_platform.turns'::regclass AND contype='c'
      AND pg_get_expr(conbin,conrelid,true) = $expr$state <> 'sleeping'::text OR lease_id IS NULL$expr$;
    IF FOUND THEN
        EXECUTE format('ALTER TABLE pma_platform.turns DROP CONSTRAINT %I', old_check);
    END IF;
END $$;
