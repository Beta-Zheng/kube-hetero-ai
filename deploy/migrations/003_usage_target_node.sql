-- Stop ledger writers before running this migration against an existing installation.
SET LOCAL lock_timeout = '5s';
DO $migration$
DECLARE
    old_exists boolean;
    new_exists boolean;
BEGIN
    SELECT bool_or(attname = 'target_slot'), bool_or(attname = 'target_node')
    INTO old_exists, new_exists
    FROM pg_attribute
    WHERE attrelid = 'usage_records'::regclass AND attnum > 0 AND NOT attisdropped;

    IF old_exists AND NOT new_exists THEN
        ALTER TABLE usage_records RENAME COLUMN target_slot TO target_node;
    ELSIF old_exists OR NOT new_exists THEN
        RAISE EXCEPTION 'ambiguous usage_records schema, inspect before migrating';
    END IF;
END;
$migration$;
