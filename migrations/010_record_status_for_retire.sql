-- Deleting a record on a table with no usable status column erased it for good, which GMP does not
-- allow. Give every such business table a <prefix>_record_status (ACT / INA) so delete can retire
-- the record instead. "Usable" means a *_status / *_active / deleted_at column whose CHECK list,
-- if any, accepts 'INA' (test results' Pass/Fail/OOS, for example, does not).
-- System tables (audit trail, logs, migrations, notifications) are left alone.
DO $$
DECLARE
    r record;
    col text;
BEGIN
    FOR r IN
        SELECT t.oid, t.relname AS tbl, split_part(pk.attname, '_', 1) AS prefix
        FROM pg_class t
        JOIN pg_namespace n ON n.oid = t.relnamespace
        JOIN pg_constraint pkc ON pkc.conrelid = t.oid AND pkc.contype = 'p'
        JOIN pg_attribute pk ON pk.attrelid = t.oid AND pk.attnum = pkc.conkey[1]
        WHERE n.nspname = 'public' AND t.relkind = 'r'
          AND (t.relname LIKE 'phc\_%' OR t.relname LIKE 'pcv\_%')
          AND t.relname NOT IN ('phc_audit_log_t', 'phc_approval_events_t', 'phc_schema_migrations_t',
                                'phc_error_log_t', 'phc_notification_reads_t', 'phc_user_notifications_t',
                                'phc_user_log_t')
          AND NOT EXISTS (
              SELECT 1 FROM pg_attribute a
              WHERE a.attrelid = t.oid AND a.attnum > 0 AND NOT a.attisdropped
                AND a.attname ~ '(_status|^status|_active|deleted_at|deleted_date)$'
                AND NOT EXISTS (
                    SELECT 1 FROM pg_constraint k
                    WHERE k.conrelid = t.oid AND k.contype = 'c'
                      AND pg_get_constraintdef(k.oid) LIKE '%(' || a.attname || ')%'
                      AND pg_get_constraintdef(k.oid) NOT LIKE '%''INA''%'))
    LOOP
        col := r.prefix || '_record_status';
        EXECUTE format('ALTER TABLE %I ADD COLUMN IF NOT EXISTS %I varchar(3) NOT NULL DEFAULT %L', r.tbl, col, 'ACT');
        EXECUTE format('ALTER TABLE %I ADD CONSTRAINT %I CHECK (%I IN (%L, %L))',
                       r.tbl, left(r.tbl, 50) || '_rs_ck', col, 'ACT', 'INA');
        RAISE NOTICE 'retire column % added to %', col, r.tbl;
    END LOOP;
END $$;
