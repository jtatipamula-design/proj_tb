-- 21 CFR Part 11: the audit trail and approval history may only be added to. Refuse UPDATE,
-- DELETE and TRUNCATE in the database itself, so a code bug or a SQL console cannot rewrite them.
-- Removing this guard needs a new migration, which leaves its own trace in git and in
-- phc_schema_migrations_t.
CREATE OR REPLACE FUNCTION phc_refuse_audit_change() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION '% is append-only: % is not allowed', TG_TABLE_NAME, TG_OP
        USING ERRCODE = 'insufficient_privilege';
END $$;

DO $$
DECLARE
    tbl text;
BEGIN
    FOREACH tbl IN ARRAY ARRAY['phc_audit_log_t', 'phc_approval_events_t'] LOOP
        CONTINUE WHEN to_regclass(tbl) IS NULL;
        EXECUTE format('DROP TRIGGER IF EXISTS %I ON %I', tbl || '_no_change', tbl);
        EXECUTE format('CREATE TRIGGER %I BEFORE UPDATE OR DELETE ON %I FOR EACH ROW EXECUTE FUNCTION phc_refuse_audit_change()',
                       tbl || '_no_change', tbl);
        EXECUTE format('DROP TRIGGER IF EXISTS %I ON %I', tbl || '_no_truncate', tbl);
        EXECUTE format('CREATE TRIGGER %I BEFORE TRUNCATE ON %I FOR EACH STATEMENT EXECUTE FUNCTION phc_refuse_audit_change()',
                       tbl || '_no_truncate', tbl);
    END LOOP;
END $$;
