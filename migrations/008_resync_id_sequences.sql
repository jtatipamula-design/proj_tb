-- Rows loaded with explicit ids left some id sequences behind the data (roles, user groups,
-- buildings, rooms), so new records got an id that was already taken. Move every primary-key
-- sequence past the highest id in its table. Never moves a sequence backwards.
DO $$
DECLARE
    r record;
    max_id bigint;
BEGIN
    FOR r IN
        SELECT cls.relname AS tbl, att.attname AS col, pg_get_serial_sequence(format('%I', cls.relname), att.attname) AS seq
        FROM pg_constraint con
        JOIN pg_class cls ON cls.oid = con.conrelid
        JOIN pg_namespace ns ON ns.oid = cls.relnamespace
        JOIN pg_attribute att ON att.attrelid = con.conrelid AND att.attnum = con.conkey[1]
        WHERE ns.nspname = 'public' AND con.contype = 'p' AND array_length(con.conkey, 1) = 1
    LOOP
        CONTINUE WHEN r.seq IS NULL;
        EXECUTE format('SELECT max(%I) FROM %I', r.col, r.tbl) INTO max_id;
        CONTINUE WHEN max_id IS NULL;
        EXECUTE format('SELECT setval(%L, GREATEST(%s, (SELECT last_value FROM %s)))', r.seq, max_id, r.seq);
    END LOOP;
END $$;
