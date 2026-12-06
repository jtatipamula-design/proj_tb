-- Unique keys that blocked normal saves:
--  * document number ranges were unique per company, so a company could have only one range
--  * rooms were unique by room number across the whole system, so "101" could exist in one building only
--  * master-data codes were unique across all companies instead of within each company

-- 1. One number range per company + module + object + number type.
ALTER TABLE phc_document_number_range_setup_t DROP CONSTRAINT IF EXISTS phc_document_number_range_setup_t_pnrm_company_id_key;
DO $$ BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'pnrm_company_doc_range_uk') THEN
        ALTER TABLE phc_document_number_range_setup_t ADD CONSTRAINT pnrm_company_doc_range_uk
            UNIQUE (pnrm_company_id, pnrm_doc_module_code, pnrm_doc_object_code, pnrm_doc_number_type);
    END IF;
END $$;

-- 2. Room numbers are unique within a building.
ALTER TABLE phc_rooms_t DROP CONSTRAINT IF EXISTS phc_rooms_t_prm_room_number_key;
DO $$ BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'prm_company_building_room_uk') THEN
        ALTER TABLE phc_rooms_t ADD CONSTRAINT prm_company_building_room_uk
            UNIQUE (prm_company_id, prm_building_id, prm_room_number);
    END IF;
END $$;

-- 3. Every other single-column unique code on a company-owned table becomes unique per company.
--    Kept global: ISO country codes, barcodes, and keys another table's foreign key points at.
DO $$
DECLARE
    r record;
    company_col text;
BEGIN
    FOR r IN
        SELECT con.oid, con.conname, con.conrelid, cls.relname AS tbl, att.attname AS col
        FROM pg_constraint con
        JOIN pg_class cls ON cls.oid = con.conrelid
        JOIN pg_namespace ns ON ns.oid = cls.relnamespace
        JOIN pg_attribute att ON att.attrelid = con.conrelid AND att.attnum = con.conkey[1]
        WHERE ns.nspname = 'public' AND con.contype = 'u' AND array_length(con.conkey, 1) = 1
          AND cls.relname <> 'phc_countries_t'
          AND att.attname NOT LIKE '%company_id' AND att.attname NOT LIKE '%barcode%'
          AND NOT EXISTS (SELECT 1 FROM pg_constraint fk WHERE fk.contype = 'f' AND fk.conindid = con.conindid)
    LOOP
        SELECT a.attname INTO company_col FROM pg_attribute a
        WHERE a.attrelid = r.conrelid AND a.attnum > 0 AND NOT a.attisdropped AND a.attname LIKE '%company_id'
        ORDER BY a.attnum LIMIT 1;
        CONTINUE WHEN company_col IS NULL;
        EXECUTE format('ALTER TABLE %I DROP CONSTRAINT %I', r.tbl, r.conname);
        EXECUTE format('ALTER TABLE %I ADD CONSTRAINT %I UNIQUE (%I, %I)', r.tbl, left(r.conname, 56) || '_co', company_col, r.col);
    END LOOP;
END $$;
