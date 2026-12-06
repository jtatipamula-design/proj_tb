-- Cleaning-validation, plant and product-catalog tables had no company column, so every company
-- saw and could edit every other company's records. Add one, owned by the creator's company
-- (falling back to the company most users belong to), and make it required. The app scopes any
-- table with a *_company_id column automatically.
DO $$
DECLARE
    r record;
    col text;
BEGIN
    FOR r IN SELECT * FROM (VALUES
        ('pcv_cleaning_process_records_t', 'pcv'), ('pcv_cpr_execution_steps_t', 'pcv'),
        ('pcv_equipment_clearance_checklists_t', 'pcv'), ('pcv_equipment_clearance_items_t', 'pcv'),
        ('pcv_equipment_sampling_locations_t', 'pcv'), ('pcv_equipment_surface_areas_t', 'pcv'),
        ('pcv_mdd_api_details_t', 'pcv'), ('pcv_mdd_registrations_t', 'pcv'),
        ('pcv_pde_api_details_t', 'pcv'), ('pcv_pde_registrations_t', 'pcv'),
        ('pcv_product_batch_sizes_t', 'pcv'), ('pcv_product_equipment_mapping_t', 'pcv'),
        ('pcv_product_pack_styles_t', 'pcv'), ('pcv_product_stages_t', 'pcv'),
        ('pcv_product_strengths_t', 'pcv'), ('pcv_sampling_records_t', 'pcv'),
        ('pcv_solubility_details_t', 'pcv'), ('pcv_test_methods_t', 'pcv'),
        ('pcv_test_request_forms_t', 'pcv'), ('pcv_test_results_t', 'pcv'),
        ('pcv_training_attendees_t', 'pcv'), ('pcv_training_records_t', 'pcv'),
        ('pcv_validation_executions_t', 'pcv'), ('pcv_validation_reports_t', 'pcv'),
        ('phc_plant_master_t', 'ppm'), ('phc_product_category_t', 'ppc'),
        ('phc_product_group_t', 'phc'), ('phc_product_sub_category_t', 'ppsc'),
        ('phc_product_type_t', 'ppt')
    ) AS v(tbl, prefix)
    LOOP
        CONTINUE WHEN to_regclass(r.tbl) IS NULL;
        col := r.prefix || '_company_id';
        EXECUTE format('ALTER TABLE %I ADD COLUMN IF NOT EXISTS %I bigint', r.tbl, col);
        EXECUTE format($q$
            UPDATE %1$I t SET %2$I = COALESCE(
                (SELECT u.pus_company_id FROM phc_users_t u
                 WHERE lower(u.pus_user_name) = lower(t.%3$I::text) OR u.pus_user_id::text = t.%3$I::text LIMIT 1),
                (SELECT pus_company_id FROM phc_users_t GROUP BY 1 ORDER BY count(*) DESC LIMIT 1))
            WHERE %2$I IS NULL$q$, r.tbl, col, r.prefix || '_created_by');
        EXECUTE format('ALTER TABLE %I ALTER COLUMN %I SET NOT NULL', r.tbl, col);
        IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = left(r.tbl, 50) || '_co_fk') THEN
            EXECUTE format('ALTER TABLE %I ADD CONSTRAINT %I FOREIGN KEY (%I) REFERENCES phc_companies_t(pcp_company_id)',
                           r.tbl, left(r.tbl, 50) || '_co_fk', col);
        END IF;
        EXECUTE format('CREATE INDEX IF NOT EXISTS %I ON %I (%I)', left(r.tbl, 50) || '_co_idx', r.tbl, col);
    END LOOP;
END $$;

-- Codes on these tables (CPR no, protocol no, report no, category codes, ...) become unique per company,
-- as migration 007 did for the tables that already had a company column.
DO $$
DECLARE
    r record;
    company_col text;
BEGIN
    FOR r IN
        SELECT con.conname, con.conrelid, cls.relname AS tbl, att.attname AS col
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
