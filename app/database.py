import os
import glob
import time
import re
import asyncpg
from app.config import DATABASE_URL, SCHEMA_MUTATING_TABLES, LOOKUP_CACHE_TTL, logger
from app.utils import quote_ident, resolve_lookup_type

# Enterprise Performance In-Memory Caches
SCHEMA_CACHE = {
    "columns": {},
    "schema_maps": {},
    "pks": {},
    "fks": {},
    "display_cols": {},
    "checks": {},
    "cols_map": None
}

LOOKUP_CACHE = {
    "data": None,
    "expires": 0
}

# (Optional: In `app.auth` we will define USER_AUTH_CACHE. To avoid circular imports, 
# clear_schema_cache will be provided with a way to clear auth cache or we do it carefully)
from typing import Callable
_auth_cache_clear_cb: Callable = None

def register_auth_cache_clear_cb(cb: Callable):
    global _auth_cache_clear_cb
    _auth_cache_clear_cb = cb

def clear_schema_cache():
    """Flushes all schema, lookup, and auth caches."""
    SCHEMA_CACHE["columns"].clear()
    SCHEMA_CACHE["schema_maps"].clear()
    SCHEMA_CACHE["pks"].clear()
    SCHEMA_CACHE["fks"].clear()
    SCHEMA_CACHE.setdefault("checks", {}).clear()
    SCHEMA_CACHE["display_cols"].clear()
    SCHEMA_CACHE["cols_map"] = None
    SCHEMA_CACHE["pks_loaded"] = False
    LOOKUP_CACHE["data"] = None
    LOOKUP_CACHE["expires"] = 0
    if _auth_cache_clear_cb:
        _auth_cache_clear_cb()

def invalidate_caches_for_table(table_name: str = None):
    """Selective cache eviction to avoid clearing entire auth & schema caches during standard business record updates."""
    if not table_name or table_name.lower() in SCHEMA_MUTATING_TABLES:
        clear_schema_cache()
    else:
        # Business table changed: selectively invalidate column/display cache if necessary
        t_low = table_name.lower()
        if t_low in SCHEMA_CACHE["columns"]:
            SCHEMA_CACHE["columns"].pop(t_low, None)
            SCHEMA_CACHE["schema_maps"].pop(t_low, None)

async def get_all_lookups(conn, force_refresh=False):
    """Fetches and caches active lookups in memory to avoid full table scans on every page view."""
    now = time.time()
    if not force_refresh and LOOKUP_CACHE["data"] is not None and now < LOOKUP_CACHE["expires"]:
        return LOOKUP_CACHE["data"]
    
    lookup_map = {}
    try:
        l_rows = await conn.fetch("""
            SELECT upper(plv_lookup_code) as type_code, plv_lookup_value_code as id, plv_lookup_value_name as name 
            FROM phc_lookup_values_t 
            WHERE plv_status = 'ACT'
              AND CURRENT_DATE BETWEEN COALESCE(plv_start_date, CURRENT_DATE) AND COALESCE(plv_end_date, CURRENT_DATE + interval '1 day')
        """)
        for lr in l_rows:
            tc = lr['type_code']
            if tc:
                if tc not in lookup_map:
                    lookup_map[tc] = {}
                lookup_map[tc][str(lr['id'])] = str(lr['name'])
    except Exception:
        try:
            l_rows = await conn.fetch("""
                SELECT upper(plv_lookup_type_code) as type_code, plv_lookup_value_code as id, plv_lookup_value_name as name 
                FROM phc_lookup_values_t 
                WHERE plv_status = 'ACT'
                  AND CURRENT_DATE BETWEEN COALESCE(plv_start_date, CURRENT_DATE) AND COALESCE(plv_end_date, CURRENT_DATE + interval '1 day')
            """)
            for lr in l_rows:
                tc = lr['type_code']
                if tc:
                    if tc not in lookup_map:
                        lookup_map[tc] = {}
                    lookup_map[tc][str(lr['id'])] = str(lr['name'])
        except Exception:
            lookup_map = {}

    LOOKUP_CACHE["data"] = lookup_map
    LOOKUP_CACHE["expires"] = now + LOOKUP_CACHE_TTL
    return lookup_map

async def get_table_columns(conn, table_name: str):
    """Fetches and caches table column metadata to avoid repeated information_schema queries."""
    if table_name in SCHEMA_CACHE["columns"]:
        return SCHEMA_CACHE["columns"][table_name]
    query = """
        SELECT column_name, data_type, is_nullable, character_maximum_length, column_default, is_identity
        FROM information_schema.columns 
        WHERE table_name = $1 AND table_schema = 'public'
        ORDER BY ordinal_position
    """
    rows = await conn.fetch(query, table_name)
    cols = [dict(r) for r in rows]
    SCHEMA_CACHE["columns"][table_name] = cols
    SCHEMA_CACHE["schema_maps"][table_name] = {c['column_name']: c for c in cols}
    return cols

async def get_pk_column(conn, table_name):
    if table_name in SCHEMA_CACHE["pks"]:
        return SCHEMA_CACHE["pks"][table_name]
    query = """
        SELECT a.attname
        FROM   pg_index i
        JOIN   pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = ANY(i.indkey)
        WHERE  i.indrelid = $1::regclass AND i.indisprimary;
    """
    try:
        rows = await conn.fetch(query, table_name)
        # Composite keys return None: callers treat that as "not editable".
        if len(rows) == 1:
            pk = rows[0]['attname']
            SCHEMA_CACHE["pks"][table_name] = pk
            return pk
    except Exception:
        pass

    return None

async def get_fk_map(conn, table_name):
    if "fks" not in SCHEMA_CACHE: SCHEMA_CACHE["fks"] = {}
    if table_name in SCHEMA_CACHE["fks"]: return SCHEMA_CACHE["fks"][table_name]
    query = """
        SELECT kcu.column_name AS col, ccu.table_name AS f_table, ccu.column_name AS f_col
        FROM information_schema.table_constraints AS tc 
        JOIN information_schema.key_column_usage AS kcu ON tc.constraint_name = kcu.constraint_name AND tc.table_schema = kcu.table_schema
        JOIN information_schema.constraint_column_usage AS ccu ON ccu.constraint_name = tc.constraint_name AND ccu.table_schema = tc.table_schema
        WHERE tc.constraint_type = 'FOREIGN KEY' AND tc.table_name = $1
    """
    try:
        fks = await conn.fetch(query, table_name)
        fk_map = {row['col']: {'table': row['f_table'], 'pk': row['f_col']} for row in fks}
        SCHEMA_CACHE["fks"][table_name] = fk_map
        return fk_map
    except Exception: return {}

async def preload_all_pks(conn):
    if SCHEMA_CACHE.get("pks_loaded", False): return
    query = """
        SELECT c.relname as table_name, a.attname as column_name
        FROM pg_index i
        JOIN pg_class c ON c.oid = i.indrelid
        JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = ANY(i.indkey)
        JOIN pg_namespace n ON n.oid = c.relnamespace
        WHERE i.indisprimary AND n.nspname NOT IN ('information_schema', 'pg_catalog')
    """
    try:
        rows = await conn.fetch(query)
        by_table = {}
        for r in rows:
            by_table.setdefault(r['table_name'], []).append(r['column_name'])
        for t, cols in by_table.items():
            if len(cols) == 1:  # skip composite keys
                SCHEMA_CACHE["pks"][t] = cols[0]
        SCHEMA_CACHE["pks_loaded"] = True
    except Exception as e:
        logger.error(f"Error preloading PKs: {e}")

# Column names that point at a table under another name.
FK_NAME_ALIASES = {'manager_id': 'emp_id', 'employee_id': 'emp_id', 'vendor_id': 'partner_id'}

async def resolve_fk_details(conn, table_name, column_name):
    fk_map = await get_fk_map(conn, table_name)
    if column_name in fk_map: return fk_map[column_name]['table'], fk_map[column_name]['pk']
    
    await preload_all_pks(conn)
    if not column_name.endswith('_id'):
        return None, None
        
    def get_base_name(name):
        parts = name.split('_', 1)
        if len(parts) == 2 and len(parts[0]) <= 4 and len(parts[1]) >= 3:
            return parts[1]
        return name

    col_stripped = get_base_name(column_name)
    for alias, real in FK_NAME_ALIASES.items():
        if col_stripped == alias or col_stripped.endswith('_' + alias):
            col_stripped = col_stripped[:-len(alias)] + real
            break

    best = None  # qualified names like base_uom_id / mgr_emp_id fall back to the longest pk name they end with
    for t_name, pk_col in SCHEMA_CACHE["pks"].items():
        if pk_col == column_name:
            return t_name, pk_col
        pk_stripped = get_base_name(pk_col)
        if col_stripped == pk_stripped:
            return t_name, pk_col
        if '_' in pk_stripped and col_stripped.endswith('_' + pk_stripped) and (best is None or len(pk_stripped) > len(get_base_name(best[1]))):
            best = (t_name, pk_col)

    return best or (None, None)

async def get_fk_display_dict(conn, f_table, f_pk, specific_ids=None, company_id=None):
    if "display_cols" not in SCHEMA_CACHE: SCHEMA_CACHE["display_cols"] = {}
    if f_table not in SCHEMA_CACHE["display_cols"]:
        cols = await conn.fetch("SELECT column_name FROM information_schema.columns WHERE table_name = $1", f_table)
        col_names = [c['column_name'] for c in cols]
        display_col = f_pk
        for c in col_names:
            if c.endswith('_name') or c == 'name':
                display_col = c
                break
        # The retire flag (migration 010) wins over a business status such as Pass/Fail/OOS.
        status_col = next((c for c in col_names if c.endswith('_record_status')), None) \
            or next((c for c in col_names if c.endswith('_status') or c == 'status'), None)
        company_col = None
        if f_table != 'phc_companies_t':
            company_col = next((c for c in col_names if (c.endswith('_company_id') or c == 'company_id') and c != f_pk), None)
        SCHEMA_CACHE["display_cols"][f_table] = {"display": display_col, "status": status_col, "company": company_col}
        
    info = SCHEMA_CACHE["display_cols"][f_table]
    display_col = info["display"]
    status_col = info["status"]
    company_col = info.get("company")
    
    q_table = quote_ident(f_table)
    q_pk = quote_ident(f_pk)
    q_display = quote_ident(display_col)

    if specific_ids is not None:
        if not specific_ids: return {}
        q = f"SELECT {q_pk} as id, {q_display} as name FROM {q_table} WHERE {q_pk} = ANY($1)"
        rows = await conn.fetch(q, list(specific_ids))
        return {r['id']: r['name'] for r in rows}
    else:
        where, params = [], []
        if status_col:
            where.append(f"{quote_ident(status_col)} = 'ACT'")
        if company_col and company_id is not None:
            params.append(company_id)
            where.append(f"{quote_ident(company_col)} = $1")
        q = f"SELECT {q_pk} as id, {q_display} as name FROM {q_table}"
        if where:
            q += " WHERE " + " AND ".join(where)
        rows = await conn.fetch(q, *params)
        return [{"id": str(r['id']), "name": f"{r['name']} (ID: {r['id']})"} for r in rows]

async def get_check_options(conn, table_name, column_name):
    """Values a CHECK constraint allows for this column (col = ANY (ARRAY['a', 'b'])), else []."""
    checks = SCHEMA_CACHE.setdefault("checks", {})
    if table_name not in checks:
        by_col = {}
        try:
            rows = await conn.fetch(
                "SELECT pg_get_constraintdef(c.oid) AS d FROM pg_constraint c JOIN pg_class t ON t.oid = c.conrelid "
                "WHERE c.contype = 'c' AND t.relname = $1", table_name)
        except Exception:
            rows = []
        for r in rows:
            m = re.search(r"\(+(\w+)\)?::text = ANY \(\(?ARRAY\[(.*)\]", r['d'])
            if m:
                by_col[m.group(1)] = [v.replace("''", "'") for v in re.findall(r"'((?:[^']|'')*)'::", m.group(2))]
        checks[table_name] = by_col
    return [{"id": v, "name": v} for v in checks[table_name].get(column_name, [])]

async def get_dropdown_options(conn, table_name, column_name, preloaded_lookups=None, company_id=None):
    # 0. A CHECK constraint's fixed list is the only set of values the database will accept.
    fixed = await get_check_options(conn, table_name, column_name)
    if fixed:
        return fixed

    # 1. Dynamic Canonical Lookup System Check (Cached / In-Memory)
    lookup_code = resolve_lookup_type(column_name)
    raw_upper = column_name.upper()
    
    lookup_map = preloaded_lookups if preloaded_lookups is not None else await get_all_lookups(conn)
    col_lookup = lookup_map.get(lookup_code) or lookup_map.get(raw_upper)
    if col_lookup:
        return [{"id": str(k), "name": str(v)} for k, v in col_lookup.items()]

    # 2. Foreign Key Dropdown Fallback
    f_table, f_pk = await resolve_fk_details(conn, table_name, column_name)
    if f_table and f_pk:
        try:
            return await get_fk_display_dict(conn, f_table, f_pk, company_id=company_id)
        except Exception:
            pass
    return []

async def setup_db(app, loop):
    """Initializes the optimized asyncpg connection pool without statement caching for full DDL/schema resilience."""
    if DATABASE_URL:
        app.ctx.pool = await asyncpg.create_pool(
            dsn=DATABASE_URL,
            min_size=5,
            max_size=25,
            max_inactive_connection_lifetime=300.0,
            statement_cache_size=0,
            max_cached_statement_lifetime=0
        )
        try:
            async with app.ctx.pool.acquire() as conn:
                lock_acquired = await conn.fetchval("SELECT pg_try_advisory_lock(742918)")
                if not lock_acquired:
                    return
                try:
                    # 1. Migration Tracking Table
                    await conn.execute("""
                        CREATE TABLE IF NOT EXISTS phc_schema_migrations_t (
                            version VARCHAR(255) PRIMARY KEY,
                            applied_at TIMESTAMPTZ DEFAULT CURRENT_TIMESTAMP
                        );
                    """)
                    
                    # 2. Find and execute missing migrations
                    migration_files = sorted(glob.glob("migrations/*.sql"))
                    for mf in migration_files:
                        version = os.path.basename(mf)
                        is_applied = await conn.fetchval("SELECT 1 FROM phc_schema_migrations_t WHERE version = $1", version)
                        if not is_applied:
                            logger.info(f"Applying migration: {version}")
                            with open(mf, 'r', encoding='utf-8') as f:
                                sql = f.read()
                            # Each file is its own transaction; one failing file must not block the rest.
                            try:
                                async with conn.transaction():
                                    await conn.execute(sql)
                                    await conn.execute("INSERT INTO phc_schema_migrations_t (version) VALUES ($1)", version)
                            except Exception as mig_err:
                                logger.error(f"Migration {version} FAILED and was rolled back: {mig_err}")
                finally:
                    await conn.execute("SELECT pg_advisory_unlock(742918)")
        except Exception as e:
            logger.warning(f"DB init safeguard non-fatal notice: {e}")
    else:
        app.ctx.pool = None

async def close_db(app, loop):
    """Gracefully closes all pooled connections on server shutdown."""
    if hasattr(app.ctx, 'pool') and app.ctx.pool:
        await app.ctx.pool.close()
