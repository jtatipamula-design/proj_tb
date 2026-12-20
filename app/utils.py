import re
import os
import json
import hmac
import hashlib
import bcrypt
from decimal import Decimal, InvalidOperation
from datetime import datetime
from jinja2 import Environment, FileSystemLoader, select_autoescape
from sanic import response
from app.config import JWT_SECRET, MAX_UPLOAD_SIZE, ALLOWED_EXTENSIONS, BLOCKED_EXTENSIONS, MODULE_ICON_MAP, CURATED_ICON_LIST, logger

env = Environment(
    loader=FileSystemLoader('templates'),
    autoescape=select_autoescape(['html', 'xml'])
)

def render_template(template_name, request=None, **context):
    session_id = getattr(request.ctx, "session_id", None) if request and hasattr(request, "ctx") else None
    csrf_token = generate_csrf_token(session_id) if session_id else ""

    default_context = {
        "request": request,
        "username": "",
        "user_id": None,
        "user_role": "STD",
        "modules_tree": {},
        "all_tables": [],
        "table_modules": {},
        "lookup_categories": [],
        "type_filter": "",
        "csrf_token": csrf_token,
        "curated_icons": CURATED_ICON_LIST
    }
    if request and hasattr(request, 'ctx'):
        all_tables = getattr(request.ctx, "all_tables", {})
        if isinstance(all_tables, dict):
            all_tables_list = list(all_tables.keys())
        elif isinstance(all_tables, list):
            all_tables_list = all_tables
        else:
            all_tables_list = []

        default_context.update({
            "username": getattr(request.ctx, "username", ""),
            "user_id": getattr(request.ctx, "user_id", None),
            "user_role": getattr(request.ctx, "role", "STD"),
            "modules_tree": getattr(request.ctx, "modules_tree", {}),
            "all_tables": all_tables_list,
            "table_modules": getattr(request.ctx, "table_modules", {})
        })
    default_context.update(context)
    template = env.get_template(template_name)
    html = template.render(**default_context)
    return add_security_headers(response.html(html))

def quote_ident(name: str) -> str:
    """Safely quotes SQL identifiers (table names, column names)."""
    if not name:
        return '""'
    return '"' + str(name).replace('"', '""') + '"'

def safe_cast_pk(val, data_type='integer'):
    """Safely converts primary key values based on column target type."""
    if val is None or str(val) == "":
        return None
    if data_type in ('integer', 'bigint', 'smallint', 'numeric'):
        val_str = str(val).strip()
        if not val_str:
            return None
        try:
            return int(val_str)
        except (ValueError, TypeError):
            return None
    return str(val)

def get_module_icon(module_name: str, explicit_icon: str = None) -> str:
    if explicit_icon and str(explicit_icon).strip():
        return str(explicit_icon).strip().lower()
    if not module_name:
        return 'layers'
    norm = module_name.strip().lower()
    if norm in MODULE_ICON_MAP:
        return MODULE_ICON_MAP[norm]
    for k, icon in MODULE_ICON_MAP.items():
        if k in norm or norm in k:
            return icon
    return 'layers'

def generate_csrf_token(session_id: str) -> str:
    """Generates a stateless HMAC-SHA256 CSRF token tied to the user's session."""
    if not session_id:
        return ""
    return hmac.new(JWT_SECRET.encode('utf-8'), session_id.encode('utf-8'), hashlib.sha256).hexdigest()

def validate_csrf_token(provided_token: str, session_id: str) -> bool:
    """Constant-time validation of CSRF token against active session ID."""
    if not provided_token or not session_id:
        return False
    return hmac.compare_digest(str(provided_token).strip(), generate_csrf_token(session_id))

def csrf_ok(request, provided_token) -> bool:
    """CSRF check for a state-changing request. API-key (Bearer) requests carry no cookies,
    so a forged cross-site request cannot use them and they need no token."""
    if getattr(request.ctx, 'api_key_id', None) is not None:
        return True
    return validate_csrf_token(provided_token, getattr(request.ctx, 'session_id', None))

def validate_password_strength(password: str) -> tuple:
    """Enforces enterprise password complexity requirements."""
    if not password or len(password) < 8:
        return False, "Password must be at least 8 characters long."
    if not any(c.isupper() for c in password):
        return False, "Password must contain at least one uppercase letter (A-Z)."
    if not any(c.islower() for c in password):
        return False, "Password must contain at least one lowercase letter (a-z)."
    if not any(c.isdigit() for c in password):
        return False, "Password must contain at least one numerical digit (0-9)."
    return True, ""

def _is_password_column(col_name: str) -> bool:
    if not col_name:
        return False
    c = str(col_name).lower()
    return c in ('pus_pwd', 'password', 'pus_password') or 'password' in c or c.endswith('pwd')

def _sanitize_for_audit(data_dict):
    """Sanitizes sensitive fields and serializes dict to JSON for audit logs."""
    if not data_dict:
        return None
    sanitized = {}
    for k, v in data_dict.items():
        if _is_password_column(k) or k in ('csrf_token', '_method', 'signature_password'):
            continue
        if isinstance(v, (datetime, )):
            sanitized[k] = v.isoformat()
        elif hasattr(v, 'isoformat'):
            sanitized[k] = v.isoformat()
        elif isinstance(v, (bytes, bytearray, memoryview)):
            sanitized[k] = f"<binary data ({len(v)} bytes)>"
        else:
            try:
                json.dumps(v)
                sanitized[k] = v
            except Exception:
                sanitized[k] = str(v)
    return json.dumps(sanitized)

def add_security_headers(res):
    res.headers["Cache-Control"] = "no-store, no-cache, must-revalidate, max-age=0"
    res.headers["Pragma"] = "no-cache"
    res.headers["X-Content-Type-Options"] = "nosniff"
    res.headers["X-Frame-Options"] = "SAMEORIGIN"
    res.headers["X-XSS-Protection"] = "1; mode=block"
    res.headers["Referrer-Policy"] = "strict-origin-when-cross-origin"
    res.headers["Strict-Transport-Security"] = "max-age=31536000; includeSubDomains"
    # shortcut: 'unsafe-inline' because templates use inline <script>/<style>/on*= handlers; move to nonces to drop it.
    # unpkg = lucide + htmx, cdnjs = swagger-ui (/docs), fonts.googleapis/gstatic = Google Fonts.
    res.headers["Content-Security-Policy"] = (
        "default-src 'self'; "
        "script-src 'self' 'unsafe-inline' https://unpkg.com https://cdnjs.cloudflare.com; "
        "style-src 'self' 'unsafe-inline' https://fonts.googleapis.com https://cdnjs.cloudflare.com; "
        "font-src 'self' https://fonts.gstatic.com; "
        "img-src 'self' data: blob:; "
        "connect-src 'self'; "
        "object-src 'none'; base-uri 'self'; form-action 'self'; frame-ancestors 'self'"
    )
    return res

def get_client_ip(request) -> str:
    """Client IP. Forwarded headers are spoofable; Sanic's remote_addr only trusts them per PROXIES_COUNT."""
    return getattr(request, "remote_addr", "") or getattr(request, "ip", "") or "unknown"

def validate_uploaded_file(file_obj) -> None:
    """Validates file payload, size and extension. Raises ValueError; writes nothing to disk."""
    if not file_obj or not hasattr(file_obj, 'body') or not file_obj.body:
        raise ValueError("Empty or invalid file payload.")
    
    if len(file_obj.body) > MAX_UPLOAD_SIZE:
        raise ValueError(f"File exceeds maximum allowed size of {MAX_UPLOAD_SIZE // (1024*1024)}MB.")
    
    raw_name = getattr(file_obj, 'name', 'file') or 'file'
    base_name = os.path.basename(raw_name)
    _, ext = os.path.splitext(base_name)
    ext_low = ext.lower().strip()
    
    if ext_low in BLOCKED_EXTENSIONS or (ext_low and ext_low not in ALLOWED_EXTENSIONS):
        raise ValueError(f"File extension '{ext_low}' is not permitted for security reasons.")

def resolve_lookup_type(column_name: str) -> str:
    """Resolves a physical column name to its canonical lookup type code.
    
    Dynamically handles prefix stripping (e.g. pbl_cleanroom_grade -> CLEANROOM_GRADE)
    and universal status fallback (e.g. *_status -> GEN_STATUS).
    """
    if not column_name:
        return ""
    col_clean = column_name.lower().strip()
    
    # 1. A record's own status (pem_status, pcv_record_status) uses the general status list; a named one
    #    (pem_marital_status, pcv_result_status) falls through to its own lookup.
    if col_clean == 'status' or re.fullmatch(r'[a-z0-9]{1,4}_(record_)?status', col_clean):
        return "GEN_STATUS"

    # Unit-of-measure codes share one lookup; *_uom_id columns are FKs to the UOM master instead.
    if col_clean.endswith('uom_category'):
        return "UOM_CLASS"
    if 'uom' in col_clean and not col_clean.startswith('pum_') and not col_clean.endswith(('_id', '_flag')):
        return "PCV_UOM"
        
    # 2. Strip standard 2-4 letter table prefixes if present (e.g., pbl_, prm_, plc_, psl_, ppm_)
    parts = col_clean.split('_')
    if len(parts) > 1 and len(parts[0]) <= 4:
        return '_'.join(parts[1:]).upper()
        
    return col_clean.upper()

AUDIT_NUMERIC_TYPES = ('integer', 'bigint', 'smallint', 'numeric')

def audit_column_kind(column_name):
    """'created_by', 'created_at', 'modified_by', 'modified_at', or None for an ordinary column.
    These columns are filled by the app on every save and are never taken from user input."""
    n = str(column_name).lower()
    if 'created' in n:
        return 'created_by' if 'by' in n else 'created_at'
    if 'modified' in n or 'edited' in n or 'updated' in n:
        return 'modified_by' if 'by' in n else 'modified_at'
    return None

def find_audit_column(column_names, kind):
    """First column of the given audit kind, or None."""
    return next((c for c in column_names if audit_column_kind(c) == kind), None)

def audit_stamp(schema_map, user_id, username, now, is_insert):
    """Values for the audit columns of one save: modified-by/at always, created-by/at only on insert.
    A numeric *_by column gets the user id, a text one the username cut to the column length."""
    out = {}
    for col, info in schema_map.items():
        kind = audit_column_kind(col)
        if not kind or (kind.startswith('created') and not is_insert):
            continue
        if kind.endswith('_at'):
            out[col] = now
        elif (info.get('data_type') or '').lower() in AUDIT_NUMERIC_TYPES:
            out[col] = user_id
        else:
            out[col] = str(username)[:info.get('character_maximum_length') or 50]
    return out

def field_label(column_name):
    """A column as the form labels it: pnrm_doc_module_code -> 'Doc Module Code'."""
    return str(column_name).split('_', 1)[-1].replace('_', ' ').title()

class PayloadError(ValueError):
    """A submitted value the column cannot hold; the message names the field as the form labels it."""
    def __init__(self, column, problem):
        super().__init__(f"'{field_label(column)}' {problem}")
        self.column = column

def _sanitize_payload(data, pk_column, schema_map, is_update=False):
    clean_data = {}
    for k, v in data.items():
        if k in ('csrf_token', '_method', 'signature_password'):
            continue
        if k == pk_column:
            if is_update:
                continue
            if v == "" or v is None:
                continue 
        if audit_column_kind(k):
            continue

        col_info = schema_map.get(k, {})
        target_type = col_info.get('data_type', '').lower()

        # Database Binary Object Columns (bytea, blob, oid, binary, varbinary)
        if target_type in ('bytea', 'blob', 'oid', 'binary', 'varbinary'):
            if is_update and (v == "" or v is None or v == "[Stored Binary Object]"):
                # Preserve existing binary data in database on update
                continue
            if isinstance(v, (bytes, bytearray, memoryview)):
                clean_data[k] = bytes(v)
                continue
            elif isinstance(v, str) and not v:
                continue

        if is_update and (v == "" or v is None):
            if _is_password_column(k):
                continue
            clean_data[k] = None
            continue
        elif not is_update and (v == "" or v is None):
            continue

        if _is_password_column(k) and v:
            if isinstance(v, str) and not v.startswith(('$2b$', '$2a$')):
                salt = bcrypt.gensalt()
                v = bcrypt.hashpw(v.encode('utf-8'), salt).decode('utf-8')

        max_len = col_info.get('character_maximum_length')
        
        # 1. Boolean normalization (convert HTML form 'on', 'true', '1', etc. to Python bool)
        if target_type == 'boolean':
            if isinstance(v, bool):
                clean_data[k] = v
            elif isinstance(v, str):
                clean_data[k] = v.lower().strip() in ('true', '1', 't', 'yes', 'on')
            elif isinstance(v, (int, float)):
                clean_data[k] = bool(v)
            else:
                clean_data[k] = False
            continue

        # 2. Date & Timestamp parsing
        if 'date' in target_type or 'timestamp' in target_type:
            if isinstance(v, str) and v:
                try:
                    parsed_dt = datetime.strptime(v, '%Y-%m-%d')
                except ValueError:
                    try:
                        parsed_dt = datetime.fromisoformat(v)
                    except ValueError:
                        raise PayloadError(k, "must be a date (YYYY-MM-DD).")
                v = parsed_dt.date() if target_type == 'date' else parsed_dt
            elif isinstance(v, datetime) and target_type == 'date':
                v = v.date()

        # 3. Status words and length. Data is never cut short silently: too long is refused.
        if isinstance(v, str) and max_len is not None and not _is_password_column(k):
            if "status" in k and v.lower() == "active": v = "ACT"
            elif "status" in k and v.lower() == "inactive": v = "INA"
            elif len(v) > max_len:
                raise PayloadError(k, f"can be at most {max_len} characters (you entered {len(v)}).")

        # 4. Numbers. A value that is not a number is refused, never stored as empty or rounded.
        if target_type in ('integer', 'bigint', 'smallint'):
            if isinstance(v, bool):
                clean_data[k] = int(v)
            else:
                try:
                    num = Decimal(str(v).strip())
                except (InvalidOperation, ValueError, TypeError):
                    raise PayloadError(k, "must be a whole number.")
                if not num.is_finite() or num != num.to_integral_value():
                    raise PayloadError(k, "must be a whole number.")
                clean_data[k] = int(num)
        elif target_type == 'numeric' and isinstance(v, str):
            try:
                num = Decimal(v.strip())
            except InvalidOperation:
                raise PayloadError(k, "must be a number.")
            if not num.is_finite():
                raise PayloadError(k, "must be a number.")
            clean_data[k] = num
        elif target_type in ('real', 'double precision') and isinstance(v, str):
            try:
                clean_data[k] = float(v.strip())
            except ValueError:
                raise PayloadError(k, "must be a number.")
        else:
            clean_data[k] = v

    return clean_data


async def log_audit_event(conn, table_name: str, record_id: str, action: str, user_id, username: str, client_ip: str, old_values=None, new_values=None):
    """Atomically writes an audit log entry into phc_audit_log_t within the active transaction."""
    old_json = _sanitize_for_audit(old_values)
    new_json = _sanitize_for_audit(new_values)
    await conn.execute("""
        INSERT INTO phc_audit_log_t (
            pal_table_name, pal_record_id, pal_action, pal_user_id, 
            pal_username, pal_client_ip, pal_old_values, pal_new_values, pal_timestamp
        ) VALUES ($1, $2, $3, $4, $5, $6, $7::jsonb, $8::jsonb, CURRENT_TIMESTAMP)
    """, table_name, str(record_id), action, user_id, username, client_ip, old_json, new_json)

async def dispatch_notification(conn, recipient_user_id, recipient_role, title: str, message: str, link_url: str = None, category: str = "WORKFLOW"):
    """Dispatches an in-app notification to a specific user or role."""
    try:
        # Savepoint: a failed insert rolls back only the notification, not the caller's transaction.
        async with conn.transaction():
            await conn.execute("""
                INSERT INTO phc_user_notifications_t (
                    pun_recipient_user_id, pun_recipient_role, pun_title,
                    pun_message, pun_category, pun_link_url, pun_is_read, pun_created_at
                ) VALUES ($1, $2, $3, $4, $5, $6, FALSE, CURRENT_TIMESTAMP)
            """, recipient_user_id, recipient_role, title, message, category, link_url)
    except Exception as e:
        logger.warning(f"Notification dispatch notice: {e}")

APPROVAL_SETUP_SQL = """
    SELECT s.*, t.pat_approval_type_desc
    FROM phc_approval_setup_t s
    LEFT JOIN phc_approval_types_t t ON t.pat_approval_type = s.pas_approval_type
    WHERE LOWER(s.pas_table_name) = LOWER($1) AND s.pas_status = 'ACT'
      AND s.pas_company_id = (SELECT pus_company_id FROM phc_users_t WHERE pus_user_id = $2)
      AND s.pas_start_date <= CURRENT_DATE AND (s.pas_end_date IS NULL OR s.pas_end_date >= CURRENT_DATE)
    ORDER BY s.pas_appr_seq
    LIMIT 1
"""

# shortcut: approval events store the record id as bigint (pae_event_table_pk_id), so tables with non-integer primary keys cannot use approvals; widen that column to text to upgrade
def approval_record_id(record_id):
    """Record id as stored in phc_approval_events_t, or None when it is not an integer."""
    try:
        return int(str(record_id).strip())
    except (TypeError, ValueError):
        return None

def workflow_status_column(column_names):
    """The column an approval workflow drives (first *_status / status / *_state), or None."""
    # *_record_status only marks a record retired (ACT/INA); approvals never drive it.
    return next((c for c in column_names if (c.lower().endswith(('_status', '_state')) or c.lower() == 'status')
                 and not c.lower().endswith('_record_status')), None)

async def get_approval_setup(conn, table_name: str, user_id):
    """The active approval setup governing table_name for the user's company, or None."""
    try:
        # Savepoint: a failed lookup must not abort the caller's save transaction.
        async with conn.transaction():
            return await conn.fetchrow(APPROVAL_SETUP_SQL, table_name, user_id)
    except Exception as e:
        logger.warning(f"Approval setup lookup failed for {table_name}: {e}")
        return None

async def get_approval_workflow_info(conn, table_name: str, record_id: str, row_data: dict, user_id: int, user_role: str):
    """
    Dynamically inspects if a workflow rule is configured for the table.
    Calculates current status, required role, eligibility to submit/approve/reject,
    and fetches recent sign-off history.
    """
    if not table_name or not row_data:
        return None

    setup = await get_approval_setup(conn, table_name, user_id)
    rec_id = approval_record_id(record_id)
    if not setup or rec_id is None:
        return None
    
    # Detect record status column
    status_col = workflow_status_column(row_data.keys())
    raw_status = str(row_data.get(status_col) or 'DFT').upper() if status_col else 'DFT'
    
    is_pending = raw_status in ('PND', 'PENDING', 'SUBMITTED', 'IN_REVIEW', 'P')
    is_approved = raw_status in ('ACT', 'APPROVED', 'ACTIVE', 'A')
    is_rejected = raw_status in ('REJ', 'REJECTED', 'R')
    is_draft = not (is_pending or is_approved or is_rejected)
    
    req_role = setup['pas_appr_role_type'] or 'ADM'
    can_approve = (user_role == 'ADM' or user_role == req_role)
    # Server rule: whoever submitted the record cannot approve it.
    if can_approve:
        submitter_id = await conn.fetchval("""
            SELECT pae_user_id FROM phc_approval_events_t
            WHERE pae_event_table = $1 AND pae_event_table_pk_id = $2 AND pae_action = 'SUBMIT'
            ORDER BY pae_created DESC
            LIMIT 1
        """, table_name.lower(), rec_id)
        if submitter_id is not None and str(submitter_id) == str(user_id):
            can_approve = False
    can_submit = is_draft or is_rejected or is_approved
    is_locked = is_pending and setup['pas_auto_lock_on_submit'] and not can_approve

    # Fetch last 5 events
    events = await conn.fetch("""
        SELECT pae_action, pae_username, pae_user_role, pae_decision_notes, pae_esig_hash, pae_created
        FROM phc_approval_events_t
        WHERE pae_event_table = $1 AND pae_event_table_pk_id = $2
        ORDER BY pae_created DESC
        LIMIT 5
    """, table_name.lower(), rec_id)
    
    event_list = []
    for ev in events:
        event_list.append({
            "action": ev['pae_action'],
            "username": ev['pae_username'],
            "role": ev['pae_user_role'],
            "comments": ev['pae_decision_notes'] or "",
            "esig_hash": ev['pae_esig_hash'] or "",
            "timestamp": ev['pae_created'].strftime('%Y-%m-%d %H:%M:%S') if ev['pae_created'] else ""
        })

    return {
        "is_active": True,
        "type_name": setup['pat_approval_type_desc'] or setup['pas_approval_type'] or 'Standard Approval',
        "status_col": status_col,
        "current_status": raw_status,
        "is_pending": is_pending,
        "is_approved": is_approved,
        "is_rejected": is_rejected,
        "is_draft": is_draft,
        "is_locked": is_locked,
        "can_approve": can_approve,
        "can_submit": can_submit,
        "required_role": req_role,
        "require_esig": bool(setup['pas_require_esig']),
        "recent_events": event_list
    }

