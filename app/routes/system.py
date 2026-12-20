import time
from datetime import datetime
from sanic import Blueprint, response
from app.utils import add_security_headers, render_template
from app.auth import check_auth
from app.config import logger

system_bp = Blueprint("system_routes")
SERVER_START_TIME = time.time()
# -----------------------------------------------------------------------------
@system_bp.route('/health', methods=['GET'])
async def health_check(request):
    uptime = round(time.time() - SERVER_START_TIME, 2)
    return add_security_headers(response.json({
        "status": "healthy",
        "service": "Brihas ERP",
        "uptime_seconds": uptime,
        "timestamp": datetime.now().isoformat()
    }))

@system_bp.route('/ready', methods=['GET'])
async def readiness_check(request):
    if not hasattr(request.app.ctx, 'pool') or request.app.ctx.pool is None:
        return add_security_headers(response.json({"status": "unready", "error": "Database pool uninitialized"}, status=503))
    try:
        async with request.app.ctx.pool.acquire() as conn:
            val = await conn.fetchval("SELECT 1")
            if val == 1:
                return add_security_headers(response.json({
                    "status": "ready",
                    "database": "connected",
                    "timestamp": datetime.now().isoformat()
                }))
    except Exception as e:
        logger.error(f"Readiness probe error: {e}")
        # Unauthenticated endpoint: the error text can name the database host, so it stays in the log only.
        return add_security_headers(response.json({"status": "unready", "error": "Database unreachable"}, status=503))
    return add_security_headers(response.json({"status": "unready"}, status=503))

# -----------------------------------------------------------------------------
# OPENAPI 3.0 DYNAMIC DOCS
# -----------------------------------------------------------------------------
@system_bp.route('/docs', methods=['GET'])
@check_auth
async def swagger_ui(request):
    return render_template('swagger.html', request=request)

@system_bp.route('/openapi.json', methods=['GET'])
@check_auth
async def openapi_spec(request):
    user_id = request.ctx.user_id
    role = request.ctx.role
    
    async with request.app.ctx.pool.acquire() as conn:
        auth_tables = request.ctx.all_tables
        
        paths = {
            "/api/schema": {"get": {"tags": ["schema"], "summary": "Tables you may open, with module and write access",
                                    "responses": {"200": {"description": "Object with tables"}}}},
            "/api/schema/{table}": {"get": {"tags": ["schema"], "summary": "Columns of one table: types, required, links, allowed values",
                                            "parameters": [{"name": "table", "in": "path", "required": True, "schema": {"type": "string"}}],
                                            "responses": {"200": {"description": "Table description"}}}},
        }
        tags = [{"name": "schema"}]
        for table_name in auth_tables.keys():
            tags.append({"name": table_name})
            
            paths[f"/api/{table_name}"] = {
                "get": {
                    "tags": [table_name],
                    "summary": f"List {table_name}",
                    "parameters": [
                        {"name": "page", "in": "query", "schema": {"type": "integer", "default": 1}},
                        {"name": "per_page", "in": "query", "schema": {"type": "integer", "default": 50, "maximum": 200}},
                        {"name": "q", "in": "query", "description": "Search text across all columns", "schema": {"type": "string"}},
                        {"name": "filters", "in": "query", "description": 'JSON list, e.g. [{"col": "name", "op": "contains", "val": "x"}]', "schema": {"type": "string"}},
                        {"name": "sort_rules", "in": "query", "description": 'JSON list, e.g. [{"col": "name", "dir": "asc"}]', "schema": {"type": "string"}}
                    ],
                    "responses": {"200": {"description": "Object with data, page, per_page and total"}}
                },
                "post": {
                    "tags": [table_name],
                    "summary": f"Create {table_name}",
                    "responses": {"200": {"description": "Successful Response"}}
                }
            }
            paths[f"/api/{table_name}/{{id}}"] = {
                "get": {
                    "tags": [table_name],
                    "summary": f"Get one {table_name} record",
                    "parameters": [{"name": "id", "in": "path", "required": True, "schema": {"type": "string"}}],
                    "responses": {"200": {"description": "Successful Response"}, "404": {"description": "Record not found"}}
                },
                "put": {
                    "tags": [table_name],
                    "summary": f"Update {table_name}",
                    "parameters": [{"name": "id", "in": "path", "required": True, "schema": {"type": "string"}}],
                    "responses": {"200": {"description": "Successful Response"}}
                },
                "delete": {
                    "tags": [table_name],
                    "summary": f"Delete {table_name}",
                    "parameters": [{"name": "id", "in": "path", "required": True, "schema": {"type": "string"}}],
                    "responses": {"200": {"description": "Successful Response"}}
                }
            }

    openapi = {
        "openapi": "3.0.0",
        "info": {
            "title": "Brihas ERP Dynamic API",
            "version": "1.0.0",
            "description": "Dynamically generated API based on authorized tables. Scripts and AI agents send "
                           "'Authorization: Bearer <API key>' (see scripts/api_keys.py); browser sessions use the login cookie and an X-CSRF-Token header."
        },
        "components": {"securitySchemes": {"apiKey": {"type": "http", "scheme": "bearer"}}},
        "security": [{"apiKey": []}],
        "tags": tags,
        "paths": paths
    }
    return add_security_headers(response.json(openapi))

