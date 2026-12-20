"""MCP server that lets an AI assistant (Claude Desktop, Claude Code, ...) use Brihas ERP.

It speaks MCP over stdio and calls the ERP's JSON API with an API key, so the assistant has
exactly the screens, company scope and write rules of the key's user, and every change lands
in the audit trail under that user. Standard library only.

    ERP_URL=https://your-erp.example.com  ERP_API_KEY=erp_...  python scripts/mcp_server.py

Claude Code:  claude mcp add erp --env ERP_URL=... --env ERP_API_KEY=... -- python scripts/mcp_server.py
"""
import json
import os
import sys
import urllib.error
import urllib.parse
import urllib.request

ERP_URL = os.environ.get("ERP_URL", "http://localhost:10000").rstrip("/")
ERP_API_KEY = os.environ.get("ERP_API_KEY", "")

FILTER_OPS = ["contains", "not_contains", "starts_with", "ends_with", "equals", "not_equals",
              "greater_than", "less_than", "is_empty", "is_not_empty"]

_TABLE = {"type": "string", "description": "Table name from list_tables, e.g. phc_emp_t"}
_ID = {"type": "string", "description": "Primary key value of the record"}
_VALUES = {"type": "object", "description": "Column name -> value. Use describe_table for the columns, types and allowed values."}
_READ = {"readOnlyHint": True, "openWorldHint": False}
_WRITE = {"readOnlyHint": False, "destructiveHint": False, "openWorldHint": False}


def _obj(props, required=()):
    return {"type": "object", "properties": props, "required": list(required), "additionalProperties": False}


TOOLS = [
    {"name": "list_tables", "annotations": _READ,
     "description": "Every ERP table you may open, with its screen name, module and whether you may write it. Start here.",
     "inputSchema": _obj({})},
    {"name": "describe_table", "annotations": _READ,
     "description": "Columns of a table: type, required, max length, allowed values, which table a column links to, "
                    "and columns the server fills itself. Read this before creating or updating records.",
     "inputSchema": _obj({"table": _TABLE}, ["table"])},
    {"name": "search_records", "annotations": _READ,
     "description": "List records of a table, newest first, with optional text search, filters and sorting. Returns data, page, per_page and total.",
     "inputSchema": _obj({
         "table": _TABLE,
         "query": {"type": "string", "description": "Text to search for across all columns"},
         "filters": {"type": "array", "items": _obj({
             "col": {"type": "string"}, "op": {"type": "string", "enum": FILTER_OPS}, "val": {"type": "string"}}, ["col", "op"])},
         "sort": {"type": "array", "items": _obj({"col": {"type": "string"}, "dir": {"type": "string", "enum": ["asc", "desc"]}}, ["col", "dir"])},
         "page": {"type": "integer", "minimum": 1, "default": 1},
         "per_page": {"type": "integer", "minimum": 1, "maximum": 200, "default": 50},
     }, ["table"])},
    {"name": "get_record", "annotations": _READ,
     "description": "One record by primary key.",
     "inputSchema": _obj({"table": _TABLE, "id": _ID}, ["table", "id"])},
    {"name": "record_history", "annotations": _READ,
     "description": "Audit trail (who changed what, before and after) and approval history of one record.",
     "inputSchema": _obj({"table": _TABLE, "id": _ID}, ["table", "id"])},
    {"name": "my_notifications", "annotations": _READ,
     "description": "Notifications for your user, such as approvals waiting on you.",
     "inputSchema": _obj({})},
    {"name": "create_record", "annotations": _WRITE,
     "description": "Create a record. Returns the new id. Records under an approval workflow start as draft.",
     "inputSchema": _obj({"table": _TABLE, "values": _VALUES}, ["table", "values"])},
    {"name": "update_record", "annotations": _WRITE,
     "description": "Change some columns of a record; columns not given stay as they are. Records pending approval are locked.",
     "inputSchema": _obj({"table": _TABLE, "id": _ID, "values": _VALUES}, ["table", "id", "values"])},
    {"name": "retire_record", "annotations": {**_WRITE, "destructiveHint": True},
     "description": "Retire a record (set it inactive). Nothing is deleted; the audit trail keeps it.",
     "inputSchema": _obj({"table": _TABLE, "id": _ID}, ["table", "id"])},
    {"name": "workflow_transition", "annotations": _WRITE,
     "description": "Move a record through its approval workflow: SUBMIT or RECALL your own, APPROVE or REJECT as an approver "
                    "(REJECT needs comments). Steps that need an electronic signature are left to people.",
     "inputSchema": _obj({"table": _TABLE, "id": _ID,
                          "transition": {"type": "string", "enum": ["SUBMIT", "RECALL", "APPROVE", "REJECT"]},
                          "comments": {"type": "string"}}, ["table", "id", "transition"])},
]


def erp(method, path, body=None, query=None):
    """(status, parsed JSON) for one ERP API call."""
    url = ERP_URL + path + ("?" + urllib.parse.urlencode(query) if query else "")
    req = urllib.request.Request(url, method=method, data=None if body is None else json.dumps(body).encode(),
                                 headers={"Authorization": f"Bearer {ERP_API_KEY}", "Accept": "application/json",
                                          "Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=60) as r:
            raw = r.read()
            return r.status, json.loads(raw) if raw else None
    except urllib.error.HTTPError as e:
        raw = e.read()
        try:
            return e.code, json.loads(raw)
        except ValueError:
            return e.code, {"error": f"HTTP {e.code} {e.reason}"}
    except (urllib.error.URLError, TimeoutError) as e:
        return 0, {"error": f"Cannot reach the ERP at {ERP_URL}: {getattr(e, 'reason', e)}"}


def seg(value):
    return urllib.parse.quote(str(value), safe="")


def run_tool(name, a):
    """(status, result) for one tool call."""
    t = seg(a.get("table", "")).lower()
    rid = seg(a.get("id", ""))
    if name == "list_tables":
        return erp("GET", "/api/schema")
    if name == "describe_table":
        return erp("GET", f"/api/schema/{t}")
    if name == "search_records":
        q = {"page": a.get("page", 1), "per_page": a.get("per_page", 50)}
        if a.get("query"):
            q["q"] = a["query"]
        if a.get("filters"):
            q["filters"] = json.dumps(a["filters"])
        if a.get("sort"):
            q["sort_rules"] = json.dumps(a["sort"])
        return erp("GET", f"/api/{t}", query=q)
    if name == "get_record":
        return erp("GET", f"/api/{t}/{rid}")
    if name == "record_history":
        s1, audit = erp("GET", f"/api/audit/{t}/{rid}")
        s2, approvals = erp("GET", f"/api/workflow/history/{t}/{rid}")
        return max(s1, s2), {"audit": audit, "approvals": approvals}
    if name == "my_notifications":
        return erp("GET", "/api/notifications")
    if name == "create_record":
        return erp("POST", f"/api/{t}", body=a.get("values") or {})
    if name == "update_record":
        return erp("PUT", f"/api/{t}/{rid}", body=a.get("values") or {})
    if name == "retire_record":
        return erp("DELETE", f"/api/{t}/{rid}")
    if name == "workflow_transition":
        return erp("POST", "/api/workflow/transition", body={
            "table_name": a.get("table"), "record_id": str(a.get("id", "")),
            "transition": a.get("transition"), "comments": a.get("comments", "")})
    return 400, {"error": f"Unknown tool {name}"}


def handle(msg):
    """JSON-RPC response for one message, or None for a notification."""
    method, mid, params = msg.get("method"), msg.get("id"), msg.get("params") or {}
    if mid is None:
        return None
    if method == "initialize":
        result = {"protocolVersion": params.get("protocolVersion", "2025-06-18"),
                  "capabilities": {"tools": {}},
                  "serverInfo": {"name": "brihas-erp", "version": "1.0.0"},
                  "instructions": "Brihas ERP. Call list_tables first, then describe_table before writing. "
                                  "Records are retired, never deleted. Confirm writes with the user."}
    elif method == "ping":
        result = {}
    elif method == "tools/list":
        result = {"tools": TOOLS}
    elif method == "tools/call":
        if not ERP_API_KEY:
            status, data = 0, {"error": "ERP_API_KEY is not set for the MCP server."}
        else:
            status, data = run_tool(params.get("name"), params.get("arguments") or {})
        result = {"content": [{"type": "text", "text": json.dumps(data, indent=1, default=str)}],
                  "isError": not (200 <= status < 300)}
    else:
        return {"jsonrpc": "2.0", "id": mid, "error": {"code": -32601, "message": f"Method not found: {method}"}}
    return {"jsonrpc": "2.0", "id": mid, "result": result}


def main():
    sys.stdin.reconfigure(encoding="utf-8")  # MCP is UTF-8; Windows consoles default to a code page
    sys.stdout.reconfigure(encoding="utf-8")
    for line in sys.stdin:
        if not line.strip():
            continue
        try:
            reply = handle(json.loads(line))
        except Exception as e:  # a bad message must not kill the server
            reply = {"jsonrpc": "2.0", "id": None, "error": {"code": -32700, "message": str(e)}}
        if reply is not None:
            sys.stdout.write(json.dumps(reply) + "\n")
            sys.stdout.flush()


if __name__ == "__main__":
    main()
