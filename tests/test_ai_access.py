import os
os.environ.setdefault("JWT_SECRET", "test-secret")

import json
import subprocess
import sys

from app.routes.read_api import column_note, describe_column

sys.path.insert(0, os.path.join(os.path.dirname(os.path.dirname(__file__)), "scripts"))
import mcp_server  # noqa: E402


def test_column_notes_flag_server_filled_columns():
    args = ("pem_emp_id", "pem_company_id", "pem_status")
    assert column_note("pem_created_by", *args)
    assert "company" in column_note("pem_company_id", *args)
    assert "workflow" in column_note("pem_status", *args)
    assert column_note("pem_emp_id", *args) == "Primary key."
    assert column_note("pem_first_name", *args) is None


def test_describe_column_required_only_for_user_input():
    plain = {"column_name": "pem_first_name", "data_type": "character varying", "is_nullable": "NO", "character_maximum_length": 50}
    assert describe_column(plain, "pem_emp_id", None, None, None) == {
        "name": "pem_first_name", "label": "First Name", "type": "character varying", "required": True, "max_length": 50}
    identity = {"column_name": "pem_emp_id", "data_type": "bigint", "is_nullable": "NO", "is_identity": "YES"}
    out = describe_column(identity, "pem_emp_id", "Primary key.", None, None)
    assert out["required"] is False and out["has_default"] is True
    fk = describe_column({"column_name": "pem_dept_id", "data_type": "bigint", "is_nullable": "YES"}, "x", None,
                         {"table": "phc_dept_t", "column": "pdt_dept_id"}, None)
    assert fk["references"]["table"] == "phc_dept_t" and fk["required"] is False


def test_mcp_initialize_and_tool_list():
    init = mcp_server.handle({"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {"protocolVersion": "2025-03-26"}})
    assert init["result"]["protocolVersion"] == "2025-03-26" and "tools" in init["result"]["capabilities"]
    names = {t["name"] for t in mcp_server.handle({"jsonrpc": "2.0", "id": 2, "method": "tools/list"})["result"]["tools"]}
    assert {"list_tables", "describe_table", "search_records", "create_record", "workflow_transition"} <= names
    assert mcp_server.handle({"jsonrpc": "2.0", "method": "notifications/initialized"}) is None
    assert mcp_server.handle({"jsonrpc": "2.0", "id": 3, "method": "nope"})["error"]["code"] == -32601


def test_mcp_tool_maps_to_api_call(monkeypatch):
    calls = []
    monkeypatch.setattr(mcp_server, "erp", lambda *a, **k: calls.append((a, k)) or (200, {"data": []}))
    monkeypatch.setattr(mcp_server, "ERP_API_KEY", "erp_x")
    res = mcp_server.handle({"jsonrpc": "2.0", "id": 4, "method": "tools/call", "params": {
        "name": "search_records", "arguments": {"table": "PHC_EMP_T", "filters": [{"col": "a", "op": "equals", "val": "1"}]}}})
    assert res["result"]["isError"] is False
    (method, path), kw = calls[0]
    assert method == "GET" and path == "/api/phc_emp_t"
    assert json.loads(kw["query"]["filters"]) == [{"col": "a", "op": "equals", "val": "1"}]


def test_mcp_without_key_reports_error_over_stdio():
    msgs = [{"jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": {"name": "list_tables", "arguments": {}}}]
    env = {k: v for k, v in os.environ.items() if k != "ERP_API_KEY"}
    out = subprocess.run([sys.executable, mcp_server.__file__], input="\n".join(json.dumps(m) for m in msgs) + "\n",
                         capture_output=True, text=True, env=env, timeout=30).stdout
    reply = json.loads(out.splitlines()[0])
    assert reply["result"]["isError"] is True and "ERP_API_KEY" in reply["result"]["content"][0]["text"]
