import os
os.environ.setdefault("JWT_SECRET", "test-secret")

import asyncio
from app.utils import resolve_lookup_type
from app import database
from app.routes.api import apply_org_scope


def test_uom_columns_use_uom_lookup():
    for col in ("pcv_uom", "pim_primary_uom_code", "ppm_capacity_uom", "pcv_product_mdd_uom"):
        assert resolve_lookup_type(col) == "PCV_UOM"
    assert resolve_lookup_type("pum_uom_category") == "UOM_CLASS"
    assert resolve_lookup_type("pmat_base_uom_id") == "BASE_UOM_ID"  # ids stay FKs to the UOM master
    assert resolve_lookup_type("pum_uom_code") == "UOM_CODE"  # the master's own columns are not dropdowns
    assert resolve_lookup_type("pim_dual_uom_flag") == "DUAL_UOM_FLAG"


def test_qualified_id_columns_resolve(monkeypatch):
    pks = {"phc_uom_master_t": "pum_uom_id", "phc_emp_t": "pem_emp_id", "phc_partners_t": "part_partner_id",
           "phc_users_t": "pus_user_id", "phc_orgs_t": "pos_org_id", "misc_t": "id"}
    monkeypatch.setitem(database.SCHEMA_CACHE, "pks", pks)
    monkeypatch.setitem(database.SCHEMA_CACHE, "pks_loaded", True)
    monkeypatch.setitem(database.SCHEMA_CACHE, "fks", {"t": {}})
    run = lambda col: asyncio.run(database.resolve_fk_details(None, "t", col))
    assert run("pmat_base_uom_id") == ("phc_uom_master_t", "pum_uom_id")
    assert run("pea_mgr_emp_id") == ("phc_emp_t", "pem_emp_id")
    assert run("pem_manager_id") == ("phc_emp_t", "pem_emp_id")
    assert run("pcv_trainer_employee_id") == ("phc_emp_t", "pem_emp_id")
    assert run("pmat_vendor_id") == ("phc_partners_t", "part_partner_id")
    assert run("pun_recipient_user_id") == ("phc_users_t", "pus_user_id")
    assert run("pmat_org_id") == ("phc_orgs_t", "pos_org_id")
    assert run("pmat_hsn_id") == (None, None)


class OrgConn:
    def __init__(self, orgs):  # orgs: {org_id: company_id}
        self.orgs = orgs

    async def fetch(self, q, company):
        return [{"pos_org_id": o} for o, c in self.orgs.items() if c == company][:2]

    async def fetchval(self, q, org_id, company):
        return 1 if self.orgs.get(org_id) == company else None


SCHEMA = {"pmat_material_id": {}, "pmat_org_id": {}, "pmat_company_id": {}}


def _run(conn, data, company=7, is_insert=True):
    return asyncio.run(apply_org_scope(conn, data, SCHEMA, "pmat_material_id", company, is_insert))


def test_org_defaults_to_the_only_company_org():
    data = {}
    assert _run(OrgConn({3: 7, 9: 8}), data) is None and data["pmat_org_id"] == 3


def test_org_left_blank_when_company_has_several():
    data = {}
    assert _run(OrgConn({3: 7, 4: 7}), data) is None and "pmat_org_id" not in data


def test_org_from_other_company_rejected():
    assert _run(OrgConn({3: 7, 9: 8}), {"pmat_org_id": "9"}) == "That organization does not belong to your company."
    assert _run(OrgConn({3: 7}), {"pmat_org_id": "3"}) is None
    assert _run(OrgConn({3: 7}), {"pmat_org_id": "x"}) == "Invalid organization."


class CheckConn:
    async def fetch(self, q, table):
        return [{"d": "CHECK (((pcv_status)::text = ANY ((ARRAY['In-Progress'::character varying, 'Completed'::character varying, 'It''s ok'::character varying])::text[])))"},
                {"d": "CHECK ((pcv_qty > 0))"}]


def test_check_constraint_values_become_options(monkeypatch):
    monkeypatch.setitem(database.SCHEMA_CACHE, "checks", {})
    opts = asyncio.run(database.get_check_options(CheckConn(), "pcv_x_t", "pcv_status"))
    assert [o["id"] for o in opts] == ["In-Progress", "Completed", "It's ok"]
    assert asyncio.run(database.get_check_options(CheckConn(), "pcv_x_t", "pcv_qty")) == []


def test_sidebar_natural_order():
    from app.auth import natural_key
    names = ["Countries Master", "10-Product SKUs", "2-Product Sub Categories", "1-Product Category",
             "5B-Product Attributes Details Template", "5A-Product Attributes Master Template", "item type"]
    assert sorted(names, key=natural_key) == [
        "1-Product Category", "2-Product Sub Categories", "5A-Product Attributes Master Template",
        "5B-Product Attributes Details Template", "10-Product SKUs", "Countries Master", "item type"]


def test_only_a_records_own_status_uses_the_general_status_list():
    for col in ("status", "pem_status", "pcv_record_status"):
        assert resolve_lookup_type(col) == "GEN_STATUS"
    assert resolve_lookup_type("pem_marital_status") == "MARITAL_STATUS"
    assert resolve_lookup_type("pcv_result_status") == "RESULT_STATUS"  # callers then try PCV_RESULT_STATUS
