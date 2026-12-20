import os
os.environ.setdefault("JWT_SECRET", "test-secret")

import asyncio
import json
import time
from types import SimpleNamespace

import jwt

from app import auth


def test_build_modules_tree_empty_returns_tuple():
    result = asyncio.run(auth.build_modules_tree(None, {}, {}, {"x": []}))
    assert result == ({}, {"x": []})


def _request(token=None, path="/api/data", headers=None, pool=None):
    cookies = {"auth_token": token} if token else {}
    # app.ctx has no pool: any request that reached the DB branch would get 503, not 401
    app_ctx = SimpleNamespace(pool=pool) if pool else SimpleNamespace()
    return SimpleNamespace(cookies=cookies, path=path, ctx=SimpleNamespace(), headers=headers or {},
                           app=SimpleNamespace(ctx=app_ctx))


async def _handler(request):
    raise AssertionError("handler must not run")

_protected = auth.check_auth(_handler)


def _assert_401(token):
    res = asyncio.run(_protected(_request(token)))
    assert res.status == 401
    assert json.loads(res.body) == {"error": "Unauthorized"}


def test_check_auth_missing_cookie():
    _assert_401(None)


def test_check_auth_wrong_secret():
    _assert_401(jwt.encode({"user_id": 1, "session_id": "s"}, "other-secret", algorithm="HS256"))


def test_check_auth_expired_token():
    token = jwt.encode({"user_id": 1, "session_id": "s", "exp": int(time.time()) - 60},
                       auth.JWT_SECRET, algorithm="HS256")
    _assert_401(token)


def test_rate_limiter_blocks_and_clears():
    auth.LOGIN_ATTEMPTS.clear()
    ip = "10.0.0.1"
    for _ in range(auth.MAX_LOGIN_ATTEMPTS):
        assert auth.check_login_rate_limit(ip)[0]
        auth.record_login_attempt(ip)
    allowed, wait = auth.check_login_rate_limit(ip)
    assert not allowed and wait > 0
    auth.record_login_attempt(ip, success=True)
    assert auth.check_login_rate_limit(ip) == (True, 0)


def test_rate_limiter_sweeps_stale_ips():
    auth.LOGIN_ATTEMPTS.clear()
    stale = time.time() - auth.RATE_LIMIT_WINDOW - 1
    for i in range(1500):
        auth.LOGIN_ATTEMPTS[f"1.1.{i // 256}.{i % 256}"] = [stale]
    auth.LOGIN_ATTEMPTS["fresh"] = [time.time()]
    auth.record_login_attempt("2.2.2.2")
    assert set(auth.LOGIN_ATTEMPTS) == {"fresh", "2.2.2.2"}


class _FakeConn:
    def __init__(self, key_row):
        self.key_row, self.hashes = key_row, []

    async def fetchrow(self, sql, *args):
        self.hashes.append(args[0])
        return self.key_row

    async def fetch(self, sql, *args):  # authorized screens for an ADM user
        return [{"psn_screen_code": "PHC_EMP_T", "psn_screen_name": "Employees", "module_name": "HR"}]


class _FakePool:
    def __init__(self, conn):
        self.conn = conn

    def acquire(self):
        pool = self

        class _Ctx:
            async def __aenter__(self):
                return pool.conn

            async def __aexit__(self, *exc):
                return False
        return _Ctx()


def test_api_key_without_pool_is_401():
    res = asyncio.run(_protected(_request(headers={"authorization": "Bearer erp_abc"})))
    assert res.status == 401


def test_unknown_or_revoked_api_key_is_401():
    conn = _FakeConn(None)
    res = asyncio.run(_protected(_request(headers={"authorization": "Bearer erp_abc"}, pool=_FakePool(conn))))
    assert res.status == 401
    assert conn.hashes == [auth.hash_api_key("erp_abc")]  # only the hash is looked up


def test_inactive_user_api_key_is_401():
    row = {"pak_key_id": 3, "pus_user_id": 9, "pus_user_name": "aibot", "pus_user_type": "STD", "pus_status": "INA"}
    res = asyncio.run(_protected(_request(headers={"authorization": "Bearer erp_abc"}, pool=_FakePool(_FakeConn(row)))))
    assert res.status == 401


def test_valid_api_key_acts_as_its_user():
    row = {"pak_key_id": 3, "pus_user_id": 9, "pus_user_name": "aibot", "pus_user_type": "ADM", "pus_status": "ACT"}
    seen = {}

    async def handler(request):
        seen.update(vars(request.ctx))
        return "ok"

    req = _request(headers={"authorization": "Bearer erp_abc"}, pool=_FakePool(_FakeConn(row)))
    assert asyncio.run(auth.check_auth(handler)(req)) == "ok"
    assert seen["user_id"] == 9 and seen["username"] == "aibot" and seen["api_key_id"] == 3
    assert seen["session_id"] is None and seen["all_tables"] == {"phc_emp_t": "Employees"}


def test_csrf_needed_for_cookie_sessions_but_not_api_keys():
    from app.utils import csrf_ok, generate_csrf_token
    cookie_req = SimpleNamespace(ctx=SimpleNamespace(session_id="s1"))
    assert not csrf_ok(cookie_req, None)
    assert csrf_ok(cookie_req, generate_csrf_token("s1"))
    assert csrf_ok(SimpleNamespace(ctx=SimpleNamespace(session_id=None, api_key_id=3)), None)
