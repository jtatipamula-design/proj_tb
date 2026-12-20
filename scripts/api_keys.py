"""Create, list and revoke API keys for scripts and AI agents.

    python scripts/api_keys.py create <username> "<label>"
    python scripts/api_keys.py list
    python scripts/api_keys.py revoke <key_id>

A key acts as its user: same roles, screens, company scope and audit trail. Give an AI agent
its own user with only the screens it needs, and a random password nobody keeps, so it cannot
sign in to the UI or give an electronic signature: approvals that need one stay with people.
The key is printed once; only its SHA-256 is stored.
"""
import asyncio
import os
import secrets
import sys

import asyncpg

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
try:
    from dotenv import load_dotenv
    load_dotenv()
except Exception:
    pass
os.environ.setdefault("JWT_SECRET", "unused-by-this-script")
from app.auth import hash_api_key  # noqa: E402


async def main(argv):
    conn = await asyncpg.connect(os.environ["DATABASE_URL"])
    try:
        if argv[:1] == ["create"] and len(argv) == 3:
            user = await conn.fetchrow(
                "SELECT pus_user_id, pus_status FROM phc_users_t WHERE LOWER(pus_user_name) = LOWER($1)", argv[1])
            if not user:
                sys.exit(f"No user named {argv[1]!r}.")
            if user["pus_status"] == "INA":
                sys.exit(f"User {argv[1]!r} is inactive.")
            raw = "erp_" + secrets.token_urlsafe(32)
            key_id = await conn.fetchval(
                "INSERT INTO phc_api_keys_t (pak_user_id, pak_label, pak_key_prefix, pak_key_hash) "
                "VALUES ($1, $2, $3, $4) RETURNING pak_key_id",
                user["pus_user_id"], argv[2][:100], raw[:12], hash_api_key(raw))
            print(f"Key {key_id} created. Copy it now, it is not shown again:\n\n{raw}\n")
        elif argv == ["list"]:
            rows = await conn.fetch(
                "SELECT k.pak_key_id, u.pus_user_name, k.pak_label, k.pak_key_prefix, k.pak_created_at, "
                "k.pak_last_used_at, k.pak_revoked_at FROM phc_api_keys_t k "
                "JOIN phc_users_t u ON u.pus_user_id = k.pak_user_id ORDER BY k.pak_key_id")
            for r in rows:
                state = f"revoked {r['pak_revoked_at']:%Y-%m-%d}" if r["pak_revoked_at"] else "active"
                used = f"{r['pak_last_used_at']:%Y-%m-%d %H:%M}" if r["pak_last_used_at"] else "never"
                print(f"{r['pak_key_id']:>4}  {r['pus_user_name']:<10}  {r['pak_key_prefix']}...  {state:<18}  last used {used}  {r['pak_label']}")
            if not rows:
                print("No API keys.")
        elif argv[:1] == ["revoke"] and len(argv) == 2 and argv[1].isdigit():
            done = await conn.execute(
                "UPDATE phc_api_keys_t SET pak_revoked_at = CURRENT_TIMESTAMP WHERE pak_key_id = $1 AND pak_revoked_at IS NULL",
                int(argv[1]))
            print("Revoked." if done.endswith(" 1") else "No active key with that id.")
        else:
            sys.exit(__doc__)
    finally:
        await conn.close()


if __name__ == "__main__":
    asyncio.run(main(sys.argv[1:]))
