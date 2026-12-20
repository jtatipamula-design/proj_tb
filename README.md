# Brihas ERP

A metadata-driven ERP web app built on **Sanic** (async web server), **asyncpg** (PostgreSQL driver) and **Jinja2** (server-rendered templates).
Screens are dynamic CRUD views over database tables registered in `phc_screens_t`, so adding a table to that registry exposes it in the UI, subject to role-based screen assignments.

- Database: PostgreSQL (hosted on Neon in production)
- Deployment: Render, using the `Procfile` (`web: python server.py`)

## Environment variables

| Variable | Required | Notes |
|---|---|---|
| `DATABASE_URL` | yes | PostgreSQL connection string |
| `JWT_SECRET` | yes | Long random string. The server refuses to start without it. |
| `PORT` | no | Defaults to `10000` |
| `WORKERS` | no | Sanic worker count, defaults to `1`. Keep it at `1`: login limits and caches are per process (see `app/config.py`). |

Put these in a `.env` file at the repo root for local development (it is git-ignored and must never be committed).

## Run locally

```bash
pip install -r requirements.txt
# create .env with DATABASE_URL and JWT_SECRET
python server.py
```

## Migrations

On startup the server applies any pending `migrations/*.sql` files in filename order and records each applied version in `phc_schema_migrations_t`. Name new files with a sortable prefix (for example `002_add_x.sql`).

## Styles (Tailwind)

`static/app.css` is a prebuilt, committed Tailwind v3.4.17 build, so deploys need no build step.
After adding or changing Tailwind classes in `templates/`, rebuild it with the
[standalone CLI](https://github.com/tailwindlabs/tailwindcss/releases/tag/v3.4.17) (no Node needed) and commit the result:

```bash
tailwindcss -c tailwind.config.js -o static/app.css --minify
```

## AI agents and scripts

The JSON API (`/api/...`, described at `/openapi.json`) also accepts `Authorization: Bearer <API key>`.
A key acts as its user: same screens, company scope and write rules, and every change is in the audit trail under that user.
Bearer requests need no CSRF token. Keys cannot change passwords, and revoking one takes effect on the next request.

1. Create a dedicated user for the agent (e.g. `aibot`) in the UI and give it a role with only the screens it needs.
   Give it a long random password and do not keep it: then nobody can sign in as it or give its electronic signature, so approvals that need one stay with people.
2. Create a key (shown once, only its hash is stored):

   ```bash
   python scripts/api_keys.py create aibot "Claude assistant"
   python scripts/api_keys.py list
   python scripts/api_keys.py revoke <key_id>
   ```

3. Connect an AI assistant through the MCP server in `scripts/mcp_server.py` (standard library only, runs on the assistant's machine).
   It offers these tools: list_tables, describe_table, search_records, get_record, record_history, my_notifications, create_record, update_record, retire_record and workflow_transition.

   ```bash
   claude mcp add erp --env ERP_URL=https://your-erp.example.com --env ERP_API_KEY=erp_... -- python scripts/mcp_server.py
   ```

   For Claude Desktop, add the same command and env to `claude_desktop_config.json` under `mcpServers`.

`GET /api/schema` lists the tables you may open. `GET /api/schema/<table>` describes one table's columns: type, required, max length, allowed values, the table a column links to, and the columns the server fills itself.

## Tests

```bash
python -m pytest tests -q
```
