@AGENTS.md

# Claude Code notes

- Host is Windows: use PowerShell / `curl.exe`; compose commands run from the repo root.
- Never commit `.env`; keep `.env.example` placeholders intact.
- Code is bind-mounted, so edits to `spark/app`, `airflow/dags`, `dbt/`, `api/`, `catalog-api/` need no rebuild. Rebuild only for Dockerfile / `requirements.txt` / `portal/` changes (`docker compose --profile apps build portal`).
- Before finishing any change run the `verify` skill (or the commands under "Verify" in AGENTS.md).
- New tables touch several places (registry, DQ rules, DAG, fixtures); use the `add-silver-table` / `add-gold-model` skills.

Project skills (`.claude/skills/`): `verify`, `add-silver-table`, `add-gold-model`, `add-api-endpoint`, `stack-ops`, `trigger-dag`, `debug-pipeline`, `ship-pr`, `grill-me`.
Auto-hooks (`.claude/settings.json`): `guard_env.py` (blocks `.env` edits), `guard_bash.py` (blocks `docker compose down -v` and force-push to `master`), `ruff_check.py` (lints edited `.py` files incl. `tests/`), `layout_check.py` (validates `check_spark_layout.py` and `docker-compose.yml` on edit).
