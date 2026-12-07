#!/usr/bin/env bash
# Airflow process entrypoint. The admin password is read from the environment
# (AIRFLOW_ADMIN_PASSWORD in .env); it is never written on the compose command line.
set -euo pipefail

if [ -z "${AIRFLOW_ADMIN_PASSWORD:-}" ]; then
  echo "Set AIRFLOW_ADMIN_PASSWORD in .env" >&2
  exit 1
fi

airflow db migrate
python - <<'PY'
import os
import subprocess

subprocess.run(
    [
        "airflow",
        "users",
        "create",
        "-u",
        os.environ.get("AIRFLOW_ADMIN_USER") or "airflow",
        "-p",
        os.environ["AIRFLOW_ADMIN_PASSWORD"],
        "-f",
        "Airflow",
        "-l",
        "Admin",
        "-r",
        "Admin",
        "-e",
        "airflow@example.com",
    ],
    check=False,
)
PY
airflow api-server -p 8080 &
airflow dag-processor &
if [ "${AIRFLOW_ENABLE_TRIGGERER:-false}" = "true" ]; then
  airflow triggerer &
fi
exec airflow scheduler
