"""PostToolUse (Edit|Write): run fast invariant checks when registry, DAGs, dbt models, or compose change."""
import json
import os
import subprocess
import sys

data = json.load(sys.stdin)
path = (data.get("tool_input") or {}).get("file_path", "")
if not path:
    sys.exit(0)

root = os.environ.get("CLAUDE_PROJECT_DIR") or os.getcwd()
rel = os.path.relpath(path, root).replace("\\", "/")

LAYOUT_TRIGGERS = (
    "spark/app/common/tables.py",
    "spark/app/common/quality.py",
    "airflow/dags/",
    "dbt/models/",
)

if rel == "docker-compose.yml":
    for extra in ([], ["--profile", "apps"]):
        r = subprocess.run(
            ["docker", "compose", "--env-file", ".env.example", *extra, "config", "-q"],
            cwd=root,
            capture_output=True,
            text=True,
        )
        if r.returncode:
            print(r.stdout + r.stderr, file=sys.stderr)
            sys.exit(2)
elif rel.startswith(LAYOUT_TRIGGERS):
    r = subprocess.run(
        [sys.executable, os.path.join(root, "scripts", "check_spark_layout.py")],
        cwd=root,
        capture_output=True,
        text=True,
    )
    if r.returncode:
        print(r.stdout + r.stderr, file=sys.stderr)
        sys.exit(2)
