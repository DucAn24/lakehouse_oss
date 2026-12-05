"""PostToolUse (Edit|Write): run ruff on edited Python files in the linted dirs."""
import json
import os
import subprocess
import sys

DIRS = ("api", "airflow/dags", "spark/app", "scripts", "catalog-api", "tests")
data = json.load(sys.stdin)
path = (data.get("tool_input") or {}).get("file_path", "")
root = os.environ.get("CLAUDE_PROJECT_DIR") or os.getcwd()
rel = os.path.relpath(path, root).replace("\\", "/") if path else ""
if not rel.endswith(".py") or not rel.startswith(tuple(d + "/" for d in DIRS)):
    sys.exit(0)
r = subprocess.run(["ruff", "check", path], capture_output=True, text=True)
if r.returncode:
    print(r.stdout + r.stderr, file=sys.stderr)
    sys.exit(2)
