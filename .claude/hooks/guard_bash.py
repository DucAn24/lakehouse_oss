"""PreToolUse (Bash): block destructive commands that wipe volumes or force-push master."""
import json
import re
import sys

cmd = (json.load(sys.stdin).get("tool_input") or {}).get("command", "")

BLOCKED = [
    (
        re.compile(r"\bdocker\s+compose\b[^\n]*\bdown\b[^\n]*(?:\s-v\b|\s--volumes\b)", re.IGNORECASE),
        "Blocked: 'docker compose down -v' wipes all Postgres/S3/Kafka/Grafana data volumes. Ask the user first.",
    ),
    (
        re.compile(r"\bgit\s+push\b[^\n]*(?:--force|-f)\b[^\n]*\b(master|main)\b", re.IGNORECASE),
        "Blocked: force-pushing to master/main is not allowed.",
    ),
]

for pattern, message in BLOCKED:
    if pattern.search(cmd):
        print(message, file=sys.stderr)
        sys.exit(2)
