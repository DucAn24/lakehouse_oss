#!/bin/sh
set -eu

echo "Starting connector registration process..."

CONNECT_URL="${CONNECT_URL:-http://localhost:8083}"
POSTGRES_USER="${POSTGRES_USER:-postgres}"
POSTGRES_DB="${POSTGRES_DB:-orders}"
if [ -z "${POSTGRES_PASSWORD:-}" ]; then
  echo "ERROR: POSTGRES_PASSWORD is not set" >&2
  exit 1
fi
export POSTGRES_USER POSTGRES_PASSWORD POSTGRES_DB

RETRIES=0
MAX_RETRIES=40
SLEEP_INTERVAL=5

echo "Waiting for Kafka Connect REST API to become available..."

until curl -sf "${CONNECT_URL}/connectors" >/dev/null 2>&1; do
  RETRIES=$((RETRIES + 1))
  echo "  -> Still waiting... (try ${RETRIES}/${MAX_RETRIES})"
  sleep "${SLEEP_INTERVAL}"
  if [ "${RETRIES}" -ge "${MAX_RETRIES}" ]; then
    echo "Timeout: Kafka Connect REST API not ready after $((RETRIES * SLEEP_INTERVAL))s" >&2
    exit 1
  fi
done

echo "Kafka Connect REST API is ready!"
echo "Registering connectors from JSON files..."

CONNECTORS_DIR="$(dirname "$0")"
FOUND=false
FAILED=0

render_connector() {
  awk '
    function json_escape(s) {
      gsub(/\\/, "\\\\", s)
      gsub(/"/, "\\\"", s)
      gsub(/&/, "\\\\&", s)
      return s
    }
    BEGIN {
      u = json_escape(ENVIRON["POSTGRES_USER"])
      p = json_escape(ENVIRON["POSTGRES_PASSWORD"])
      d = json_escape(ENVIRON["POSTGRES_DB"])
    }
    {
      gsub(/\$\{POSTGRES_USER\}/, u)
      gsub(/\$\{POSTGRES_PASSWORD\}/, p)
      gsub(/\$\{POSTGRES_DB\}/, d)
      print
    }
  ' "$1"
}

for f in "${CONNECTORS_DIR}"/*.json; do
  if [ -f "$f" ]; then
    FOUND=true
    echo "-> Registering connector: $f"
    BODY_FILE="$(mktemp)"
    HTTP_CODE="$(render_connector "$f" | curl -sS -o "${BODY_FILE}" -w '%{http_code}' \
      -X POST -H "Content-Type: application/json" --data-binary @- "${CONNECT_URL}/connectors")" || HTTP_CODE="000"

    case "${HTTP_CODE}" in
      200|201)
        echo "Registered: $f (HTTP ${HTTP_CODE})"
        ;;
      409)
        echo "Already registered: $f (HTTP 409)"
        ;;
      *)
        echo "FAILED: $f (HTTP ${HTTP_CODE}): $(cat "${BODY_FILE}")" >&2
        FAILED=$((FAILED + 1))
        ;;
    esac
    rm -f "${BODY_FILE}"
  fi
done

if [ "${FOUND}" = false ]; then
  echo "No connector JSON files found in ${CONNECTORS_DIR}"
fi

if [ "${FAILED}" -gt 0 ]; then
  echo "${FAILED} connector(s) failed to register" >&2
  exit 1
fi

echo "All connectors processed!"
