#!/bin/sh
set -eu

if [ -n "${API_KEY:-}" ]; then
    case "$API_KEY" in
        *[\"\;\$\`\\]*|*[[:space:]]*)
            echo "ERROR: API_KEY contains characters unsafe for nginx configuration (quotes, semicolons, \$, backticks, backslashes, or whitespace)." >&2
            exit 1
            ;;
    esac
fi
