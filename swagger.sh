#!/usr/bin/env bash
set -euo pipefail

if [ -x ".venv/Scripts/python.exe" ]; then
    PYTHON=".venv/Scripts/python.exe"
elif [ -x ".venv/bin/python" ]; then
    PYTHON=".venv/bin/python"
else
    PYTHON="python"
fi

PORT="${1:-8080}"
API_URL="${2:-http://127.0.0.1:8001}"

exec "$PYTHON" swagger_server.py --port "$PORT" --api-url "$API_URL"
