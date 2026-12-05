#!/usr/bin/env bash
# Run the service locally without Docker (uses .venv if present).
# Defaults match the Compose demo profile: ring N=6, quota 8 segments.
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$REPO_ROOT"

PYTHON="${PYTHON:-}"
if [ -z "$PYTHON" ]; then
  if [ -x "$REPO_ROOT/.venv/bin/python" ]; then
    PYTHON="$REPO_ROOT/.venv/bin/python"
  else
    PYTHON="$(command -v python3)"
  fi
fi

if ! "$PYTHON" -c 'import fastapi, uvicorn' 2>/dev/null; then
  cat >&2 <<'EOF'
Python dependencies are missing. Install them first, e.g.:

  python3 -m venv .venv --without-pip   # if your distro lacks ensurepip,
  /path/to/get-pip.py .venv             # bootstrap pip into the venv
  .venv/bin/pip install -r requirements.txt

or simply use Docker Compose:  docker compose up -d --build
EOF
  exit 1
fi

export DATA_DIR="${DATA_DIR:-$REPO_ROOT/data-local}"
export RING_KEEP_SEGMENTS="${RING_KEEP_SEGMENTS:-6}"
export PRESERVE_QUOTA_SEGMENTS="${PRESERVE_QUOTA_SEGMENTS:-8}"
export APP_HOST="${APP_HOST:-127.0.0.1}"
export APP_PORT="${APP_PORT:-8000}"

echo "[run_local] DATA_DIR=$DATA_DIR RING_KEEP=$RING_KEEP_SEGMENTS QUOTA=$PRESERVE_QUOTA_SEGMENTS"
exec "$PYTHON" -m uvicorn app.main:app --host "$APP_HOST" --port "$APP_PORT"
