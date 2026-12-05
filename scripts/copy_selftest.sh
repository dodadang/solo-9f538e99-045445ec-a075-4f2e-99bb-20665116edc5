#!/usr/bin/env bash
# Self-test for the in-place copy API on a single-file export.
#
# Supervised failure injection: the copy failure test needs the live server
# itself to fail a disk write. Rather than trusting a request flag, this script
# starts a *second*, private server process with FAIL_AT_DST_BLOCK=2 and drives
# the failing copy against it, then checks that the destination reads back
# unchanged while the service is still running. The public server is never
# asked to inject a fault.
#
# Usage: BASE=http://127.0.0.1:8000 ./scripts/copy_selftest.sh
set -euo pipefail

BASE="${BASE:-http://127.0.0.1:8000}"
HERE="$(cd "$(dirname "$0")" && pwd)"
ROOT="$(dirname "$HERE")"
BLOCK_SIZE="${BLOCK_SIZE:-128}"

TMPDIR="$(mktemp -d)"
FAULT_PID=""
cleanup() {
  [ -n "$FAULT_PID" ] && kill "$FAULT_PID" 2>/dev/null || true
  rm -rf "$TMPDIR"
}
trap cleanup EXIT

PY="${PYTHON:-$ROOT/.venv/bin/python}"
[ -x "$PY" ] || PY="$(command -v python3)"

# --- 1. in-place copy semantics against the live server ---------------------
BASE="$BASE" python3 -I "$HERE/copy_semantics.py"

# --- 2. failure injection against a supervised private server --------------
FAULT_PORT="${FAULT_PORT:-8011}"
PYTHONPATH="$ROOT/app" DATA_FILE="$TMPDIR/fault.bin" BLOCK_SIZE="$BLOCK_SIZE" \
  FAIL_AT_DST_BLOCK=2 \
  nohup "$PY" -m uvicorn main:app --host 127.0.0.1 --port "$FAULT_PORT" \
  >"$TMPDIR/fault.log" 2>&1 &
FAULT_PID=$!
for _ in $(seq 1 50); do
  curl -fsS "http://127.0.0.1:$FAULT_PORT/stats" >/dev/null 2>&1 && break
  sleep 0.1
done

BASE="http://127.0.0.1:$FAULT_PORT" python3 -I "$HERE/copy_fault.py"

echo "COPY SELFTEST OK"
