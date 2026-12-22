#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "$0")" && pwd)"
cd "$ROOT"

mkdir -p \
  data \
  .runtime/tmp \
  .runtime/cache \
  .runtime/pycache \
  .runtime/logs \
  .runtime/webview \
  .runtime/home \
  .runtime/xdg-config \
  .runtime/xdg-data

export TMPDIR="$ROOT/.runtime/tmp"
export PYTHONPYCACHEPREFIX="$ROOT/.runtime/pycache"
export XDG_CACHE_HOME="$ROOT/.runtime/cache"
export XDG_CONFIG_HOME="$ROOT/.runtime/xdg-config"
export XDG_DATA_HOME="$ROOT/.runtime/xdg-data"
export HOME="$ROOT/.runtime/home"
export PYTHONNOUSERSITE=1

PYTHON_BIN="${PYTHON_BIN:-python3}"
if ! command -v "$PYTHON_BIN" >/dev/null 2>&1; then
  echo "Python 3 not found. Install Python 3.10+ and rerun SETUP_macos_linux.command." >&2
  exit 1
fi

if [ ! -x ".venv/bin/python" ]; then
  "$PYTHON_BIN" -m venv .venv
fi

PIP_NO_CACHE_DIR=1 ".venv/bin/python" -m pip install \
  --disable-pip-version-check \
  --no-cache-dir \
  -r requirements.txt

echo "Environment is ready: $ROOT/.venv"
