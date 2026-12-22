#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "$0")" && pwd)"
cd "$ROOT"

if [ ! -x ".venv/bin/python" ]; then
  echo "Local .venv is missing. Run SETUP_macos_linux.command first." >&2
  exit 1
fi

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

exec ".venv/bin/python" -m unittest discover -s tests -v
