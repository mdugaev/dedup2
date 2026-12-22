#!/usr/bin/env bash
set -euo pipefail
ROOT="$(cd "$(dirname "$0")" && pwd)"
cd "$ROOT"
if [ ! -x ".venv/bin/python" ]; then
  echo "Run SETUP_macos_linux.command first." >&2
  exit 1
fi
status=0
# The structural checker is relevant only to the standard full project kit.
full=true
for file in README.md PRODUCT_SPEC.md PROJECT_STATE.md DECISIONS.md CHANGELOG.md VERSION app.py requirements.txt web/index.html SETUP_macos_linux.command RUN_macos_linux.command; do
  [ -s "$file" ] || full=false
done
if $full && [ -f ".runtime/ai-dev-v4/check_project.py" ] && git rev-parse --is-inside-work-tree >/dev/null 2>&1; then
  PYTHONDONTWRITEBYTECODE=1 ".venv/bin/python" -B .runtime/ai-dev-v4/check_project.py . --profile desktop || status=1
else
  echo "Structural checker skipped: full project kit not applicable or unavailable."
fi
if [ -f "./RUN_TESTS_macos_linux.command" ]; then
  ./RUN_TESTS_macos_linux.command || status=1
else
  echo "No RUN_TESTS_macos_linux.command; product tests not run."
fi
exit "$status"
