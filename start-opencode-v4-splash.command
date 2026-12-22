#!/bin/bash
set -euo pipefail
# Capture the absolute script location before leaving the caller's directory.
case "$0" in /*) SCRIPT="$0" ;; *) SCRIPT="$PWD/$0" ;; esac
cd /
PROJECT_DIR="$(CDPATH= cd -- "${SCRIPT%/*}" && pwd -P)"
PROFILE=/Users/devrunner/opencode-local-v4-splash
LAUNCH='
set -euo pipefail
export PATH="$HOME/.opencode/bin:$HOME/.local/bin:/opt/homebrew/bin:/usr/local/bin:/usr/bin:/bin:/usr/sbin:/sbin"
[ "$(id -un)" = devrunner ] || { echo "Wrong effective user" >&2; exit 1; }
[ -r "$HOME/opencode-local-v4-splash/launch_project.py" ] || { echo "Install the complete V4 package first" >&2; exit 1; }
exec python3 -I -B "$HOME/opencode-local-v4-splash/launch_project.py" "$@"
'
if [ "$(/usr/bin/id -un)" = devrunner ]; then
    exec /bin/bash -c "$LAUNCH" start-opencode-v3-splash "$PROJECT_DIR" "$@"
else
    exec /usr/bin/sudo -H -u devrunner -- /bin/bash -c "$LAUNCH" start-opencode-v3-splash "$PROJECT_DIR" "$@"
fi
