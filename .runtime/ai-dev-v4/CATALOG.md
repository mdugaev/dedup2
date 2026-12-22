# Local V4 component catalog

Optional, read-only templates. Use only relevant pieces. From project root run
`python3 -B .runtime/ai-dev-v4/apply_component.py --list`. Pass selected IDs to apply
in a new project. Never overwrite existing user files. Use project-memory only for
a compatible strict project. Keep the existing stack and conventions by default.

| ID | Files / API | Applicability and limitations |
| --- | --- | --- |
| project-memory | README, PRODUCT_SPEC, PROJECT_STATE, DECISIONS, CHANGELOG, VERSION | New project only. Fill placeholders from requirements, Git bootstrap before substantial implementation. Generic README, no mandatory desktop. |
| project-ignore | .gitignore | Baseline for new projects; merge missing rules into existing .gitignore manually, never overwrite. |
| desktop-launchers | SETUP/RUN/RUN_TESTS/CHECK .command, requirements.txt | Standard Python desktop with app.py, tests; use existing files if appropriate. RUN_TESTS must execute product suite. |
| python-core | ai_dev_support/project_paths.py: ProjectPaths.from_entry(__file__), .data/.runtime/.within/.prepare | Explicit root, detects path traversal/symlinks at time of call; not OS sandbox. |
| atomic-io | atomic_write_bytes/text | Same-directory atomic single-file replace; existing data preserved on pre-replace failure. Caller controls scope, lock, migrations, backup and power-loss requirements. |
| settings-store | SettingsStore(path, defaults=..., schema_version=..., validate=...), load/save/update | Single owner/process JSON, defaults for absent keys, preserves unknown fields, corrupt/incompatible files raise and are not overwritten. Product validates meaningful values, unavailable paths retained, GUI displays errors and explicit recovery. Not a DB or multi-process locking solution. |
| window-state | Rect, restore_geometry, WindowState.restore/record/flush/bind_pywebview | Each top-level window stable ID; persist normal rect in data/windows, debounce; verify current monitor work areas and event semantics on Mac. Product-specific maximize/fullscreen restoration if applicable. |
| desktop-shell | create_local_window, current_screens, start_local | pywebview 6.2.1; direct bridge, local file, private mode, explicit project storage path; no HTTP. Native screen bounds may differ from work area. No application scaffold or forced UI layout. |
| web-ui | web/theme.css | Exact original ai-dev-ui-design tokens and typography. Card/panel/control/focus styling; application implements navigation, responsiveness, status text, settings persistence, Esc, tooltips, safe text. |

### Desktop wiring (example, not a product template)
```python
from ai_dev_support.project_paths import ProjectPaths
from ai_dev_support.desktop_shell import create_local_window, current_screens, start_local
from ai_dev_support.window_state import WindowState

paths = ProjectPaths.from_entry(__file__).prepare()
# on_error must report to the user/diagnostics; do not hide recovery issues.
state = WindowState(paths.within("data", "windows"), "main", on_error=report_error)
rect = state.restore(current_screens(), minimum=(320, 240))
window = create_local_window(paths, title=product_title, entry=paths.within("web", "index.html"),
                             js_api=product_bridge, geometry=rect)
state.bind_pywebview(window)
start_local(paths)
```
For every other top-level window repeat with a distinct ID. report_error, title, bridge and HTML are product code. Never use browser storage as the only persistent settings. Prefer sqlite3 for relational/transactional storage. Filesystem policy and UI skill remain normative. No claim that sample wiring has been validated against native Mac yet.

References: https://docs.python.org/3/library/os.html#os.replace ; https://docs.python.org/3/library/tempfile.html ; https://pywebview.flowrl.com/api/ ; https://pywebview.flowrl.com/changelog .
