#!/usr/bin/env python3
from __future__ import annotations

import argparse
from collections import Counter
import ast
import json
import os
import re
import subprocess
import sys
from pathlib import Path

MEMORY_FILES = (
    "README.md",
    "PRODUCT_SPEC.md",
    "PROJECT_STATE.md",
    "DECISIONS.md",
    "CHANGELOG.md",
    "VERSION",
)
DESKTOP_FILES = (
    "app.py",
    "requirements.txt",
    "SETUP_macos_linux.command",
    "RUN_macos_linux.command",
    "web/index.html",
)

FORBIDDEN_TRACKED_NAMES = (
    "setup_macos_linux.sh",
    "run_macos_linux.sh",
)

SKIP_DIRS = {".git", ".venv", ".runtime", "data", "node_modules", ".ai-dev", "__pycache__"}
CODE_SUFFIXES = {".py", ".command", ".sh"}
TEMPFILE_CREATORS = {"NamedTemporaryFile", "TemporaryDirectory", "mkstemp", "mkdtemp"}

FORBIDDEN_EXTERNAL_LITERALS = (
    "library/application support",
    "library/caches",
    "~/.config",
    "~/.local",
    "~/.cache",
    "~/.pywebview",
    "/var/tmp",
)

SEMVER_RE = re.compile(
    r"^(0|[1-9]\d*)\.(0|[1-9]\d*)\.(0|[1-9]\d*)"
    r"(?:-[0-9A-Za-z.-]+)?(?:\+[0-9A-Za-z.-]+)?$"
)

PRODUCT_SPEC_SECTIONS = (
    "## цель",
    "## scope",
    "## требования",
    "## non-goals",
    "## acceptance criteria",
)

PROJECT_STATE_SECTIONS = (
    "## что сделано",
    "## что проверено",
    "## незавершённая работа",
    "## известные проблемы",
    "## следующие шаги",
)


def read_text(path: Path) -> str:
    try:
        return path.read_text(encoding="utf-8")
    except (OSError, UnicodeDecodeError):
        return ""


def is_under_skipped_dir(path: Path, root: Path) -> bool:
    try:
        parts = path.relative_to(root).parts
    except ValueError:
        return True
    return any(part in SKIP_DIRS for part in parts[:-1])


def iter_code_files(root: Path):
    for directory, dirs, names in os.walk(root, followlinks=False):
        dirs[:] = [d for d in dirs if d not in SKIP_DIRS and not (Path(directory) / d).is_symlink()]
        for name in sorted(names):
            path = Path(directory) / name
            if (path.suffix in CODE_SUFFIXES and not path.is_symlink()
                    and path not in (root / "start-opencode.command", root / "start-opencode-v4-splash.command", root / "start-opencode-v3-splash.command", root / "start-opencode-splash.command")):
                yield path


def check_external_literals(path: Path, text: str, errors: list[str]) -> None:
    lowered = text.lower()
    rel = str(path)
    for literal in FORBIDDEN_EXTERNAL_LITERALS:
        if literal in lowered:
            errors.append(f"FS.EXTERNAL_LITERAL: {rel}: external filesystem location referenced: {literal}")

    for literal in (
        '"/tmp',
        "'/tmp",
        '"~/Library',
        "'~/Library",
        '"$HOME/',
        "'$HOME/",
        '"${HOME}/',
        "'${HOME}/",
    ):
        if literal.lower() in lowered:
            errors.append(f"FS.EXTERNAL_LITERAL: {rel}: external HOME/system-temp path referenced: {literal}")


def call_name(node: ast.Call) -> tuple[str | None, str | None]:
    func = node.func
    if isinstance(func, ast.Name):
        return None, func.id
    if isinstance(func, ast.Attribute):
        if isinstance(func.value, ast.Name):
            return func.value.id, func.attr
        if isinstance(func.value, ast.Attribute) and isinstance(func.value.value, ast.Name):
            return f"{func.value.value.id}.{func.value.attr}", func.attr
    return None, None


def check_python_file(path: Path, root: Path, errors: list[str], warnings: list[str] | None = None) -> None:
    text = read_text(path)
    if not text:
        return
    rel = path.relative_to(root)
    try:
        tree = ast.parse(text, filename=str(rel))
    except SyntaxError as exc:
        errors.append(f"PY.SYNTAX: {rel}:{exc.lineno}: invalid Python syntax: {exc.msg}")
        return

    if warnings is None:
        warnings = errors
    imported_temp_names: set[str] = set()
    has_webview_import = False

    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                if alias.name == "webview":
                    has_webview_import = True
        elif isinstance(node, ast.ImportFrom):
            if node.module == "tempfile":
                imported_temp_names.update(alias.asname or alias.name for alias in node.names)
            if node.module == "webview":
                has_webview_import = True

    webview_start_calls: list[ast.Call] = []

    for node in ast.walk(tree):
        if not isinstance(node, ast.Call):
            continue
        owner, name = call_name(node)

        if owner == "Path" and name == "home":
            warnings.append(f"FS.HOME: {rel}:{node.lineno}: verify Path.home() is not used for unauthorized project state")

        if name == "expanduser":
            warnings.append(f"FS.HOME: {rel}:{node.lineno}: verify expanduser() is not used for unauthorized project state")

        is_temp_creator = (
            owner == "tempfile" and name in TEMPFILE_CREATORS
        ) or (
            owner is None
            and name in imported_temp_names
            and name in TEMPFILE_CREATORS
        )
        if is_temp_creator and not any(keyword.arg == "dir" for keyword in node.keywords):
            warnings.append(
                f"FS.TEMP_DIR: {rel}:{node.lineno}: tempfile creator {name} verify explicit project dir or project-local TMPDIR"
            )

        if owner == "webview" and name == "start":
            webview_start_calls.append(node)

    if has_webview_import and webview_start_calls:
        for node in webview_start_calls:
            keywords = {keyword.arg: keyword.value for keyword in node.keywords if keyword.arg}
            private_mode = keywords.get("private_mode")
            if not (isinstance(private_mode, ast.Constant) and private_mode.value is True):
                errors.append(f"GUI.PRIVATE_MODE: {rel}:{node.lineno}: webview.start must explicitly set private_mode=True")
            if "storage_path" not in keywords:
                errors.append(f"GUI.STORAGE_PATH: {rel}:{node.lineno}: webview.start must set project-local storage_path")
            http_server = keywords.get("http_server")
            if not (isinstance(http_server, ast.Constant) and http_server.value is False):
                errors.append(f"GUI.HTTP_SERVER: {rel}:{node.lineno}: webview.start must explicitly set http_server=False")


def require_sections(
    file_name: str,
    text: str,
    sections: tuple[str, ...],
    errors: list[str],
) -> None:
    lowered = text.lower()
    for section in sections:
        if section not in lowered:
            errors.append(f"MEMORY.MISSING_SECTION: {file_name}: missing required section {section}")


def parse_project_state_field(text: str, field: str) -> str | None:
    pattern = re.compile(
        rf"^[ \t]*-[ \t]*{re.escape(field)}[ \t]*:[ \t]*([^\n]*)$",
        re.IGNORECASE | re.MULTILINE,
    )
    match = pattern.search(text)
    if not match:
        return None
    value = match.group(1).strip()
    return value[1:-1] if value.startswith("`") and value.endswith("`") else value


def check_project_memory(root: Path, errors: list[str], warnings: list[str]) -> None:
    product_spec = read_text(root / "PRODUCT_SPEC.md")
    if product_spec:
        require_sections("PRODUCT_SPEC.md", product_spec, PRODUCT_SPEC_SECTIONS, errors)
        acceptance = product_spec.lower().split("## acceptance criteria", 1)
        if len(acceptance) == 2 and "- [ ]" not in acceptance[1] and "- [x]" not in acceptance[1]:
            warnings.append("MEMORY.EMPTY_CRITERIA: PRODUCT_SPEC.md: acceptance criteria section has no checklist items")

    project_state = read_text(root / "PROJECT_STATE.md")
    if project_state:
        require_sections("PROJECT_STATE.md", project_state, PROJECT_STATE_SECTIONS, errors)
        for field in (
            "Current version",
            "Current branch",
            "Status",
            "Release commit",
            "Last verified commit",
            "Last verification",
        ):
            if not parse_project_state_field(project_state, field):
                errors.append(f"MEMORY.MISSING_FIELD: PROJECT_STATE.md: missing metadata field {field}")

    decisions = read_text(root / "DECISIONS.md")
    if decisions and "# decisions" not in decisions.lower():
        errors.append("MEMORY.HEADING: DECISIONS.md: expected '# Decisions' heading")

    changelog = read_text(root / "CHANGELOG.md")
    if changelog:
        lowered = changelog.lower()
        if "# changelog" not in lowered:
            errors.append("MEMORY.HEADING: CHANGELOG.md: expected '# Changelog' heading")
        if "[unreleased]" not in lowered:
            errors.append("MEMORY.CHANGELOG: CHANGELOG.md: expected [Unreleased] section")

    version = read_text(root / "VERSION").strip()
    if version:
        if "\n" in version or "\r" in version:
            errors.append("MEMORY.VERSION_FORMAT: VERSION: expected exactly one version line")
        if not SEMVER_RE.fullmatch(version):
            errors.append(f"MEMORY.VERSION_FORMAT: VERSION: invalid SemVer-compatible value: {version!r}")

    if project_state and version:
        state_version = parse_project_state_field(project_state, "Current version")
        if state_version and state_version != version:
            errors.append(
                f"MEMORY.VERSION_MISMATCH: PROJECT_STATE.md: Current version {state_version!r} does not match VERSION {version!r}"
            )
        verified_commit = parse_project_state_field(project_state, "Last verified commit")
        if verified_commit and verified_commit != "UNVERIFIED":
            if not re.fullmatch(r"[0-9a-fA-F]{40}", verified_commit):
                errors.append(
                    "MEMORY.INVALID_SHA: PROJECT_STATE.md: Last verified commit must be UNVERIFIED or a full 40-character Git SHA; "
                    "keep only the verified commit SHA, resolve a known short SHA with git rev-parse --verify SHA^{commit}; move details to Last verification"
                )
        if verified_commit == "UNVERIFIED":
            warnings.append("MEMORY.UNVERIFIED: PROJECT_STATE.md: project has no verified commit yet")

        current_branch = parse_project_state_field(project_state, "Current branch")
        release_commit = parse_project_state_field(project_state, "Release commit")
        core_version = version.split("+", 1)[0]
        is_stable_version = "-" not in core_version
        if current_branch == "main" and is_stable_version:
            if not release_commit or not re.fullmatch(r"[0-9a-fA-F]{40}", release_commit):
                errors.append(
                    "MEMORY.INVALID_SHA: PROJECT_STATE.md: stable version on main must record a full 40-character Release commit SHA"
                )
        elif release_commit and release_commit not in {"N/A", "UNRELEASED", "PENDING"}:
            if not re.fullmatch(r"[0-9a-fA-F]{40}", release_commit):
                errors.append(
                    "MEMORY.INVALID_SHA: PROJECT_STATE.md: Release commit must be a Git SHA or N/A/UNRELEASED/PENDING during development"
                )


def check_git(root: Path, profile: str, errors: list[str], warnings: list[str]) -> None:
    def git(*args):
        return subprocess.run(["git", "-C", str(root), *args], stdout=subprocess.PIPE,
                              stderr=subprocess.PIPE, timeout=15, check=False)

    def decode(data):
        return data.decode("utf-8", errors="replace").strip()

    try:
        top = git("rev-parse", "--show-toplevel")
        if top.returncode or Path(decode(top.stdout)).resolve() != root:
            errors.append("GIT.ROOT: Git: project root must be its own local repository")
            return
        head = git("rev-parse", "--verify", "HEAD")
        if head.returncode:
            errors.append("GIT.NO_HEAD: Git: missing bootstrap commit")
        branch = git("branch", "--show-current")
        actual_branch = decode(branch.stdout)
        state = read_text(root / "PROJECT_STATE.md")
        recorded_branch = parse_project_state_field(state, "Current branch")
        if not actual_branch or recorded_branch != actual_branch:
            errors.append(f"GIT.BRANCH: Git: branch mismatch or detached HEAD: actual={actual_branch!r}, recorded={recorded_branch!r}")
        for field in ("Last verified commit", "Release commit"):
            sha = parse_project_state_field(state, field)
            if sha is None or sha in {"UNVERIFIED", "N/A", "UNRELEASED", "PENDING"}:
                continue
            if not re.fullmatch(r"[0-9a-fA-F]{40}", sha):
                continue  # Format is checked once by check_project_memory.
            commit = git("rev-parse", "--verify", sha + "^{commit}")
            if commit.returncode or decode(commit.stdout).lower() != sha.lower():
                errors.append(f"GIT.UNKNOWN_COMMIT: Git: {field} not found: {sha}; use the actual checked commit, not HEAD by default")
            elif field == "Release commit" and git("merge-base", "--is-ancestor", sha, "main").returncode:
                errors.append(f"GIT.COMMIT_ANCESTRY: Git: {field} is not in main history")
            elif field == "Last verified commit" and head.returncode == 0 and git("merge-base", "--is-ancestor", sha, "HEAD").returncode:
                errors.append(f"GIT.COMMIT_ANCESTRY: Git: {field} is not in current history")
        probes = ["data/ai-dev-ignore-probe", ".runtime/ai-dev-ignore-probe",
                  ".ai-dev/ai-dev-ignore-probe", "start-opencode.command", "start-opencode-v4-splash.command", "start-opencode-v3-splash.command", "start-opencode-splash.command"]
        if profile in ("python", "desktop"):
            probes.append(".venv/ai-dev-ignore-probe")
        for probe in probes:
            result = git("check-ignore", "-q", "--no-index", probe)
            if result.returncode not in (0, 1):
                errors.append(f"GIT.IGNORE_CHECK: Git: cannot verify ignore rule for {probe}: {decode(result.stderr)}")
            elif result.returncode == 1:
                if probe in ("start-opencode.command", "start-opencode-v4-splash.command", "start-opencode-v3-splash.command", "start-opencode-splash.command"):
                    warnings.append("GIT.LAUNCHER_IGNORE: Git: add service launcher to local ignore; do not rewrite existing user history")
                else:
                    rule = probe.split("/", 1)[0] + "/"
                    errors.append(f"GIT.MISSING_IGNORE: Git: required ignore rule missing for {probe}; add {rule} to .gitignore or local exclude, without replacing existing rules")
        tracked = git("ls-files", "-z")
        if tracked.returncode:
            errors.append("GIT.TRACKED_CHECK: Git: cannot enumerate tracked files")
        else:
            for raw in tracked.stdout.split(b"\0"):
                if not raw:
                    continue
                path = Path(raw.decode("utf-8", errors="replace"))
                name = path.name
                if any(part in {".venv", ".runtime", "data", ".ai-dev", "__pycache__"} for part in path.parts) or (
                    (name == ".env" or name.startswith(".env.")) and name != ".env.example"
                ):
                    errors.append(f"GIT.TRACKED_DATA: Git: forbidden tracked data/runtime/secret candidate: {path}")
                elif path in (Path("start-opencode.command"), Path("start-opencode-v4-splash.command"), Path("start-opencode-v3-splash.command"), Path("start-opencode-splash.command")):
                    warnings.append("GIT.LAUNCHER_TRACKED: Git: service launcher tracked; review without removing user files automatically")
    except (OSError, subprocess.TimeoutExpired) as exc:
        errors.append(f"GIT.STATE: Git: cannot verify local state: {exc}")


def check(root: Path, profile: str = "desktop") -> list[str]:
    errors: list[str] = []
    warnings: list[str] = []

    for rel in MEMORY_FILES + (DESKTOP_FILES if profile == "desktop" else ()):
        if not (root / rel).is_file() or not (root / rel).stat().st_size:
            errors.append(f"PROJECT.MISSING_FILE: missing or empty required file: {rel}")

    check_project_memory(root, errors, warnings)
    check_git(root, profile, errors, warnings)

    for name in FORBIDDEN_TRACKED_NAMES if profile == "desktop" else ():
        if (root / name).exists():
            errors.append(f"LAUNCHER.OBSOLETE: obsolete primary launcher present: {name}; use .command")

    for rel in ("SETUP_macos_linux.command", "RUN_macos_linux.command") if profile == "desktop" else ():
        path = root / rel
        if path.is_file():
            text = read_text(path)
            if not text.startswith("#!/usr/bin/env bash"):
                errors.append(f"LAUNCHER.SHEBANG: {rel}: expected '#!/usr/bin/env bash'")
            if "set -euo pipefail" not in text:
                errors.append(f"LAUNCHER.STRICT_MODE: {rel}: expected 'set -euo pipefail'")
            if 'dirname "$0"' not in text:
                errors.append(f"LAUNCHER.ROOT: {rel}: must resolve project root from its own location")

    setup = read_text(root / "SETUP_macos_linux.command")
    if setup and profile == "desktop":
        if "-m venv .venv" not in setup:
            errors.append("PY.VENV: SETUP_macos_linux.command: must create project-local .venv")
        if '".venv/bin/python" -m pip' not in setup:
            errors.append("PY.PIP: SETUP_macos_linux.command: pip must run through .venv Python")
        for token in (".runtime/tmp", "TMPDIR=", "PYTHONPYCACHEPREFIX=", "HOME=", "PYTHONNOUSERSITE=1"):
            if token not in setup:
                errors.append(f"FS.LAUNCHER_ENV: SETUP_macos_linux.command: missing filesystem isolation token {token}")

    run = read_text(root / "RUN_macos_linux.command")
    if run and profile == "desktop":
        if 'exec ".venv/bin/python" app.py' not in run:
            warnings.append("LAUNCHER.ENTRY: RUN_macos_linux.command: standard launcher normally execs .venv/bin/python app.py")
        for token in (
            "data",
            ".runtime/tmp",
            "TMPDIR=",
            "PYTHONPYCACHEPREFIX=",
            "XDG_CACHE_HOME=",
            "XDG_CONFIG_HOME=",
            "XDG_DATA_HOME=",
            "HOME=",
            "PYTHONNOUSERSITE=1",
        ):
            if token not in run:
                errors.append(f"FS.LAUNCHER_ENV: RUN_macos_linux.command: missing filesystem isolation token {token}")

    test_run = read_text(root / "RUN_TESTS_macos_linux.command")
    if test_run and profile == "desktop":
        for token in (".runtime/tmp", "TMPDIR=", "PYTHONPYCACHEPREFIX=", "HOME="):
            if token not in test_run:
                errors.append(f"FS.LAUNCHER_ENV: RUN_TESTS_macos_linux.command: missing filesystem isolation token {token}")

    readme = read_text(root / "README.md").lower()
    if profile == "desktop" and ("setup_macos_linux.sh" in readme or "run_macos_linux.sh" in readme):
        errors.append("LAUNCHER.README: README.md references obsolete .sh launchers; document .command files")

    tests = root / "tests"
    if profile in ("python", "desktop") and (not tests.is_dir() or not any(tests.rglob("test_*.py"))):
        warnings.append("TEST.MISSING: no Python regression tests found under tests/test_*.py")

    web = read_text(root / "web/index.html")
    if profile == "desktop" and web and "http://127.0.0.1" in web:
        warnings.append("GUI.HTTP_REFERENCE: web/index.html references localhost; verify that a local web server is truly required")

    for path in iter_code_files(root):
        try:
            text = path.read_text(encoding="utf-8")
        except (OSError, UnicodeError) as exc:
            errors.append(f"PROJECT.READ_SOURCE: {path.relative_to(root)}: cannot read source: {exc}")
            continue
        # Literal matches are heuristic: references, test fixtures and explicit exports may be legal.
        check_external_literals(path.relative_to(root), text, warnings)
        if path.suffix == ".py":
            check_python_file(path, root, errors, warnings)

    return [*(f"ERROR: {x}" for x in errors), *(f"WARN: {x}" for x in warnings)]


def compare_baseline(errors, baseline_path, root, profile):
    try:
        previous = json.loads(baseline_path.read_text(encoding="utf-8"))
    except (OSError, ValueError) as exc:
        raise ValueError(f"Cannot read baseline: {exc}") from exc
    if (not isinstance(previous, dict) or previous.get("checker_schema") != 2
            or previous.get("project") != str(root) or previous.get("profile") != profile
            or not isinstance(previous.get("errors"), list)
            or not all(isinstance(item, str) and item.startswith("ERROR: ") for item in previous["errors"])
            or previous.get("static_status") != ("FAIL" if previous["errors"] else "PASS")):
        raise ValueError("Baseline must be RC2 checker JSON for the same project and profile")
    old, current = Counter(previous["errors"]), Counter(errors)
    return {"new_errors": list((current - old).elements()),
            "preexisting_errors": list((current & old).elements()),
            "resolved_errors": list((old - current).elements())}


def main() -> int:
    parser = argparse.ArgumentParser(description="Static local AI Dev Rules checker; not product acceptance")
    parser.add_argument("project_path", type=Path)
    parser.add_argument("--profile", choices=("generic", "python", "desktop"), required=True)
    parser.add_argument("--json", action="store_true")
    parser.add_argument("--baseline", type=Path, help="Previously captured RC2 JSON; compare without suppressing errors")
    args = parser.parse_args()
    root = args.project_path.resolve()
    if not root.is_dir():
        print(f"ERROR: project path does not exist: {root}", file=sys.stderr)
        return 2
    findings = check(root, args.profile)
    errors = [x for x in findings if x.startswith("ERROR:")]
    warnings = [x for x in findings if x.startswith("WARN:")]
    delta = {"new_errors": errors, "preexisting_errors": [], "resolved_errors": []}
    if args.baseline is not None:
        try:
            delta = compare_baseline(errors, args.baseline, root, args.profile)
        except ValueError as exc:
            print(f"ERROR: BASELINE.INVALID: {exc}", file=sys.stderr)
            return 2
    if args.json:
        print(json.dumps({"checker_schema": 2, "project": str(root), "profile": args.profile,
                          "static_status": "FAIL" if errors else "PASS", "errors": errors,
                          "warnings": warnings, "baseline_used": args.baseline is not None,
                          **delta, "functional_status": "UNVERIFIED"}, ensure_ascii=False))
    else:
        if args.baseline is None:
            for finding in findings:
                print(finding)
        else:
            for kind, values in delta.items():
                for finding in values:
                    print(f"{kind.upper()}: {finding}")
            for warning in warnings:
                print(warning)
        print(f"{'FAIL' if errors else 'PASS'}: static checks; {len(errors)} error(s), {len(warnings)} warning(s). Functional/GUI acceptance not checked.")
    return 1 if errors else 0

if __name__ == "__main__":
    raise SystemExit(main())
