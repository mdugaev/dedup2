#!/usr/bin/env python3
"""Copy explicit local components without overwriting existing project files."""
import argparse
import json
import os
from pathlib import Path
import shutil
import sys

KIT = Path(__file__).resolve().parent


def plan_components(ids, manifest):
    result, active = [], set()
    def visit(name):
        if name not in manifest:
            raise ValueError(f"Unknown component: {name}")
        if name in active:
            raise ValueError(f"Cyclic component dependency: {name}")
        if name in result:
            return
        active.add(name)
        for dependency in manifest[name]["depends"]:
            visit(dependency)
        active.remove(name)
        result.append(name)
    for name in ids:
        visit(name)
    return result


def apply(root, ids, kit=KIT):
    root, kit = root.resolve(strict=True), kit.resolve(strict=True)
    if not root.is_dir():
        raise ValueError("Project root must be a directory")
    manifest = json.loads((kit / "components.json").read_text(encoding="utf-8"))
    order = plan_components(ids, manifest)
    planned = {}
    for name in order:
        source_root = kit / "components" / name / "files"
        if not source_root.is_dir():
            raise ValueError(f"Missing component files: {name}")
        for source in sorted(source_root.rglob("*")):
            if source.is_symlink():
                raise ValueError(f"Unexpected symlink in kit: {source}")
            if not source.is_file():
                continue
            relative = source.relative_to(source_root)
            target = root / relative
            cursor = root
            for part in relative.parts:
                cursor = cursor / part
                if cursor.is_symlink():
                    raise ValueError(f"Symlink in destination: {cursor}")
            if not target.resolve().is_relative_to(root):
                raise ValueError(f"Destination escapes project: {relative}")
            if target in planned and planned[target].read_bytes() != source.read_bytes():
                raise ValueError(f"Conflicting components: {relative}")
            planned[target] = source
    # All conflicts are detected before the first write.
    for target, source in planned.items():
        if target.exists() and (not target.is_file() or target.read_bytes() != source.read_bytes()
                                or bool(target.stat().st_mode & 0o100) != bool(source.stat().st_mode & 0o100)):
            raise ValueError(f"Existing file differs; no files copied: {target.relative_to(root)}")
        for ancestor in target.parents:
            if ancestor == root:
                break
            if ancestor.exists() and not ancestor.is_dir():
                raise ValueError(f"Not a directory: {ancestor}")
    created, dirs = [], []
    try:
        for target, source in planned.items():
            if target.exists():
                continue
            missing = []
            parent = target.parent
            while not parent.exists():
                missing.append(parent)
                parent = parent.parent
            for directory in reversed(missing):
                directory.mkdir()
                dirs.append(directory)
            # Exclusive create prevents accidental overwrite after preflight.
            with target.open("xb") as dest:
                created.append(target)
                with source.open("rb") as src:
                    shutil.copyfileobj(src, dest)
            os.chmod(target, source.stat().st_mode & 0o777)
    except BaseException:
        for path in reversed(created):
            path.unlink()
        for directory in reversed(dirs):
            directory.rmdir()
        raise
    return order, created


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("components", nargs="*")
    parser.add_argument("--list", action="store_true")
    parser.add_argument("--root", type=Path, default=Path.cwd())
    args = parser.parse_args()
    if args.list:
        for name, metadata in json.loads((KIT / "components.json").read_text()).items():
            print(f"{name}: {metadata['scope']}; dependencies: {', '.join(metadata['depends']) or 'none'}")
        return 0
    if not args.components:
        parser.error("Choose explicit components or --list")
    try:
        order, paths = apply(args.root, args.components)
    except (ValueError, OSError) as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 1
    print("Selected:", ", ".join(order))
    print("Created:", len(paths), "file(s); existing identical files retained.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
