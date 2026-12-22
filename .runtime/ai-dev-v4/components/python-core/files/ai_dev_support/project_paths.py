"""Resolve project storage from an explicit source root, never from cwd."""
from dataclasses import dataclass
from pathlib import Path


@dataclass(frozen=True)
class ProjectPaths:
    root: Path

    def __post_init__(self):
        root = Path(self.root).resolve(strict=True)
        if not root.is_dir():
            raise ValueError("Project root must be a directory")
        object.__setattr__(self, "root", root)

    @classmethod
    def from_entry(cls, entry):
        """Pass the root entry point's __file__, not a nested module."""
        return cls(Path(entry).resolve(strict=True).parent)

    def within(self, *parts):
        path = self.root.joinpath(*parts)
        resolved = path.resolve()
        if not resolved.is_relative_to(self.root):
            raise ValueError("Path escapes project")
        # A symlink within the root can also unexpectedly redirect writes.
        relative = path.relative_to(self.root)
        cursor = self.root
        for part in relative.parts:
            if part == "..":
                raise ValueError("Parent traversal is not a storage path")
            cursor = cursor / part
            if cursor.is_symlink():
                raise ValueError(f"Symlink in storage path: {cursor}")
        return path

    @property
    def data(self):
        return self.within("data")

    @property
    def runtime(self):
        return self.within(".runtime")

    def prepare(self):
        for parts in (("data",), (".runtime", "tmp"), (".runtime", "cache"),
                      (".runtime", "logs"), (".runtime", "webview")):
            self.within(*parts).mkdir(parents=True, exist_ok=True)
        return self
