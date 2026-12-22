"""Atomic replacement of a single regular file; not a transaction or lock."""
import os
import stat
import tempfile
from pathlib import Path


def atomic_write_bytes(path, data):
    """Parent must exist. Caller validates project scope and serializes writers.

    Preserve an existing regular file's mode; new files start mode 0600.
    Flush the temporary file before same-directory replacement. A failure before
    replacement leaves the original intact. No power-loss durability guarantee.
    """
    path = Path(path)
    if path.is_symlink():
        raise ValueError("Refusing to replace a symlink")
    mode = 0o600
    if path.exists():
        info = path.stat()
        if not stat.S_ISREG(info.st_mode):
            raise ValueError("Target is not a regular file")
        mode = stat.S_IMODE(info.st_mode)
    fd, name = tempfile.mkstemp(prefix=f".{path.name}.", dir=path.parent)
    tmp = Path(name)
    try:
        try:
            os.fchmod(fd, mode)
            with os.fdopen(fd, "wb") as stream:
                fd = -1
                stream.write(data)
                stream.flush()
                os.fsync(stream.fileno())
        finally:
            if fd >= 0:
                os.close(fd)
        os.replace(tmp, path)
    finally:
        if tmp.exists():
            tmp.unlink()


def atomic_write_text(path, text):
    atomic_write_bytes(path, text.encode("utf-8"))
