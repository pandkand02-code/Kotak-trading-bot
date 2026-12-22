"""Save small state files so that a crash or power cut can't leave them empty."""

from __future__ import annotations
import json
import os


def write_json(path: str, data) -> None:
    """Replace `path` with `data`. Whatever happens, the file is either the old
    version or the new one: the new contents reach the disk before the swap, and
    the folder is flushed so the swap itself survives. Raises OSError."""
    tmp = path + ".tmp"
    # Sessions hold login tokens, so only the owner may read these files.
    fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    with os.fdopen(fd, "w") as f:
        json.dump(data, f)
        f.flush()
        os.fsync(f.fileno())
    os.replace(tmp, path)
    folder = os.open(os.path.dirname(os.path.abspath(path)), os.O_RDONLY)
    try:
        os.fsync(folder)
    finally:
        os.close(folder)
