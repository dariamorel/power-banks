"""Atomically archive a completed WAL segment on the volume shared by both DB nodes."""

import filecmp
import os
import re
import shutil
import sys
import tempfile
import time
from pathlib import Path

ARCHIVE = Path("/var/lib/postgresql/wal-archive")
SEGMENT = re.compile(r"[0-9A-F]{24}")
RETENTION = 7 * 86400


def archive(source, name, directory):
    target = directory / name
    with tempfile.NamedTemporaryFile(dir=directory) as tmp, source.open("rb") as wal:
        shutil.copyfileobj(wal, tmp)
        tmp.flush()
        os.fsync(tmp.fileno())
        try:
            os.link(tmp.name, target)
        except FileExistsError:
            if not filecmp.cmp(tmp.name, target, shallow=False):
                raise ValueError(f"Conflicting archived WAL: {name}") from None
        fd = os.open(directory, os.O_RDONLY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)

    # Expire segments at most once per hour. Keep timeline history across promotions.
    marker = directory / ".last-prune"
    now = time.time()
    if marker.exists() and now - marker.stat().st_mtime < 3600:
        return
    for item in directory.iterdir():
        if SEGMENT.fullmatch(item.name) and item.stat().st_mtime < now - RETENTION:
            item.unlink(missing_ok=True)
    marker.touch()


if __name__ == "__main__":
    archive(Path(sys.argv[1]), sys.argv[2], ARCHIVE)
