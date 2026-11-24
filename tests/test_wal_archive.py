import os
import time
from pathlib import Path
from runpy import run_path

import pytest


def test_wal_replay_is_idempotent_and_retains_seven_days(tmp_path):
    archive = run_path(str(Path("infra/postgres/archive_wal.py")))["archive"]
    directory = tmp_path / "archive"
    directory.mkdir()
    now = time.time()
    old, recent = (directory / f"{i:024X}" for i in (1, 2))
    for path, days in [(old, 8), (recent, 6)]:
        path.write_bytes(b"old WAL")
        stamp = now - days * 86400
        os.utime(path, (stamp, stamp))
    source = tmp_path / "segment"
    source.write_bytes(b"new WAL")
    name = f"{3:024X}"
    archive(source, name, directory)
    archive(source, name, directory)
    assert not old.exists() and recent.exists()
    source.write_bytes(b"different")
    with pytest.raises(ValueError, match="Conflicting"):
        archive(source, name, directory)
    assert (directory / name).read_bytes() == b"new WAL"
