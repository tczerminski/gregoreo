"""`deliver` on a disk that is full: 70 and one line, as for any journal that fails.

`/dev/full` takes no byte and says that no space is left. Unlike a sync that fails, a write
that fails leaves its bytes in the file object, which tries them again when it is closed.
"""

from pathlib import Path

import pytest

from tests.deliver_runs import config_in, open_files, refused, written
from tests.port_client import socket_directory


def test_a_journal_on_a_full_disk_exits_70_with_one_line(
    capsys: pytest.CaptureFixture[str], tmp_path: Path
) -> None:
    config, data, journal = config_in(tmp_path), tmp_path / "data", tmp_path / "journal.jsonl"
    data.mkdir()
    written(config, data)
    journal.symlink_to("/dev/full")
    with socket_directory() as nobody:
        err = refused(capsys, data, journal, nobody / "port", 70)
    assert err == f"journal {journal}: No space left on device\n"
    assert open_files(data, Path("/dev/full")) == []
