"""`gregoreo checks` and `ingest` as real processes, by the clock of the machine: started,
killed and piped as a person at a terminal does it. What each line says and when it is said is
tests/test_checks_cli.py's.
"""

import json
import os
import re
import subprocess
from collections.abc import Iterator
from pathlib import Path

import pytest

from tests.check_facts import HOT_60_IDENTITY, UP_IDENTITY
from tests.ingest_process import GREGOREO, ROOT, IngestProcess
from tests.port_client import socket_directory

pytestmark = pytest.mark.process


@pytest.fixture
def shard() -> Iterator[Path]:
    """A directory with an empty config, data and the two files of checks. Its path is short."""
    with socket_directory() as directory:
        for name in ("config", "data"):
            (directory / name).mkdir()
        for name, metric, threshold in (("hot", "temp", 60), ("up", "up", 0.5)):
            check = {"type": "threshold", "name": name, "threshold": threshold}
            text = json.dumps(check | {"matcher": {"__name__": metric}})
            (directory / f"{name}.json").write_text(text)
        yield directory


def _started(
    shard: Path, *arguments: object, stdout: int = subprocess.PIPE
) -> subprocess.Popen[str]:
    where = ["--data", shard / "data", "--socket", shard / "port"]
    return subprocess.Popen(
        [*GREGOREO, "checks", *map(str, (*where, *arguments))],
        cwd=ROOT,
        env={**os.environ, "PYTHONPATH": str(ROOT)},
        stdout=stdout,
        stderr=subprocess.PIPE,
        text=True,
    )


def _ran(shard: Path, *arguments: object) -> tuple[int, str, str]:
    with _started(shard, *arguments) as child:
        out, err = child.communicate(timeout=30)
    return child.returncode, out, err


def _lsn(line: str, said: str) -> int:
    found = re.fullmatch(rf"{re.escape(said)} at LSN (\d+)\n", line)
    assert found is not None, line
    return int(found[1])


def test_checks_are_defined_listed_and_removed(shard: Path) -> None:
    # The tool comes first, as after a `docker compose up -d`, and finds an empty directory.
    with _started(shard, "define", shard / "hot.json") as first:
        ingest = IngestProcess(shard / "config", shard / "data", shard / "port")
        try:
            out, err = first.communicate(timeout=30)
            assert (first.returncode, err) == (0, "")
            hot = _lsn(out, f"defined {HOT_60_IDENTITY}")
            ingest.kill9()
            assert _ran(shard, "list") == (0, f"{HOT_60_IDENTITY} at LSN {hot}\n", "")
            ingest = IngestProcess(shard / "config", shard / "data", shard / "port")
            code, out, err = _ran(shard, "define", shard / "hot.json")
            assert (code, out, err) == (0, f"unchanged {HOT_60_IDENTITY} at LSN {hot}\n", "")
            code, out, err = _ran(shard, "remove", "hot")
            assert (code, err) == (0, "")
            assert _lsn(out, f"removed {HOT_60_IDENTITY}") > hot
        finally:
            ingest.proc.kill()
            ingest.proc.wait(10)


def test_a_pipe_that_closed_is_no_traceback(shard: Path) -> None:
    ingest = IngestProcess(shard / "config", shard / "data", shard / "port")
    try:
        reading, writing = os.pipe()
        os.close(reading)
        with _started(shard, "define", shard / "up.json", stdout=writing) as child:
            os.close(writing)
            _, err = child.communicate(timeout=30)
        # Python flushes its output once more as it ends, and exits with 120 if that fails.
        assert (child.returncode, err) == (0, "")
        assert _ran(shard, "list")[1].startswith(f"{UP_IDENTITY} at LSN ")
    finally:
        ingest.proc.kill()
        ingest.proc.wait(10)
