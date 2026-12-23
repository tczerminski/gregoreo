"""What a test leaves open fails the run, at that test where it can be known.

Two fixtures of tests/conftest.py, each tried in a pytest of its own that loads
that conftest as a plugin, over a file whose tests leave something behind.
"""

import subprocess
import sys
from pathlib import Path

import pytest

from tests.ingest_process import ROOT

# A bare descriptor, as a record file is: no collection closes it.
LEAVES_A_FILE = """
import os

def test_closes(tmp_path):
    os.close(os.open(tmp_path / "closed", os.O_CREAT))

def test_leaves(tmp_path):
    os.open(tmp_path / "left", os.O_CREAT)

def test_bystander():
    pass
"""

# As a server's poller of a module's fixture is: reading while a test ends. The
# sleep only makes the first look see the file; however long it takes on a slow
# machine, the file does close, well within the check's wait.
A_THREAD_IS_READING = """
import os
import threading
import time

def test_ends_meanwhile(tmp_path):
    fd = os.open(tmp_path / "read", os.O_CREAT)

    def read():
        time.sleep(0.2)
        os.close(fd)

    threading.Thread(target=read).start()
"""

# In a cycle, so only a collection finds it, and nothing runs after it.
LEAVES_A_SOCKET_LAST = """
import gc
import socket

def test_leaves():
    gc.disable()
    cycle = [socket.socket()]
    cycle.append(cycle)
"""


def _run(directory: Path, source: str, *arguments: str) -> subprocess.CompletedProcess[str]:
    file = directory / "test_leaving.py"
    file.write_text(source)
    return subprocess.run(
        [
            *(sys.executable, "-m", "pytest", "-q", "--no-cov", "-p", "no:cacheprovider"),
            *("-c", str(ROOT / "pyproject.toml"), "-p", "tests.conftest", *arguments, str(file)),
        ],
        cwd=ROOT,
        capture_output=True,
        text=True,
        timeout=120,
        check=False,
    )


def test_a_test_that_leaves_a_file_open_fails_by_name(tmp_path: Path) -> None:
    run = _run(tmp_path, LEAVES_A_FILE)
    assert run.returncode == 1, run.stdout + run.stderr
    assert "3 passed, 1 error" in run.stdout, run.stdout
    assert "::test_leaves - AssertionError: 1 files left open" in run.stdout


def test_a_file_a_running_thread_soon_closes_is_not_left(tmp_path: Path) -> None:
    run = _run(tmp_path, A_THREAD_IS_READING)
    assert run.returncode == 0, run.stdout + run.stderr


@pytest.mark.parametrize("workers", [(), ("-n", "2", "--dist", "worksteal")], ids=["one", "xdist"])
def test_a_leak_in_the_last_test_fails_the_run(tmp_path: Path, workers: tuple[str, ...]) -> None:
    run = _run(tmp_path, LEAVES_A_SOCKET_LAST, *workers)
    assert run.returncode == 1, run.stdout + run.stderr
    assert "unclosed <socket.socket" in run.stdout + run.stderr
