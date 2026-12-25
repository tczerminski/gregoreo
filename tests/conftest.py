import gc
import os
import stat
import sys
import time
from collections.abc import Iterator

import pytest

# The Hypothesis profiles (ci, deep) and the rule for which one a run loads
# live in tests/hypothesis_profiles.py, where tests can import them
# (`examples`) and test them (tests/test_hypothesis_profiles.py).
from tests.drawn_types import check_drawn_types
from tests.hypothesis_profiles import load
from tests.ingest_process import Gateway

load()

# gregoreo supports Linux only (ADR 0052): on any other host the store's
# first sync is `os.fdatasync`, which macOS does not have, and a plain run
# there ends in hundreds of failures and errors with 2,900 tests green among
# them, which reads as a broken branch, not an unsupported platform. Options
# were letting it fail that way, skipping the disk tests off Linux (a green
# run that tested less than the gate does), or stopping the run before
# collection with one sentence saying where it runs (this). tests/test_platform.py
# runs it in a subprocess with `sys.platform` patched.
# Both commands: `gates` runs the whole gate (minutes; docs/adr/0076 has the
# times measured), and `dev` runs any one command, such as a single test file
# or a slow suite.
NOT_LINUX = (
    "gregoreo supports Linux only (ADR 0052); run the gates in its container with "
    "docker compose --profile dev run --rm gates, or one test or a slow suite with "
    "docker compose --profile dev run --rm dev uv run pytest <arguments>"
)


def pytest_configure() -> None:
    if sys.platform != "linux":
        pytest.exit(NOT_LINUX, returncode=2)


# A drawn argument's type is checked against its annotation on every example
# (tests/drawn_types.py says why and what it checks). Each test function once:
# the items of a parametrized test share its function (`item.function`; each
# has its own bound method, `item.obj`), and a second wrap would check twice.
# An inherited @given method is not among them: Hypothesis' differing_executors
# health check fails its second heir, with or without this hook.
def pytest_collection_modifyitems(items: list[pytest.Item]) -> None:
    for test in {item.function for item in items if isinstance(item, pytest.Function)}:
        check_drawn_types(test)


# A test closes the files it opened (tests/test_leaks.py). A record file is a
# bare descriptor: nothing closes it when its object goes, and Python warns of
# nothing, unlike for `open()` or a socket. One test left 1,754 of them, and
# `select` in a later test refused its own descriptor, 1024 or more. Options were
# a finaliser with a ResourceWarning on the record file (production code for the
# tests' sake, reported at whichever test runs when it is collected) or this: the
# test that leaves one fails, by the file's name. Directories are not counted: a
# reader's medium holds one. Nor are the environment's own files (sys.prefix):
# matplotlib keeps its fonts open on purpose. A thread of a wider fixture (a
# server's poller) may be reading a file at the moment of the look: a file is left
# open only if it is there at every look until the wait ends, which only a
# failing test spends. The limits: a file that a module's or a session's fixture
# leaks is blamed on nobody; pipes are not looked at; and a wider fixture that
# keeps a file open, first asked for inside a test (`getfixturevalue`), blames
# that test.
@pytest.fixture(autouse=True)
def _files_closed() -> Iterator[None]:
    def opened() -> dict[tuple[str, int, int], str]:
        found = {}
        for fd in os.listdir("/proc/self/fd"):
            try:
                status = os.stat(f"/proc/self/fd/{fd}")
                path = os.readlink(f"/proc/self/fd/{fd}")
            except FileNotFoundError:
                continue  # closed since the listing, which itself was one
            if stat.S_ISREG(status.st_mode) and not path.startswith(sys.prefix):
                found[fd, status.st_dev, status.st_ino] = path
        return found

    before = opened()
    yield
    left = {file: path for file, path in opened().items() if file not in before}
    deadline = time.monotonic() + 5
    while left and time.monotonic() < deadline:
        time.sleep(0.01)
        left = {file: path for file, path in opened().items() if file in left}
    assert not left, f"{len(left)} files left open, the first {next(iter(left.values()))}"


@pytest.fixture
def gateway() -> Iterator[Gateway]:
    """A gateway process that outlives each `ingest` a test starts at its path."""
    with Gateway() as process:
        yield process


# What the last tests left in reference cycles is collected while a test can
# still be failed for it. pytest collects at the end of the process too, and in
# one process that fails the run; a pytest-xdist worker has sent its last report
# by then, and the warning is lost.
@pytest.fixture(scope="session", autouse=True)
def _garbage_collected_before_the_last_report() -> Iterator[None]:
    yield
    gc.collect()
