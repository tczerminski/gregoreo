"""Builds a spawned compaction child can run: module-level, so they pickle by name.

A spawn child imports the module a function lives in to unpickle it
(gregoreo/ingest/infrastructure/compactor.py, "spawn"). Options were defining
them in the test module (the child would then import pytest, Hypothesis and
every test helper to run three lines) or a module that imports nothing but
the standard library (this): the child starts as fast as it can.
"""

import os
import time

from gregoreo.facts.infrastructure.compacted import Built


def sleeps(path: str, _log_id: bytes, _start: int) -> None:
    """A build that hangs: writes its pid to `path`, then sleeps for an hour.

    Stands for a child stuck on a slow disk or in a bug: only the
    Compactor's timeout ends it. The pid is written for a test that wants
    to see the process go."""
    with open(path, "w") as file:
        file.write(str(os.getpid()))
    time.sleep(3600)


# What `dies_once` reads, set by the test (a spawned child inherits the
# environment it was started with): a path whose creation marks the first try.
DIES_ONCE = "GREGOREO_TEST_DIES_ONCE"


def dies_once(path: str, log_id: bytes, start: int) -> Built:
    """A build whose process dies on its first try (os._exit, as the OOM killer
    or a segfault would end it) and builds normally after that."""
    try:
        fd = os.open(os.environ[DIES_ONCE], os.O_CREAT | os.O_EXCL | os.O_WRONLY)
    except FileExistsError:
        from gregoreo.facts.infrastructure.compacted import build_from_path

        return build_from_path(path, log_id, start)
    os.close(fd)
    os._exit(1)
