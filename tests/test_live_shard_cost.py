"""LiveShard's cost and concurrency: what a request reads and a poll does as the
history grows (operation counts, which carry over to the Rust version, not
milliseconds), and readers on many threads while the poller folds.
"""

import os
import threading
import time
from collections.abc import Iterator
from contextlib import contextmanager
from os import PathLike
from pathlib import Path
from typing import Any, override

import pytest

from gregoreo.facts.infrastructure.audit_follower import AuditFollower
from gregoreo.facts.infrastructure.disk_medium import DiskMedium, FileOps
from gregoreo.facts.infrastructure.tenant_log import base_of
from gregoreo.query.application.evidence import shard
from gregoreo.query.application.explorer import Explorer
from gregoreo.query.application.live_shard import LiveShard
from gregoreo.query.application.series_cache import SeriesCache
from gregoreo.query.infrastructure.series_follower import LogFollower
from tests.explain_store import WALL, A, Receipts, hot
from tests.stores import open_disk_store
from tests.test_live_shard import KEY_A, fresh, live_of

# Cost: what a request reads, and what a poll does as the history grows.


class Counting(FileOps):
    def __init__(self) -> None:
        self.calls: dict[str, int] = {}

    def _count(self, name: str) -> None:
        self.calls[name] = self.calls.get(name, 0) + 1

    @override
    def pread(self, fd: int, n: int, offset: int) -> bytes:
        self._count("pread")
        return super().pread(fd, n, offset)

    @override
    def open(self, path: str | PathLike[str], flags: int, mode: int = 0o644) -> int:
        self._count("open")
        return super().open(path, flags, mode)

    @override
    def listdir(self, path: str | os.PathLike[str]) -> list[str]:
        self._count("listdir")
        return super().listdir(path)


@contextmanager
def counted(data: Path) -> Iterator[tuple[LiveShard, dict[str, int], dict[str, int]]]:
    """A LiveShard whose audit and series reads are counted, call by call."""
    audit_ops, series_ops = Counting(), Counting()
    with (
        DiskMedium(data, base_of, read_only=True, ops=audit_ops) as audit_medium,
        DiskMedium(data, base_of, read_only=True, ops=series_ops) as series_medium,
    ):
        cache = SeriesCache(LogFollower(series_medium))
        cache.poll()
        live = LiveShard(Explorer(AuditFollower(audit_medium), None), cache)
        live.tick()
        audit_ops.calls.clear()
        series_ops.calls.clear()
        yield live, audit_ops.calls, series_ops.calls


def history(data: Path, episodes: int) -> int:
    """`episodes` closed episodes of hot{host="a"}, then one open; its opening LSN."""
    with open_disk_store(data, [hot()], Receipts(), lambda: WALL) as store:
        for i in range(episodes):
            store.append(A, 1_000 * (2 * i + 1), 0.95)
            store.append(A, 1_000 * (2 * i + 2), 0.1)
        opened = store.append(A, 1_000 * (2 * episodes + 1), 0.97)
    assert opened is not None
    return opened


@pytest.mark.parametrize("episodes", [2, 40])
def test_a_request_reads_no_file_however_long_the_history(tmp_path: Path, episodes: int) -> None:
    """Every answer, the chart of an open episode included, is built from memory:
    zero opens and zero reads per request, at 2 episodes as at 40."""
    data = tmp_path / "data"
    opened = history(data, episodes)
    with counted(data) as (live, audit, series):
        assert live.shard()["lsn"] > 0
        check = live.check("hot")
        assert check is not None and check["episodes"]
        assert live.alert("hot", KEY_A, opened) is not None
        assert live.timeline(None, 100)["lsn"] > 0
        chart = live.series("hot", KEY_A, opened)
        assert chart is not None
        assert chart["points"][-1] == (1_000 * (2 * episodes + 1), 0.97)
        assert (audit, series) == ({}, {})


def _idle_tick_calls(data: Path) -> tuple[dict[str, Any], dict[str, Any]]:
    with counted(data) as (live, audit, series):
        live.tick()
        return dict(audit), dict(series)


def test_an_idle_tick_costs_the_same_at_any_history(tmp_path: Path) -> None:
    """A poll with nothing new reads its anchors, not the history: the same calls
    after 2 episodes as after 40."""
    small, large = tmp_path / "small", tmp_path / "large"
    history(small, 2)
    history(large, 40)
    assert _idle_tick_calls(small) == _idle_tick_calls(large)


# Many readers while the poller folds.


def test_many_readers_during_a_chunked_first_fold_see_whole_states_only(tmp_path: Path) -> None:
    """Readers on four threads while the poller folds a write per tick: every
    answer is a state the fold passed through (its lsn never goes back, and
    its open alerts are those of a fresh fold at that LSN or before), and
    the last equals a fresh fold."""
    data = tmp_path / "data"
    history(data, 6)
    failures: list[BaseException] = []
    with live_of(data, writes_per_poll=1) as live:
        done = threading.Event()

        def read() -> None:
            try:
                last = -1
                while not done.is_set():
                    answer = live.shard()
                    assert answer["lsn"] >= last
                    last = answer["lsn"]
                    assert len(answer["open_alerts"]) <= 1
                    found = live.check("hot")
                    assert found is None or found["lsn"] >= last
                    live.timeline(None, 5)
                    if found is not None and found["episodes"]:
                        newest = found["episodes"][0]
                        live.series("hot", newest["group_key"], newest["opened"]["lsn"])
                    # A breath per round: without it four readers in a loop
                    # starve the poller's file reads of the GIL (each read
                    # gives it up, and waits a switch interval to get it back).
                    time.sleep(0.001)
            except BaseException as error:  # pragma: no cover - reported below
                failures.append(error)

        readers = [threading.Thread(target=read) for _ in range(4)]
        for thread in readers:
            thread.start()
        while live.tick():
            pass
        done.set()
        for thread in readers:
            thread.join(30)
        final = live.shard()
    assert failures == []
    assert {k: v for k, v in final.items() if k != "reader"} == shard(fresh(data).view)
