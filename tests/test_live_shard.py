"""LiveShard: the shard `query` serves, folded by one poller and read by many.

Every answer is the evidence contract's (gregoreo/query/application/evidence.py)
over the view the poller keeps, with `lsn`; the live stream's changes are
the entries the poller folded, named by their place in audit.log. Tests run
over real data directories, written by a store or by an AuditLog in
`tmp_path`, and poll by hand (`tick`) unless a test is about the poller.
"""

import errno
import json
import logging
import math
import os
import threading
import time
from collections.abc import Callable, Iterable, Iterator
from contextlib import ExitStack, contextmanager
from os import PathLike
from pathlib import Path
from typing import Any, override

import pytest

from gregoreo.facts.domain import DeliveryRestored, Labels
from gregoreo.facts.domain.audit import Audited
from gregoreo.facts.infrastructure.audit_follower import AuditFollower
from gregoreo.facts.infrastructure.audit_log import AUDIT, AuditLog
from gregoreo.facts.infrastructure.disk_medium import DiskMedium, FileOps
from gregoreo.facts.infrastructure.segments import base_of
from gregoreo.ingest.application.config import Config
from gregoreo.query import open_series_cache, open_series_log
from gregoreo.query.application.chart import SeriesAnswer, episode_chart
from gregoreo.query.application.evidence import check, evidence, shard, timeline
from gregoreo.query.application.explorer import Explorer
from gregoreo.query.application.live_shard import (
    LiveShard,
)
from gregoreo.query.application.series_cache import SeriesCache
from gregoreo.query.domain.episodes import group_key
from gregoreo.query.infrastructure.series_follower import LogFollower
from tests.explain_store import WALL, A, B, Receipts, hot, shard_config
from tests.readers import DefinedOnly, open_explorer, open_live_shard
from tests.serving import WAIT
from tests.stores import open_disk_store
from tests.test_series_cache_follower import DOUBT_NOTE

KEY_A = group_key(Labels.of({"host": "a"}))
KEY_B = group_key(Labels.of({"host": "b"}))


@contextmanager
def live_of(data: Path, config: Config | None = None, **options: Any) -> Iterator[LiveShard]:
    with open_live_shard(data, config, **options) as live:
        yield live


def fresh(data: Path, config: Config | None = None) -> Explorer:
    """The view a fresh fold of the whole audit gives, and its explorer."""
    stack = ExitStack()
    explorer = stack.enter_context(open_explorer(data, config))
    explorer.refresh()
    stack.close()
    return explorer


def _chart(live: LiveShard, name: str, key: str, opened: int | None) -> SeriesAnswer:
    """The episode's chart, which the test knows exists."""
    assert opened is not None
    chart = live.series(name, key, opened)
    assert chart is not None
    return chart


def fired(data: Path) -> list[int]:
    """hot{host="a"} fired, resolved, fired again (open), hot{host="b"} fired;
    the opening LSNs."""
    with open_disk_store(data, [hot()], Receipts(), lambda: WALL) as store:
        first = store.append(A, 1_000, 0.95)
        store.append(A, 2_000, 0.1)
        second = store.append(A, 3_000, 0.97)
        third = store.append(B, 3_000, 0.99)
    assert first is not None
    assert second is not None
    assert third is not None
    return [first, second, third]


class NoSync(FileOps):
    """A writer's FileOps without the syncs: fifty writes in milliseconds, for
    the tests of timing (the reader sees the same bytes either way)."""

    @override
    def fsync(self, fd: int) -> None:
        pass

    @override
    def sync_directory(self, path: str | os.PathLike[str]) -> None:
        pass


LOG = bytes(range(16))


@contextmanager
def audit_writer(data: Path) -> Iterator[AuditLog]:
    """An AuditLog on `data`, as `ingest` holds it, without syncs."""
    data.mkdir(exist_ok=True)
    medium = DiskMedium(data, ops=NoSync())
    audit = AuditLog(medium.open(AUDIT))
    audit.recover(LOG)
    audit.finish(LOG)
    try:
        yield audit
    finally:
        audit.close()
        medium.close()


def restored(*lsns: int) -> list[Audited]:
    return [Audited(lsn, DeliveryRestored(lsn)) for lsn in lsns]


def lsns_of(rows: Iterable[str]) -> list[int]:
    return [json.loads(line)["lsn"] for line in rows]


KEEPALIVE = 10 * WAIT
"""A stream's keepalive in a test that means "woken": a follower wakes at its
keepalive by itself, so one shorter than `wait_until`'s patience would repair a
lost wake-up before the test could fail on it."""


def wait_until(predicate: Callable[[], object], timeout: float = WAIT) -> None:
    deadline = time.monotonic() + timeout
    while not predicate():
        assert time.monotonic() < deadline, "timed out"
        time.sleep(0.005)


# The answers.


def test_every_answer_is_the_evidence_contracts_with_its_lsn(tmp_path: Path) -> None:
    data = tmp_path / "data"
    first, second, _ = fired(data)
    config = shard_config(hot())
    expected = fresh(data, config)
    view = expected.view
    with live_of(data, config) as live:
        live.tick()
        answer = live.shard()
        assert answer == {
            **shard(view),
            "reader": {
                "caught_up": True,
                "audit_problem": None,
                "series_problem": None,
                "poller_failure": None,
                "audit_doubt": None,
                "series_doubt": None,
            },
        }
        assert answer["lsn"] == view.lsn
        assert live.check("hot") == check(view, "hot", expected.definition)
        assert live.alert("hot", KEY_A, first) == evidence(
            view, "hot", KEY_A, first, expected.definition
        )
        assert live.timeline(None, 100) == timeline(view, None, 100)
        assert live.timeline(view.lsn, 1) == timeline(view, view.lsn, 1)
        assert live.check("cold") is None
        assert live.alert("hot", KEY_A, first + 1) is None
        assert live.alert("hot", "0" * 16, first) is None
        assert live.series("hot", KEY_A, first + 1) is None
        chart = _chart(live, "hot", KEY_A, second)
    found = evidence(view, "hot", KEY_A, second, expected.definition)
    assert found is not None
    with open_series_log(data) as log:
        oracle = episode_chart(log, found, 3_000, places={})  # the newest sample written
    assert chart == {"lsn": view.lsn, **oracle}
    assert [point[1] for point in chart["points"]] == [0.95, 0.1, 0.97]


def test_an_answer_reads_only_what_was_folded_and_nothing_before_the_first_tick(
    tmp_path: Path,
) -> None:
    data = tmp_path / "data"
    fired(data)
    with live_of(data) as live:
        before = live.shard()
        assert before["lsn"] == -1
        assert before["checks"] == {"live": [], "quarantined": [], "removed": []}
        assert before["reader"]["caught_up"] is False  # nothing read yet
        live.tick()
        assert live.shard()["lsn"] == fresh(data).view.lsn


def test_a_query_starts_with_no_audit_and_follows_the_first_ingest(tmp_path: Path) -> None:
    data = tmp_path / "data"
    data.mkdir()
    with live_of(data) as live:
        live.tick()
        empty = live.shard()
        assert empty["lsn"] == -1
        assert empty["reader"]["caught_up"] is True
        assert empty["reader"]["audit_problem"] is None
        assert empty["reader"]["series_problem"] is None
        assert live.newest() is None
        fired(data)
        live.tick()
        assert live.newest() == 3_000
        assert live.shard()["lsn"] == fresh(data).view.lsn
        assert [a["check"] for a in live.shard()["open_alerts"]] == ["hot", "hot"]
        # A series appended after the cache's first fold is followed too.
        answer = live.check("hot")
        assert answer is not None
        newest = answer["episodes"][0]
        found = live.series("hot", newest["group_key"], newest["opened"]["lsn"])
        assert found is not None
        assert found["points"] == [(3_000, 0.99)]


def test_a_query_runs_beside_an_ingest_holding_the_lock(tmp_path: Path) -> None:
    """No lock, nothing written: the store keeps its directory, and a query reads
    what it appends, each tick."""
    data = tmp_path / "data"
    with open_disk_store(data, [hot()], Receipts(), lambda: WALL) as store:
        tree = sorted(os.listdir(data))
        with live_of(data) as live:
            live.tick()
            opened = store.append(A, 1_000, 0.95)
            live.tick()
            assert [a["opened"]["lsn"] for a in live.shard()["open_alerts"]] == [opened]
            assert opened is not None
            chart = live.series("hot", KEY_A, opened)
            assert chart is not None
            assert chart["points"] == [(1_000, 0.95)]
        assert sorted(os.listdir(data)) == tree
        store.append(A, 2_000, 0.1)  # the store still writes: its lock was never touched


def test_a_subscribed_check_reads_as_removed_and_answers(tmp_path: Path) -> None:
    """A check added with `subscribe` (a test tool) has no definition: its delivery
    is on the check, of which no version runs, so it is removed. It must not break an
    answer."""
    data = tmp_path / "data"
    with open_disk_store(data, [], Receipts(), lambda: WALL) as store:
        store.subscribe(hot())
        store.append(A, 1_000, 0.95)
    with live_of(data) as live:
        live.tick()
        assert live.shard()["checks"] == {"live": [], "quarantined": [], "removed": ["hot"]}
        removed = live.check("hot")
        assert removed is not None
        assert removed["section"] == "removed"
        assert removed["episodes"] == []


def test_the_reader_says_when_the_audit_cannot_be_followed(tmp_path: Path) -> None:
    """The query's own problem: what was folded stays, with the reason beside it."""
    data = tmp_path / "data"
    fired(data)
    with live_of(data) as live:
        live.tick()
        lsn = live.shard()["lsn"]
        os.remove(data / AUDIT)
        live.tick()
        answer = live.shard()
    assert answer["reader"]["audit_problem"] == "audit.log is gone"
    assert answer["lsn"] == lsn
    assert len(answer["open_alerts"]) == 2


# Chunks: the first catch-up never holds the lock for the whole audit.


def test_the_explorer_refreshes_in_bounded_chunks_and_returns_each_entry_with_its_place(
    tmp_path: Path,
) -> None:
    data = tmp_path / "data"
    with audit_writer(data) as audit:
        audit.append(restored(1, 2))
        audit.append(restored(3))
        audit.append(restored(4))
    with open_explorer(data, None) as explorer:
        assert not explorer.caught_up
        rows = explorer.refresh(2)
        assert [entry.lsn for _, entry in rows] == [1, 2, 3]
        assert rows[0][0][0] == rows[1][0][0] < rows[2][0][0]
        assert [position[1] for position, _ in rows] == [0, 1, 0]
        assert rows[-1][0] == explorer.view.position
        assert not explorer.caught_up
        assert [entry.lsn for _, entry in explorer.refresh(2)] == [4]
        assert explorer.caught_up


def test_a_long_audit_is_folded_a_chunk_per_tick_and_ends_as_a_fresh_fold(tmp_path: Path) -> None:
    data = tmp_path / "data"
    fired(data)
    with live_of(data, writes_per_poll=1) as live:
        seen = []
        while True:
            more = live.tick()
            answer = live.shard()
            seen.append(answer["lsn"])
            if not more:
                break
            assert answer["reader"]["caught_up"] is False
        assert answer["reader"]["caught_up"] is True
        assert seen == sorted(seen)
        assert len(set(seen)) > 3
        assert {k: v for k, v in answer.items() if k != "reader"} == shard(fresh(data).view)


def test_a_poller_that_fails_stops_and_says_so(
    tmp_path: Path, caplog: pytest.LogCaptureFixture, monkeypatch: pytest.MonkeyPatch
) -> None:
    data = tmp_path / "data"
    fired(data)
    with (
        open_explorer(data, None) as explorer,
        DiskMedium(data, base_of, read_only=True) as series_medium,
    ):
        cache = SeriesCache(LogFollower(series_medium))

        def broken() -> None:
            raise RuntimeError("a bug in the cache")

        monkeypatch.setattr(cache, "poll", broken)
        live = LiveShard(explorer, cache)
        with caplog.at_level(logging.ERROR):
            live.run(0.01)  # returns: the poller stopped
        reader = live.shard()["reader"]
    assert reader["poller_failure"] == "RuntimeError: a bug in the cache"
    assert "query's poller stopped" in caplog.text


def test_infinite_and_nan_values_answer_as_json(tmp_path: Path) -> None:
    data = tmp_path / "data"
    with open_disk_store(data, [hot()], Receipts(), lambda: WALL) as store:
        opened = store.append(A, 1_000, math.inf)
        store.append(A, 2_000, math.nan)
    with live_of(data) as live:
        live.tick()
        chart = _chart(live, "hot", KEY_A, opened)
    assert chart["points"] == [(1_000, "+Inf"), (2_000, "NaN")]
    json.dumps(chart, allow_nan=False)


def test_the_poller_folds_chunk_after_chunk_without_waiting_while_behind(tmp_path: Path) -> None:
    """While the audit is behind, the next tick is at once: the interval (here a
    minute) is only waited once the poll reached the file's end."""
    data = tmp_path / "data"
    with audit_writer(data) as audit:
        for lsn in (1, 2, 3, 4):
            audit.append(restored(lsn))
    with live_of(data, writes_per_poll=1) as live:
        poller = threading.Thread(target=live.run, args=(60,), daemon=True)
        poller.start()
        wait_until(lambda: live.shard()["lsn"] == 4 and live.shard()["reader"]["caught_up"])
        live.stop()
        poller.join(5)
    assert not poller.is_alive()


def test_a_chart_read_between_the_two_polls_of_a_tick_never_says_no_series(tmp_path: Path) -> None:
    """`ingest` writes the WAL before the audit, so the series cache, polled first,
    holds every series the audit then names. A read inside the tick, between
    the two polls, finds the alerts it knows charted. The hook reads at the
    start of the cache's poll: with the audit folded first, that was the gap
    a chart said "no series" in."""
    data = tmp_path / "data"
    with open_disk_store(data, [hot()], Receipts(), lambda: WALL) as store:
        store.append(A, 1_000, 0.1)
    with open_explorer(data, shard_config(hot())) as explorer, open_series_cache(data) as cache:
        charts: list[SeriesAnswer | None] = []

        class Hooked:
            problem = None

            def __getattr__(self, name: str) -> Any:
                return getattr(cache, name)

            def poll(self) -> None:
                charts.extend(
                    live.series("hot", alert["group_key"], alert["opened"]["lsn"])
                    for alert in live.shard()["open_alerts"]
                )
                cache.poll()

        live = LiveShard(explorer, Hooked())
        live.tick()
        with open_disk_store(data, [hot()], Receipts(), lambda: WALL) as store:
            store.append(B, 2_000, 0.99)
        live.tick()  # the hook: nothing open yet (the audit is folded after it)
        live.tick()  # the hook: hot{host="b"} open, its series polled a tick ago
    assert None not in charts
    assert [chart["points"] for chart in charts if chart] == [[(2_000, 0.99)]]


def test_a_batch_ingest_writes_after_the_cache_poll_is_not_folded_before_its_series(
    tmp_path: Path,
) -> None:
    """`ingest` writes a batch to the WAL, then its audit entries. A tick reads the
    audit first and polls the cache second, so a batch that lands after the
    cache's poll (here: injected right after it returns) is not folded by
    that tick: after every complete tick, every open alert's chart has its
    series."""
    data = tmp_path / "data"
    with open_disk_store(data, [hot()], Receipts(), lambda: WALL) as store:
        store.append(A, 1_000, 0.1)
    with open_explorer(data, shard_config(hot())) as explorer, open_series_cache(data) as cache:

        class Racing:
            problem = None
            armed = False

            def __getattr__(self, name: str) -> Any:
                return getattr(cache, name)

            def poll(self) -> None:
                cache.poll()
                if self.armed:
                    self.armed = False
                    with open_disk_store(data, [hot()], Receipts(), lambda: WALL) as store:
                        store.append(B, 2_000, 0.99)

        racing = Racing()
        live = LiveShard(explorer, racing)
        live.tick()
        racing.armed = True
        live.tick()
        assert not racing.armed  # the batch landed in that tick
        charts: list[SeriesAnswer | None] = []
        for _ in range(2):
            charts.extend(
                live.series("hot", alert["group_key"], alert["opened"]["lsn"])
                for alert in live.shard()["open_alerts"]
            )
            live.tick()
    assert None not in charts
    assert [chart["note"] for chart in charts if chart] == [None]
    assert [chart["points"] for chart in charts if chart] == [[(2_000, 0.99)]]


# A series poll that fails once: the chart says why it has no points.


class _FailingReads(FileOps):
    """A reader's FileOps whose next `fail` preads raise EIO."""

    def __init__(self) -> None:
        self.fail = 0

    @override
    def pread(self, fd: int, n: int, offset: int) -> bytes:
        if self.fail:
            self.fail -= 1
            raise OSError(errno.EIO, "Input/output error")
        return super().pread(fd, n, offset)


class _NoFiles(FileOps):
    """A reader's FileOps whose next `fail` opens raise `error` (too many open
    files under a burst of streams, a permission during a deploy)."""

    def __init__(self, error: OSError) -> None:
        self.error = error
        self.fail = 0

    @override
    def open(self, path: str | PathLike[str], flags: int, mode: int = 0o644) -> int:
        if self.fail:
            self.fail -= 1
            raise self.error
        return super().open(path, flags, mode)


@pytest.mark.parametrize("ticks", [1, 2, 3, 4, 5])
@pytest.mark.parametrize(
    "error",
    [
        OSError(errno.EMFILE, "Too many open files"),
        OSError(errno.EIO, "Input/output error"),
        PermissionError(errno.EACCES, "Permission denied"),
    ],
    ids=["EMFILE", "EIO", "EACCES"],
)
def test_a_transient_io_error_never_stops_query(tmp_path: Path, ticks: int, error: OSError) -> None:
    """Every file `query` opens fails for 1 to 5 ticks, then opens again (the
    review's EMFILE: 60 idle streams under `ulimit -n 48`, which stopped both
    followers until a restart). While it lasts the reader names it, as a
    doubt, and says no problem; once it clears, both followers read on: the
    answers are a fresh fold's and the chart a fresh read's."""
    data = tmp_path / "data"
    with open_disk_store(data, [hot()], Receipts(), lambda: WALL) as store:
        store.append(A, 1_000, 0.1)
    audit_ops, series_ops = _NoFiles(error), _NoFiles(error)
    with (
        DiskMedium(data, base_of, read_only=True, ops=audit_ops) as audit_medium,
        DiskMedium(data, base_of, read_only=True, ops=series_ops) as series_medium,
    ):
        cache = SeriesCache(LogFollower(series_medium))
        cache.poll()
        live = LiveShard(
            Explorer(DefinedOnly(AuditFollower(audit_medium), shard_config(hot()))), cache
        )
        live.tick()
        with open_disk_store(data, [hot()], Receipts(), lambda: WALL) as store:
            opened = store.append(B, 2_000, 0.99)
        audit_ops.fail = series_ops.fail = 10**6  # every open, until cleared
        for _ in range(ticks):
            live.tick()
            reader = live.shard()["reader"]
            assert reader["audit_problem"] is None
            assert reader["series_problem"] is None
            assert reader["audit_doubt"] == reader["series_doubt"] == str(error), reader
        audit_ops.fail = series_ops.fail = 0
        live.tick()
        reader = live.shard()["reader"]
        assert reader["audit_doubt"] is None, reader
        assert reader["series_doubt"] is None, reader
        expected = fresh(data, shard_config(hot()))
        assert {k: v for k, v in live.shard().items() if k != "reader"} == shard(expected.view)
        chart = _chart(live, "hot", KEY_B, opened)
        assert (chart["points"], chart["note"]) == ([(2_000, 0.99)], None)


def test_a_chart_says_the_last_series_poll_failed_while_it_is_in_doubt(tmp_path: Path) -> None:
    """A tick whose series poll fails at its first read folds the audit anyway:
    an alert opened on a series the cache has not read yet. Its chart must
    not say "no series" (the series exists; the log could not be read), and
    the failure is not `series_problem` yet (a failure is believed on the
    second look, as the follower's rule has it). The chart says the last
    poll could not read the log, with the error, and that the next one reads
    it again: neither "refused" nor "unreadable", words for a log that is
    refused for good (tests/test_series_cache_follower.py, DOUBT_NOTE). The
    next clean tick charts it."""
    data = tmp_path / "data"
    with open_disk_store(data, [hot()], Receipts(), lambda: WALL) as store:
        store.append(A, 1_000, 0.1)
    reads = _FailingReads()
    with (
        DiskMedium(data, base_of, read_only=True) as audit_medium,
        DiskMedium(data, base_of, read_only=True, ops=reads) as series_medium,
    ):
        cache = SeriesCache(LogFollower(series_medium))
        cache.poll()
        live = LiveShard(
            Explorer(DefinedOnly(AuditFollower(audit_medium), shard_config(hot()))), cache
        )
        live.tick()
        with open_disk_store(data, [hot()], Receipts(), lambda: WALL) as store:
            opened = store.append(B, 2_000, 0.99)
        reads.fail = 1
        live.tick()  # the audit folds hot{host="b"}; the series poll fails
        [alert] = live.shard()["open_alerts"]
        assert (alert["group_key"], alert["opened"]["lsn"]) == (KEY_B, opened)
        assert live.shard()["reader"]["series_problem"] is None
        chart = _chart(live, "hot", KEY_B, opened)
        assert chart["points"] == []
        assert chart["note"] == DOUBT_NOTE
        live.tick()  # a clean poll reads what the failed one missed
        chart = _chart(live, "hot", KEY_B, opened)
        assert chart["note"] is None
        assert chart["points"] == [(2_000, 0.99)]
