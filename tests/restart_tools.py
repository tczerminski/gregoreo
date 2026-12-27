"""Stores opened on a `MemoryMedium`, restarted, and compared, for tests.

Shared by the snapshot, retention, drop, scraping, audit and decision tests: open a
store as the snapshot tests do (`open_restarted_store`), show that a recovery refuses
and repairs nothing (`refuses`), and compare what a restart rebuilds with
what the store held (`state`, `checked`, `latest`, `held`, `leaders`).
"""

import dataclasses
import random
import struct
from collections.abc import Callable, Iterable
from typing import Any

import pytest

from gregoreo.facts.domain import (
    Delivery,
    Labels,
    Projection,
    Receipt,
    Sample,
    SeriesId,
)
from gregoreo.facts.domain.checks import (
    Alert,
    Check,
    CheckClosing,
    Duration,
    Notification,
    Samples,
)
from gregoreo.facts.domain.scraping import ScrapersConfig
from gregoreo.facts.domain.snapshot import Snapshot
from gregoreo.facts.infrastructure.event_log import Encoded
from gregoreo.facts.infrastructure.medium import MemoryMedium
from gregoreo.facts.infrastructure.wal import WALCorrupted
from gregoreo.ingest.application import TimeSeriesStore
from gregoreo.ingest.application.ports import EventLog
from gregoreo.ingest.infrastructure.log_writer import LogWriter
from tests.delivering import delivering
from tests.medium_tools import files
from tests.stores import log_of, store_over, with_log

CPU = {"__name__": "cpu"}
LOG_A, LOG_B = bytes(16), bytes([1]) * 16


def default_checks() -> list[Any]:
    """`open_restarted_store`'s checks unless it is given others."""
    return [
        Check("hot", CPU, threshold=50.0, debounce=Duration(2), resolve_debounce=Duration(2)),
        Check("flappy", CPU, threshold=50.0, debounce=Samples(2)),
    ]


class Receiver:
    """Records what it sent; fails while `down`, on the given calls, or at random."""

    def __init__(self, seed: int = 0, rate: float = 0.0, fail_on: tuple[int, ...] = ()) -> None:
        self.rng = random.Random(seed)
        self.rate = rate
        self.fail_on = set(fail_on)
        self.down = False
        self.calls = 0
        self.sent: list[Any] = []

    def notify(self, notification: Notification) -> list[Receipt]:
        self.calls += 1
        if self.down or self.calls in self.fail_on or self.rng.random() < self.rate:
            raise RuntimeError("receiver is down")
        self.sent.append(notification)
        return [Receipt("ops", "", "")]


def down() -> Receiver:
    n = Receiver()
    n.down = True
    return n


def open_restarted_store(
    m: MemoryMedium,
    checks: Iterable[Projection] | None = None,
    receiver: Receiver | None = None,
    *,
    segment_size: int = 32,
    log_id: bytes = LOG_A,
    log: Callable[..., EventLog[Encoded]] = LogWriter,
    scrapers: ScrapersConfig | None = None,
) -> TimeSeriesStore:
    shard_log = log(m, segment_size, new_log_id=lambda: log_id)
    try:
        store = delivering(
            store_over(
                shard_log,
                default_checks() if checks is None else checks,
                clock=lambda: 0,
                scrapers=scrapers,
            ),
            receiver,
            lambda: 0,
        )
    except BaseException:
        shard_log.close()
        raise
    return with_log(store, shard_log, m)


def refuses(
    m: MemoryMedium,
    match: str,
    opener: Callable[..., TimeSeriesStore] | None = None,
    **kwargs: Any,
) -> None:
    """Recovery refuses with WALCorrupted, repairing nothing.

    `opener`: how the store is opened, `open_restarted_store` by default; the composition
    root for damage only it reports as corruption (a snapshot's)."""
    before = files(m)
    with pytest.raises(WALCorrupted, match=match):
        (opener or open_restarted_store)(m, **kwargs)
    assert files(m) == before


def key(n: Notification | Delivery) -> tuple[Any, ...]:
    """(check, version, group, LSN, state) of a notification or of a Delivery of one."""
    if isinstance(n, CheckClosing):
        return (n.check, n.version, None, n.lsn, Alert.State.OK)
    if isinstance(n, Delivery):
        return (n.name.check, n.name.version, n.name.group, n.name.lsn, n.state)
    return (n.check, n.version, n.group, n.lsn, n.to_state)


def plain(n: Notification) -> tuple[Any, ...]:
    """A notification as a comparable value, its type's name first."""
    return (type(n).__name__, *dataclasses.astuple(n))


def without_lsn(n: Notification) -> tuple[Any, ...]:
    return plain(dataclasses.replace(n, lsn=0))


def snapshot_now(store: TimeSeriesStore) -> Snapshot:
    """The store's state now, as a roll at its log's end would write it."""
    return store.snapshot(log_of(store).segments()[-1].end)


def state(store: TimeSeriesStore, checks: list[Any], *, lsns: bool = True) -> tuple[Any, ...]:
    """What a restart rebuilds: check states, owed notifications, open alerts, guard."""
    snapshot = snapshot_now(store)
    alerts = snapshot.open_alerts
    if lsns:
        return (
            [c.states() for c in checks],
            [plain(n) for n in store.owed],
            alerts,
            snapshot.last_timestamps,
        )
    return (
        [c.states() for c in checks],
        [without_lsn(n) for n in store.owed],
        [(i, group, state) for i, group, _, state in alerts.decided],
        [i for i, _ in alerts.closed],
        snapshot.last_timestamps,
    )


def per_host() -> list[Any]:
    """The checks, one alert per host: the workload's 20 series then make
    hundreds of decisions, not the two of one alert per check."""
    return [
        Check(
            "hot",
            CPU,
            threshold=50.0,
            debounce=Duration(2),
            resolve_debounce=Duration(2),
            independent_by=["host"],
        ),
        Check("flappy", CPU, threshold=50.0, debounce=Samples(2), independent_by=["host"]),
    ]


def workload(seed: int) -> list[list[Any]]:
    """2,000 samples of 20 series around both checks' threshold, in 100 batches."""
    rng = random.Random(seed)
    return [
        [({**CPU, "host": f"h{h:02d}"}, t, rng.uniform(44.0, 56.0)) for h in range(20)]
        for t in range(1, 101)
    ]


def checked(store: TimeSeriesStore) -> list[tuple[str, bytes]]:
    """Each check the store runs now and is well, in its order: its identity and its state,
    as a snapshot has them."""
    return list(snapshot_now(store).checks.items())


def _by_bits(rows: Iterable[tuple[SeriesId, Labels, Sample]]) -> list[tuple[Any, ...]]:
    # Each value by its bits: a NaN (the machine writes them) is never ==
    # itself, and two NaN payloads are different samples.
    return [(i, k, x.timestamp, struct.pack("<d", x.value)) for i, k, x in rows]


def latest(store: TimeSeriesStore) -> list[tuple[Any, ...]]:
    """`latest({})`, comparable with ==."""
    return _by_bits(store.latest({}))


def held(store: TimeSeriesStore, oldest: int | None = None) -> list[tuple[Any, ...]]:
    """Every sample in memory, comparable with ==: what a snapshot leaves out, and
    what tells a resend from a late sample. With `oldest`, none older: a
    restart evicts by the clock at once and live at its next roll, and until
    then live refuses a sample that old as TooOld, held or not."""
    rows = _by_bits(store.held({}))
    return rows if oldest is None else [r for r in rows if r[2] >= oldest]


def leaders(store: TimeSeriesStore) -> tuple[Any, ...]:
    """Who leads each scraping cluster since when, and by which configuration."""
    snapshot = snapshot_now(store)
    return snapshot.scraping_leaders, snapshot.scrapers_config
