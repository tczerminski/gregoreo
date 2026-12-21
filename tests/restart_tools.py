"""Stores opened on a `MemoryMedium`, restarted, and compared, for tests.

Shared by the snapshot, retention, drop, HA, audit and decision tests: open a
store as the snapshot tests do (`open_store`), show that a recovery refuses
and repairs nothing (`refuses`), and compare what a restart rebuilds with
what the store held (`state`, `checked`, `latest`, `leaders`).
"""

import dataclasses
import random
import struct
from collections.abc import Callable, Iterable
from typing import Any

import pytest

from gregoreo.facts.domain import (
    Delivery,
    Projection,
    Receipt,
    Recorded,
    SampleAppended,
)
from gregoreo.facts.domain.checks import (
    Alert,
    Check,
    CheckRemoved,
    Duration,
    Notification,
    Samples,
)
from gregoreo.facts.domain.ha import HAConfig
from gregoreo.facts.infrastructure.event_log import Encoded
from gregoreo.facts.infrastructure.medium import MemoryMedium
from gregoreo.facts.infrastructure.tenant_log import TenantLog
from gregoreo.facts.infrastructure.wal import WALCorrupted
from gregoreo.ingest.application import TimeSeriesStore
from gregoreo.ingest.application.store import EventLog
from tests.medium_tools import files
from tests.stores import series_checks, with_log

CPU = {"__name__": "cpu"}
LOG_A, LOG_B = bytes(16), bytes([1]) * 16


def default_checks() -> list[Any]:
    """`open_store`'s checks unless it is given others."""
    return [
        Check("hot", CPU, threshold=50.0, debounce=Duration(2), resolve_debounce=Duration(2)),
        Check("flappy", CPU, threshold=50.0, debounce=Samples(2)),
    ]


class Notifier:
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
            raise RuntimeError("notifier is down")
        self.sent.append(notification)
        return [Receipt("ops", "", "")]


def down() -> Notifier:
    n = Notifier()
    n.down = True
    return n


def open_store(
    m: MemoryMedium,
    checks: Iterable[Projection] | None = None,
    notifier: Notifier | None = None,
    *,
    segment_size: int = 32,
    log_id: bytes = LOG_A,
    log: Callable[..., EventLog[Encoded]] = TenantLog,
    ha: HAConfig | None = None,
) -> TimeSeriesStore:
    tenant = log(m, segment_size, new_log_id=lambda: log_id)
    try:
        store = TimeSeriesStore(
            tenant, default_checks() if checks is None else checks, notifier, clock=lambda: 0, ha=ha
        )
    except BaseException:
        tenant.close()
        raise
    return with_log(store, tenant)


def refuses(
    m: MemoryMedium,
    match: str,
    opener: Callable[..., TimeSeriesStore] | None = None,
    **kwargs: Any,
) -> None:
    """Recovery refuses with WALCorrupted, repairing nothing.

    `opener`: how the store is opened, `open_store` by default; the composition
    root for damage only it reports as corruption (a snapshot's)."""
    before = files(m)
    with pytest.raises(WALCorrupted, match=match):
        (opener or open_store)(m, **kwargs)
    assert files(m) == before


def key(n: Notification | Delivery) -> tuple[Any, ...]:
    """(check, version, group, LSN, state) of a notification or of a Delivery of one."""
    if isinstance(n, CheckRemoved):
        return (n.check, n.version, None, n.lsn, Alert.State.OK)
    if isinstance(n, Delivery):
        return (n.check, n.version, n.group, n.lsn, n.state)
    return (n.check, n.version, n.group, n.lsn, n.to_state)


def plain(n: Notification) -> tuple[Any, ...]:
    """A notification as a comparable value, its type's name first."""
    return (type(n).__name__, *dataclasses.astuple(n))


def without_lsn(n: Notification) -> tuple[Any, ...]:
    return plain(dataclasses.replace(n, lsn=0))


def state(store: TimeSeriesStore, checks: list[Any], *, lsns: bool = True) -> tuple[Any, ...]:
    """What a restart rebuilds: check states, owed notifications, open alerts, guard."""
    alerts = store._open.snapshot()
    if lsns:
        return (
            [c.states() for c in checks],
            [plain(n) for n in store.pending],
            alerts,
            store._registry.last_timestamps(),
        )
    return (
        [c.states() for c in checks],
        [without_lsn(n) for n in store.pending],
        [(i, group, state) for i, group, _, state in alerts.decided],
        [i for i, _ in alerts.closed],
        store._registry.last_timestamps(),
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


def checked(store: TimeSeriesStore) -> list[Any]:
    return [(c.identity, c.states()) for c in series_checks(store)]


def latest(store: TimeSeriesStore) -> list[tuple[Any, ...]]:
    """`latest({})`, each value by its bits: a NaN (the machine writes them) is
    never == itself, and two NaN payloads are different samples."""
    return [(i, k, x.timestamp, struct.pack("<d", x.value)) for i, k, x in store.latest({})]


def leaders(store: TimeSeriesStore) -> tuple[Any, ...]:
    """Who leads each HA cluster since when, and by which configuration."""
    return store._ha.table(), store._ha.config


def warming_from(check: Check, since: int) -> Check:
    """The reference's `check`: it ignores every sample before LSN `since`.

    Checks warm up from the hot tail (docs/adr/0040, "The hot tail"): a check
    that starts, by a config or a subscribe, sees the samples from the hot tail
    of that moment on, and a restart from a snapshot carries what it saw since.
    So the reference, which replays the whole log into every check
    (FullReplay), must hold back from each check the samples before its own
    start's hot tail: the simple model of the rule, per check. Options were one
    LSN for every check (the subject's checks started at different moments, so
    their memories begin at different LSNs) or comparing only checks whose
    memory is short (weaker: a section that lost old memory would pass).
    Wrapped on the instance, so the check keeps its type, its codec and its
    identity: the two stores' snapshots stay the same bytes.
    """
    apply = check.apply

    def apply_from(entry: Recorded) -> None:
        if isinstance(entry.event, SampleAppended) and entry.lsn < since:
            return
        apply(entry)

    vars(check)["apply"] = apply_from
    return check
