"""The composition root: `open_tenant_store` over a medium, from a tenant's config.

docs/adr/0039, "One composition root" and "`ingest`'s notifier is `Refusing`".
One write path: the same root over a `DiskMedium` (what `ingest` runs) and a
`MemoryMedium` (the model), so a test can hold them side by side.
"""

import os
from collections.abc import Callable, Iterable
from pathlib import Path
from typing import override

import pytest

from gregoreo.facts.domain import (
    ConfigApplied,
    Delivered,
    DeliveryFailing,
    Labels,
    Projection,
    Recorded,
    SampleAppended,
    TooFarInFuture,
    TooOld,
)
from gregoreo.facts.domain.checks import Alert, AlertTransition, Check
from gregoreo.facts.domain.scraping import ScrapersConfig
from gregoreo.facts.infrastructure.disk_medium import DiskMedium
from gregoreo.facts.infrastructure.medium import Medium, MemoryMedium
from gregoreo.facts.infrastructure.tenant_log import TenantLog, base_of, segment_name
from gregoreo.facts.infrastructure.wal import WALCorrupted
from gregoreo.ingest import Notifier, TimeSeriesStore, open_memory_store, open_tenant_store
from gregoreo.ingest.adapters.remote_write.status import render_status
from gregoreo.ingest.application.config import Config, Retention
from gregoreo.ingest.application.delivery import NotifierUnavailable, Refusing
from tests import restart_tools
from tests.stores import disk_events, memory_events

CPU = {"__name__": "cpu"}


class Clock:
    """Wall time the test moves by hand, in ms."""

    def __init__(self, now: int = 0) -> None:
        self.now = now

    def __call__(self) -> int:
        return self.now


def _config(*checks: Check, ttl_ms: int = 10**12, segment_size: int = 64 << 20) -> Config:
    return Config(Retention(ttl_ms), segment_size, tuple(checks))


def _segments(medium: DiskMedium | MemoryMedium) -> list[int]:
    return [base_of(n) for n in medium.names() if n.startswith("wal/")]


def test_open_tenant_store_runs_retention_and_rolls_from_the_config(tmp_path: Path) -> None:
    # A TTL of 20 ms and 512-byte segments, both from the config: the log
    # rolls as it fills, and retention, after each roll, deletes the
    # segments whose newest sample is past the TTL, on disk.
    clock = Clock()
    config = _config(Check("cpu_high", CPU, 0.9), ttl_ms=20, segment_size=512)
    with DiskMedium(tmp_path, base_of) as medium:
        with open_tenant_store(medium, config, Refusing(), clock) as store:
            for t in range(1, 101):
                clock.now = t
                store.append(CPU, t, 0.95 if t == 100 else 0.5)
            # The config's checks run: the last sample is over the threshold.
            assert [n.check for n in store.pending] == ["cpu_high"]
            starts = _segments(medium)
            assert len(starts) > 1  # rolled: segment_size came from the config
            assert starts[0] > 0  # retention deleted the oldest: the TTL did too
            with pytest.raises(TooOld):  # the TTL refuses at the door as well
                store.append({**CPU, "x": "y"}, 50, 0.5)
        # The files are the log's segments: the root keeps its log to
        # itself, so they are compared with the log a restart reads.
        log = TenantLog(medium, read_only=True)
        for _ in log.recover()[1]:
            pass
        assert starts == [s.start for s in log.segments()]
        log.close()
    # What was deleted is gone from disk too: a new process reads from the
    # oldest retained segment, and the first samples went with theirs.
    events = [r.event for r in disk_events(tmp_path)]
    times = [e.sample.timestamp for e in events if isinstance(e, SampleAppended)]
    assert times
    assert min(times) > 1


def test_the_store_does_not_close_the_medium(tmp_path: Path) -> None:
    # Whoever opened the medium closes it (gregoreo/ingest/__init__.py): after the
    # store is closed, the directory is still locked and still usable.
    with DiskMedium(tmp_path, base_of) as medium:
        open_tenant_store(medium, _config(), Refusing(), lambda: 1_000).close()
        assert medium.names()
        with open_tenant_store(medium, _config(), Refusing(), lambda: 1_000) as store:
            assert store.append(CPU, 1, 0.5) is not None


def test_refusing_raises_notifier_unavailable() -> None:
    with pytest.raises(NotifierUnavailable, match="no notifier is configured"):
        # Not a notification: Refusing refuses whatever it is given.
        Refusing().notify(Delivered(0))  # type: ignore[arg-type]


def test_refusing_keeps_alerts_pending_and_status_shows_delivery_failing(tmp_path: Path) -> None:
    # Why Refusing (docs/adr/0039): Silent would write every transition as
    # Delivered to nobody, permanently. Refused, the alert stays pending, the
    # problem is a fact (DeliveryFailing), and /status says so (docs/adr/0038).
    # A config per process, as `ingest` loads it: a check holds its alerts'
    # state, so a store must never share one with another store.
    def config() -> Config:
        return _config(Check("cpu_high", CPU, 0.9))

    with (
        DiskMedium(tmp_path, base_of) as medium,
        open_tenant_store(medium, config(), Refusing(), lambda: 1_000) as store,
    ):
        store.append(CPU, 1, 0.95)  # fires
        [owed] = store.pending
        assert isinstance(owed, AlertTransition)
        assert owed.to_state is Alert.State.FIRING
        view = store.status_view()
        assert [(p.kind, p.cause) for p in view.problems] == [("delivery_failing", None)]
        assert view.problems[0].error.type == "NotifierUnavailable"
        assert view.problems[0].error.message == "no notifier is configured"
        assert (view.pending, view.oldest_pending_lsn) == (1, owed.lsn)
        assert render_status(view)[0] == 503
    events = [r.event for r in disk_events(tmp_path)]
    assert not any(isinstance(e, Delivered) and e.deliveries for e in events)
    assert sum(isinstance(e, DeliveryFailing) for e in events) == 1
    # A restart still owes it: nothing was lost.
    with (
        DiskMedium(tmp_path, base_of) as medium,
        open_tenant_store(medium, config(), Refusing(), lambda: 2_000) as store,
    ):
        assert store.pending == (owed,)
        assert [p.kind for p in store.status_view().problems] == ["delivery_failing"]


def _run(medium: Medium, config: Config, batches: range) -> None:
    clock = Clock(1_000)
    with open_tenant_store(medium, config, Refusing(), clock) as store:
        for t in batches:
            store.append(CPU, t, 0.95 if t % 7 == 0 else 0.5)


def test_a_changed_config_on_an_existing_directory_recovers_like_memory(tmp_path: Path) -> None:
    # A restart with new checks and another segment_size, on
    # a data directory that already holds a log. The same runs on the model
    # and on disk end with the same events at the same LSNs and the same
    # segments: a ConfigApplied for the new checks, and the new size taking
    # effect at the next roll.
    def first() -> Config:
        return _config(Check("cpu_high", CPU, 0.9), segment_size=4096)

    def second() -> Config:
        return _config(
            Check("cpu_high", CPU, 0.9),
            Check("cpu_very_high", CPU, 0.99),
            segment_size=256,
        )

    memory = MemoryMedium()
    _run(memory, first(), range(1, 21))
    memory = memory.crash()
    before = _segments(memory)
    _run(memory, second(), range(21, 41))
    memory = memory.crash()
    with DiskMedium(tmp_path, base_of) as disk:
        _run(disk, first(), range(1, 21))
    with DiskMedium(tmp_path, base_of) as disk:
        assert _segments(disk) == before == [0]  # 4096 bytes: no roll yet
        _run(disk, second(), range(21, 41))
        segments = _segments(disk)
    assert segments == _segments(memory)
    assert len(segments) > 2  # rolled at 256, not at 4096
    expected = memory_events(memory)
    got = disk_events(tmp_path)
    assert [(r.lsn, r.event) for r in got] == [(r.lsn, r.event) for r in expected]
    applied = [r.event for r in got if isinstance(r.event, ConfigApplied)]
    assert [len(a.identities) for a in applied] == [1, 2]


def test_a_notifier_of_none_is_refused_and_the_directory_is_left_as_found(tmp_path: Path) -> None:
    # None would reach the store's default, Silent: every decision written
    # as delivered to nobody, permanently. The root refuses it before
    # building anything.
    with DiskMedium(tmp_path, base_of) as medium:
        with pytest.raises(TypeError, match="needs a notifier"):
            open_tenant_store(medium, _config(), None)  # type: ignore[arg-type]
        assert medium.names() == []


# --- every setting reaches the store, through both roots, with and without a clock ---
#
# Driven through the public roots only: most store tests open their stores
# with a copy of the root's builder (tests/stores.py, `open_test_store`), so
# they pass whatever the root itself drops.

NOW = 1_000
KEEP_ALL = 10**15  # a TTL past the wall clock's own age: samples at 1, 2, ... are kept


class Seen:
    """A projection that keeps every event it is given."""

    def __init__(self) -> None:
        self.events: list[object] = []

    def apply(self, entry: Recorded) -> None:
        self.events.append(entry.event)


def _memory_root(
    medium: MemoryMedium,
    config: Config,
    notifier: Notifier,
    clock: Callable[[], int] | None = None,
    *,
    projections: Iterable[Projection] = (),
) -> TimeSeriesStore:
    """`open_memory_store`, called as `open_tenant_store` is."""
    return open_memory_store(
        medium,
        [*config.checks, *projections],
        notifier,
        clock,
        segment_size=config.segment_size,
        retention=config.retention,
        scrapers=config.scrapers,
    )


type Root = Callable[..., TimeSeriesStore]


@pytest.fixture(params=[open_tenant_store, _memory_root], ids=["tenant", "memory"])
def root(request: pytest.FixtureRequest) -> Root:
    opener: Root = request.param
    return opener


@pytest.fixture(params=[None, Clock(NOW)], ids=["wall clock", "clock given"])
def clock(request: pytest.FixtureRequest) -> Clock | None:
    given: Clock | None = request.param
    return given


def test_a_root_forwards_the_projections(root: Root, clock: Clock | None) -> None:
    seen = Seen()
    with root(
        MemoryMedium(), _config(ttl_ms=KEEP_ALL), Refusing(), clock, projections=[seen]
    ) as store:
        store.append(CPU, 1, 0.5)
    assert any(isinstance(e, SampleAppended) for e in seen.events)


def test_a_root_runs_the_checks_first_then_the_projections_in_the_order_given(
    root: Root, clock: Clock | None
) -> None:
    order: list[str] = []

    class Noted(Check):
        @override
        def apply(self, entry: Recorded) -> None:
            if isinstance(entry.event, SampleAppended):
                order.append(self.name)
            super().apply(entry)

    class Named:
        def __init__(self, name: str) -> None:
            self.name = name

        def apply(self, entry: Recorded) -> None:
            if isinstance(entry.event, SampleAppended):
                order.append(self.name)

    config = _config(Noted("check a", CPU, 0.9), Noted("check b", CPU, 0.9), ttl_ms=KEEP_ALL)
    projections = [Named("first"), Named("second")]
    with root(MemoryMedium(), config, Refusing(), clock, projections=projections) as store:
        store.append(CPU, 1, 0.5)
    assert order == ["check a", "check b", "first", "second"]


def test_a_root_forwards_the_checks_and_the_notifier(root: Root, clock: Clock | None) -> None:
    notifier = restart_tools.Notifier()
    config = _config(Check("cpu_high", CPU, 0.9), ttl_ms=KEEP_ALL)
    with root(MemoryMedium(), config, notifier, clock) as store:
        store.append(CPU, 1, 0.95)
        assert store.pending == ()
    assert len(notifier.sent) == 1


def test_a_root_forwards_the_segment_size(root: Root, clock: Clock | None) -> None:
    medium = MemoryMedium()
    with root(medium, _config(ttl_ms=KEEP_ALL, segment_size=512), Refusing(), clock) as store:
        for t in range(1, 101):
            store.append(CPU, t, 0.5)
    assert len(_segments(medium)) > 1


@pytest.mark.parametrize(
    ("retention", "refused"),
    [
        (Retention(ttl_ms=20), [TooOld, TooFarInFuture]),
        (Retention(KEEP_ALL), [TooFarInFuture]),
        (Retention(KEEP_ALL, future_margin_ms=2**62), []),
    ],
    ids=["short ttl", "long ttl", "wide margin"],
)
def test_a_root_forwards_the_retention(
    root: Root, clock: Clock | None, retention: Retention, refused: list[type[Exception]]
) -> None:
    # Times that lie on the same side of each bound under any wall clock
    # after 1970 as under `Clock(NOW)`: 1 is past a TTL of 20 ms and within
    # KEEP_ALL, 2**61 is past the default future margin and within 2**62.
    config = Config(retention, 64 << 20, ())
    with root(MemoryMedium(), config, Refusing(), clock) as store:
        result = store.append_batch([(CPU, 1, 0.5), (CPU, 2**61, 0.5)])
    assert [type(error) for _, error in result.rejected] == refused


def test_a_root_forwards_the_scrapers_policy(root: Root, clock: Clock | None) -> None:
    # The replica label is removed. With no scrapers' config it would be stored.
    config = Config(Retention(KEEP_ALL), 64 << 20, (), ScrapersConfig())
    stored = {**CPU, "gregoreo_cluster": "eu"}
    with root(MemoryMedium(), config, Refusing(), clock) as store:
        store.append({**stored, "__replica__": "a"}, 1, 0.5)
        assert [labels for _, labels, _ in store.latest({})] == [Labels.of(stored)]


def test_a_root_forwards_the_clock(root: Root) -> None:
    seen, config = Seen(), _config(Check("cpu_high", CPU, 0.9))
    with root(MemoryMedium(), config, Refusing(), Clock(NOW), projections=[seen]):
        pass
    assert [e.at for e in seen.events if isinstance(e, ConfigApplied)] == [NOW]


# --- a start that is refused closes the log's files -------------------------------


def _refused_start_leaks_nothing(
    directory: Path,
    match: str,
    error: type[BaseException] = WALCorrupted,
    projections: Iterable[Projection] = (),
) -> None:
    config = _config(Check("cpu_high", CPU, 0.9), segment_size=512)
    with DiskMedium(directory, base_of) as medium:
        before = len(os.listdir("/dev/fd"))
        with pytest.raises(error, match=match):
            open_tenant_store(medium, config, Refusing(), Clock(NOW), projections=projections)
        assert len(os.listdir("/dev/fd")) == before


def test_a_start_refused_by_the_log_closes_its_files(tmp_path: Path) -> None:
    with (
        DiskMedium(tmp_path, base_of) as medium,
        open_tenant_store(medium, _config(), Refusing(), Clock(NOW)) as store,
    ):
        for t in range(1, 4):
            store.append(CPU, t, 0.5)
    segment = tmp_path / segment_name(0)
    damaged = bytearray(segment.read_bytes())
    damaged[len(damaged) // 2] ^= 0xFF  # valid records follow it: not a torn tail
    segment.write_bytes(damaged)
    _refused_start_leaks_nothing(tmp_path, "WAL corrupted")


def test_a_start_interrupted_in_its_replay_closes_the_log_s_files(tmp_path: Path) -> None:
    # Not an Exception, so no quarantine and no refusal: a Ctrl-C while a
    # start replays leaves no file open either.
    class Interrupted:
        def apply(self, _entry: Recorded) -> None:
            raise KeyboardInterrupt("while replaying")

    with (
        DiskMedium(tmp_path, base_of) as medium,
        open_tenant_store(medium, _config(), Refusing(), Clock(NOW)) as store,
    ):
        store.append(CPU, 1, 0.5)
    _refused_start_leaks_nothing(tmp_path, "while replaying", KeyboardInterrupt, [Interrupted()])


def test_a_start_refused_by_a_check_s_snapshot_closes_the_log_s_files(tmp_path: Path) -> None:
    class Truncated(Check):
        @override
        def snapshot(self) -> bytes:
            return b""

    config = _config(Truncated("cpu_high", CPU, 0.9), segment_size=512)
    with (
        DiskMedium(tmp_path, base_of) as medium,
        open_tenant_store(medium, config, Refusing(), Clock(NOW)) as store,
    ):
        for t in range(1, 101):
            store.append(CPU, t, 0.5)
        assert len(_segments(medium)) > 1  # the last one begins with a snapshot
    _refused_start_leaks_nothing(tmp_path, "snapshot: .*truncated check snapshot")
