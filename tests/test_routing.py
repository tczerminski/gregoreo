from abc import ABCMeta
from collections.abc import Mapping
from pathlib import Path
from typing import Any, override

import pytest

from gregoreo.facts.domain import (
    CheckQuarantined,
    DeliveryFailed,
    DeliveryRestored,
    DomainEvent,
    ErrorValue,
    Labels,
    Recorded,
    SampleAppended,
    ScrapersConfigApplied,
    ScrapingLeaderChanged,
    SeriesDefined,
    SeriesId,
)
from gregoreo.facts.domain.checks import (
    Alert,
    AlertChanged,
    Check,
    DecidingProjection,
    SeriesPhase,
    SeriesPhaseChanged,
)
from gregoreo.facts.domain.checks.base import AlertTransition
from gregoreo.facts.domain.checks.phases import Window
from gregoreo.facts.domain.scraping import ScrapersConfig
from gregoreo.facts.infrastructure.medium import MemoryMedium
from gregoreo.ingest import open_memory_store
from gregoreo.ingest.application import TimeSeriesStore
from gregoreo.ingest.infrastructure.log_writer import LogWriter
from tests.check_facts import AT, UP, UP_BUNDLE
from tests.delivering import report_all
from tests.log_tools import segment_file
from tests.stores import append_reported, disk_events, holds, log_of, open_disk_store

FIRING = Alert.State.FIRING
CPU_A = {"__name__": "cpu", "host": "a"}
CPU_B = {"__name__": "cpu", "host": "b"}
MEM = {"__name__": "mem", "host": "a"}


@pytest.fixture
def path(tmp_path: Path) -> Path:
    return tmp_path / "data"


class Counting:
    """Counts the events it is given, by type and series. Observer if given a name."""

    def __init__(self, name: str | None = None) -> None:
        if name is not None:
            self.observes = lambda labels: dict(labels.pairs)["__name__"] == name
        self.definitions = 0
        self.samples: list[int] = []

    def apply(self, entry: Recorded) -> None:
        match entry.event:
            case SeriesDefined():
                self.definitions += 1
            case SampleAppended(series_id, _):
                self.samples.append(series_id)
            case _:
                pass  # what else a projection is given: not counted here


class CountingCheck(Check):
    def __init__(self, name: str, matcher: Mapping[str, str]) -> None:
        super().__init__(name, matcher, threshold=0.9)
        self.samples = 0

    @override
    def apply(self, entry: Recorded[DomainEvent]) -> None:
        if isinstance(entry.event, SampleAppended):
            self.samples += 1
        super().apply(entry)


def write(store: TimeSeriesStore) -> None:
    for ts in range(3):
        store.append(CPU_A, timestamp=ts, value=1.0)
        store.append(CPU_B, timestamp=ts, value=0.1)
        store.append(MEM, timestamp=ts, value=1.0)


def test_a_check_only_gets_samples_of_series_it_tracks(path: Path) -> None:
    host_a = CountingCheck("host_a", {"host": "a"})
    cpu_b = CountingCheck("cpu_b", CPU_B)
    with open_disk_store(path, projections=[host_a, cpu_b]) as store:
        write(store)
    assert host_a.samples == 6  # cpu{a} and mem{a}
    assert cpu_b.samples == 3


def test_definitions_reach_every_projection_and_plain_ones_get_every_sample(path: Path) -> None:
    plain, cpu_only = Counting(), Counting("cpu")
    with open_disk_store(path, projections=[plain, cpu_only]) as store:
        write(store)
    assert plain.definitions == cpu_only.definitions == 3
    assert len(plain.samples) == 9
    assert len(cpu_only.samples) == 6


class Unrouted:
    """Hides a check behind a plain projection: no observes, so every sample reaches it."""

    def __init__(self, check: Check) -> None:
        self.check = check

    def apply(self, entry: Recorded) -> None:
        self.check.apply(entry)


def test_routing_changes_no_decision(path: Path) -> None:
    def checks() -> list[Check]:
        return [Check("cpu", {"__name__": "cpu"}, 0.9), Check("all", {}, 0.9)]

    routed, unrouted = checks(), checks()
    with open_disk_store(path, projections=routed) as store:
        write(store)
    with open_disk_store(path.with_name("other.bin"), projections=map(Unrouted, unrouted)) as store:
        write(store)
    assert [c.states() for c in routed] == [c.states() for c in unrouted]
    assert routed[0].states()
    assert len(routed[1].states()) == 3


def test_routes_are_rebuilt_on_restart(path: Path) -> None:
    with open_disk_store(path) as store:
        store.append(CPU_A, timestamp=0, value=0.1)
        store.append(MEM, timestamp=0, value=0.1)
    check = CountingCheck("cpu", {"__name__": "cpu"})
    with open_disk_store(path, projections=[check]) as store:
        store.append(CPU_A, timestamp=1, value=1.0)
        store.append(MEM, timestamp=1, value=1.0)
    assert check.samples == 2  # one replayed, one live; never mem
    state = check.state(SeriesId(1))
    assert state is not None
    assert state.firing


def test_a_subscribed_check_is_routed_for_old_and_new_series(path: Path) -> None:
    with open_disk_store(path) as store:
        store.append(CPU_A, timestamp=0, value=0.1)
        store.append(MEM, timestamp=0, value=0.1)
        check = CountingCheck("cpu", {"__name__": "cpu"})
        store.subscribe(check)
        assert check.samples == 1  # warm-up: the cpu sample only
        store.append(CPU_A, timestamp=1, value=1.0)
        store.append(CPU_B, timestamp=1, value=1.0)  # a series defined after subscribing
        store.append(MEM, timestamp=1, value=1.0)
    assert check.samples == 3
    assert {sid for sid, s in check.states().items() if s.firing} == {1, 3}


class BrokenSelects(Counting):
    def __init__(self) -> None:
        super().__init__()
        self.observes = self._observes

    def _observes(self, labels: Labels) -> bool:
        if dict(labels.pairs)["__name__"] == "mem":
            raise KeyError("bug in observes")
        return True


def test_observes_raising_quarantines_at_the_definition_live_and_on_replay(path: Path) -> None:
    healthy = Counting()
    with open_disk_store(path, projections=[BrokenSelects(), healthy]) as store:
        cpu_lsn = store.append(CPU_A, timestamp=0, value=1.0)
        mem_lsn = store.append(MEM, timestamp=0, value=1.0)
        store.append(CPU_A, timestamp=1, value=1.0)
        [quarantine] = store.quarantined
    assert cpu_lsn is not None
    assert mem_lsn is not None
    assert cpu_lsn < quarantine.lsn < mem_lsn  # at mem's definition, before its sample
    assert len(healthy.samples) == 3

    broken = BrokenSelects()
    with open_disk_store(path, projections=[broken]) as store:
        assert [q.lsn for q in store.quarantined] == [quarantine.lsn]
    assert broken.samples == [1]  # the cpu sample before mem was defined


class CountingDrains(Check):
    def __init__(self, name: str, matcher: Mapping[str, str]) -> None:
        super().__init__(name, matcher, threshold=0.9)
        self.drains = 0

    @override
    def drain(self) -> list[AlertTransition]:
        self.drains += 1
        return super().drain()


def test_only_checks_that_got_an_event_are_drained(path: Path) -> None:
    cpu, disk = (
        CountingDrains("cpu", {"__name__": "cpu"}),
        CountingDrains("disk", {"__name__": "disk"}),
    )
    with open_disk_store(path, projections=[cpu, disk]) as store:
        after_start = disk.drains
        store.append(CPU_A, timestamp=0, value=1.0)  # a new series: both see its definition
        store.append(CPU_A, timestamp=1, value=1.0)
        store.append(CPU_A, timestamp=2, value=0.1)
    assert disk.drains == after_start + 1
    assert cpu.drains == after_start + 3


class Facts:
    """Keeps every problem fact it is given. Observer if given a name, like Counting."""

    def __init__(self, name: str | None = None) -> None:
        if name is not None:
            self.observes = lambda labels: dict(labels.pairs)["__name__"] == name
        self.facts: list[Any] = []

    def apply(self, entry: Recorded) -> None:
        if isinstance(entry.event, CheckQuarantined | DeliveryFailed | DeliveryRestored):
            self.facts.append(entry.event)


class FactsCheck(CountingCheck):
    def __init__(self, name: str, matcher: Mapping[str, str]) -> None:
        super().__init__(name, matcher)
        self.facts: list[Any] = []

    @override
    def apply(self, entry: Recorded) -> None:
        if isinstance(entry.event, CheckQuarantined | DeliveryFailed | DeliveryRestored):
            self.facts.append(entry.event)
        super().apply(entry)


# The quarantine after another record: a fact is refused unless its failed
# LSN (0) is below its own.
FAILED = DeliveryFailed("cpu", "1", Labels(()), 0, ErrorValue("OSError", "down"), 2)
QUARANTINED = CheckQuarantined("cpu@1", 0, None, ErrorValue("KeyError", "'x'"), 1)
RESTORED = DeliveryRestored(3)
PROBLEMS: list[DomainEvent] = [FAILED, QUARANTINED, RESTORED]


def _append_problems(store: TimeSeriesStore) -> None:
    """PROBLEMS written to the store's log, each as the fact of its kind."""
    log_of(store).append(FAILED)
    log_of(store).append(QUARANTINED)
    log_of(store).append(RESTORED)


def test_problem_facts_reach_plain_projections_only(path: Path) -> None:
    # As a Delivered: about the store, not about series, so never to an
    # Observer, and so never to a check (checks are Observers).
    with open_disk_store(path) as store:
        store.append(CPU_A, timestamp=0, value=1.0)
        _append_problems(store)
    plain, observer, check = Facts(), Facts("cpu"), FactsCheck("cpu", {"__name__": "cpu"})
    with open_disk_store(path, projections=[plain, observer, check]) as store:  # replay
        assert plain.facts == PROBLEMS
        assert observer.facts == check.facts == []
        assert check.samples == 1  # it was fed: just not the facts
        late_plain, late_observer = Facts(), Facts("cpu")
        store.subscribe(late_plain)  # warm-up
        store.subscribe(late_observer)
        late_check = FactsCheck("late", {"__name__": "cpu"})
        store.subscribe(late_check)  # a check's warm-up: no facts either
        assert late_plain.facts == PROBLEMS
        assert late_observer.facts == late_check.facts == []
        assert store.quarantined == ()


# The cost of routing a sample, in identity work: a check's identity is
# name@version, the version a hash of `definition()`, so computing it costs a
# dict, a JSON dump and a SHA-256. A sample's identity work must grow with
# the checks it is routed to, never with every check configured: a store of
# K checks with one of them on series `a` computes as many identities per
# sample of `a` as a store of that one check alone. Counted, not timed. Only
# identity work is counted: a pass over the configured checks that computes
# no identity (a list copy, the routing of a new series) is not.


class IdentityCounting(Check):
    """A threshold check counting its `definition()` computations and its
    `version` and `identity` reads (the base computes the version from the
    definition, and the identity from the version)."""

    def __init__(self, name: str, matcher: Mapping[str, str]) -> None:
        super().__init__(name, matcher, threshold=0.9)
        self.definitions = self.versions = self.identities = 0

    @override
    def definition(self) -> Check.Definition:
        self.definitions += 1
        return super().definition()

    @override
    @property
    def version(self) -> str:
        self.versions += 1
        return super().version

    @override
    @property
    def identity(self) -> str:
        self.identities += 1
        return super().identity

    def counts(self) -> tuple[int, int, int]:
        return self.definitions, self.versions, self.identities


# One sample per batch, as the push model writes them: it fires, resolves and
# fires again, so the routed check decides at three of them.
VALUES = [1.0, 1.0, 0.1, 0.1, 1.0, 1.0]


def _run(
    directory: Path, configured: int
) -> tuple[list[IdentityCounting], IdentityCounting, list[tuple[int, int, int]]]:
    """`configured` checks, the last one on series `a` (CPU_A), the others on
    host b, which no sample has; each check's counts after the store opened
    and after the first sample (which defines `a`), and the routed check's."""
    others = [IdentityCounting(f"other{i}", {"host": "b"}) for i in range(configured - 1)]
    routed = IdentityCounting("cpu_a", CPU_A)
    checks = [*others, routed]
    with open_disk_store(directory, projections=checks) as store:
        store.append(CPU_A, timestamp=0, value=VALUES[0])
        set_up = [c.counts() for c in checks]
        for ts, value in enumerate(VALUES[1:], start=1):
            store.append(CPU_A, timestamp=ts, value=value)
    return others, routed, set_up


@pytest.mark.parametrize("configured", [2, 50])
def test_a_sample_computes_no_identity_of_a_check_it_is_not_routed_to(
    tmp_path: Path, configured: int
) -> None:
    # Series `a` is defined at the first sample, and a definition goes to
    # every projection (wants): that is setup. Every later sample of `a`
    # reaches the routed check only.
    others, _, set_up = _run(tmp_path / "data", configured)
    after = [c.counts() for c in others]
    assert after == set_up[:-1]


def test_a_sample_s_identity_work_does_not_grow_with_the_checks_configured(tmp_path: Path) -> None:
    one = _run(tmp_path / "one", 1)
    fifty = _run(tmp_path / "fifty", 50)
    # The routed check alike, whatever is configured beside it.
    assert one[1].counts() == fifty[1].counts()

    # And the whole store's, past setup: the same with 1 check or 50.
    def per_samples(
        run: tuple[list[IdentityCounting], IdentityCounting, list[tuple[int, int, int]]],
    ) -> tuple[int, ...]:
        others, routed, set_up = run
        after = [c.counts() for c in [*others, routed]]
        return tuple(sum(a[i] - b[i] for a, b in zip(after, set_up, strict=True)) for i in range(3))

    assert per_samples(one) == per_samples(fifty)


def test_a_routed_check_computes_its_definition_at_a_start_alone(tmp_path: Path) -> None:
    # Three times at most over the whole run, all at the start (for its version, to see that
    # it can be recorded, to record it), whatever the number of samples: a check's definition is fixed when it is built
    # (its name, matcher and parameters, and the release's evaluation
    # semantics), so its version never changes, and a sample that computed it
    # would hash the same bytes again.
    _, routed, _ = _run(tmp_path / "data", 50)
    assert routed.definitions <= 3


def test_a_sample_asks_no_protocol_whether_its_route_decides(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Which projections of a route are checks is known by identity: the store
    # holds its checks. An isinstance against a runtime-checkable Protocol
    # (DecidingProjection has eight members) looks up every member on every
    # call, so asking it per routed check per sample costs eight lookups each
    # time: 104 a sample routed to 13 checks. Counted, not timed: past the
    # series' definition, no sample asks any Protocol anything, in a batch
    # of many samples or in batches of one, and no check computes its
    # definition (its version) again.
    checks = [IdentityCounting(f"cpu{i}", CPU_A) for i in range(13)]
    meta = type(DecidingProjection)
    asked: list[str] = []

    def counting(cls: ABCMeta, instance: object) -> bool:
        asked.append(cls.__name__)
        return original(cls, instance)

    original = meta.__instancecheck__
    with open_disk_store(tmp_path / "data", projections=checks) as store:
        store.append(CPU_A, timestamp=0, value=VALUES[0])
        set_up = [c.definitions for c in checks]
        monkeypatch.setattr(meta, "__instancecheck__", counting)
        store.append_batch([(CPU_A, ts, value) for ts, value in enumerate(VALUES, start=1)])
        for ts, value in enumerate(VALUES, start=1 + len(VALUES)):
            store.append(CPU_A, timestamp=ts, value=value)
        during = list(asked)
        monkeypatch.undo()
    assert during == []
    assert [c.definitions for c in checks] == set_up


@pytest.mark.parametrize("configured", [1, 50])
def test_the_routed_series_decisions_do_not_depend_on_the_checks_configured(
    tmp_path: Path, configured: int
) -> None:
    _run(tmp_path / "data", configured)
    events = disk_events(tmp_path / "data")
    at = {e.lsn: e.event.sample.timestamp for e in events if holds(e, SampleAppended)}
    recorded = [
        (at[e.cause], e.event)
        for e in events
        if isinstance(e.event, SeriesPhaseChanged | AlertChanged) and e.cause is not None
    ]
    # By hand, from the transition table: no debounce, so each crossing of
    # 0.9 is one edge with a window of its sample alone, and the alert
    # (one group: no independent_by) follows the series' only FIRING.
    version = Check("cpu_a", CPU_A, threshold=0.9).version
    a, group = SeriesId(1), Labels(())
    ok, firing = SeriesPhase.OK, SeriesPhase.FIRING
    assert recorded == [
        (0, SeriesPhaseChanged("cpu_a", version, a, ok, firing, Window(0, 1))),
        (0, AlertChanged("cpu_a", version, group, a, Alert.State.OK, FIRING)),
        (2, SeriesPhaseChanged("cpu_a", version, a, firing, ok, Window(2, 1))),
        (2, AlertChanged("cpu_a", version, group, a, FIRING, Alert.State.OK)),
        (4, SeriesPhaseChanged("cpu_a", version, a, ok, firing, Window(4, 1))),
        (4, AlertChanged("cpu_a", version, group, a, Alert.State.OK, FIRING)),
    ]


class Told:
    """A plain projection that keeps every entry it is given."""

    def __init__(self) -> None:
        self.entries: list[Recorded] = []

    def apply(self, entry: Recorded) -> None:
        self.entries.append(entry)


class ToldObserver(Told):
    """The same, of an observer of every series."""

    def observes(self, labels: Labels) -> bool:  # noqa: ARG002 (an observer's shape)
        return True


class ToldCheck(Check):
    """A check that keeps every entry it is given."""

    def __init__(self, name: str) -> None:
        super().__init__(name, {"__name__": "cpu"}, 0.9)
        self.entries: list[Recorded] = []

    @override
    def apply(self, entry: Recorded[DomainEvent]) -> None:
        self.entries.append(entry)
        super().apply(entry)


def test_a_definition_reaches_plain_projections_and_no_check() -> None:
    # A definition says what a check is, not what a series did: a check that read one would
    # decide by which others there are. The fact comes from a second writer, then a start
    # replays it, and a projection added to the running store reads it from the log.
    from gregoreo.facts.domain.audit import CheckDefinedEntry
    from gregoreo.facts.domain.checks.definition import CheckDefined

    m = MemoryMedium()
    with open_memory_store(m) as store:
        store.append(CPU_A, timestamp=0, value=1.0)
    log = LogWriter(m)
    list(log.recover()[1])
    log.finish_recovery()
    fact = CheckDefined.of(UP, AT)
    recorded = append_reported(log, fact)
    log.close()
    assert m.content(segment_file(0))[-1] == (recorded.lsn - 29, 31, UP_BUNDLE)

    plain, observer, check = Told(), ToldObserver(), ToldCheck("cpu")
    later, later_observer, later_check = Told(), ToldObserver(), ToldCheck("later")
    with open_memory_store(m, [plain, observer, check]) as store:
        for projection in (later, later_observer, later_check):
            store.subscribe(projection)
        store.append(CPU_A, timestamp=1, value=1.0)
        # A start audits what the log holds and the audit lacks, then defines its own check.
        audited = [entry for entry in store.audit() if isinstance(entry, CheckDefinedEntry)]
        assert audited[0] == CheckDefinedEntry(recorded.lsn, fact)
        assert [entry.defined.check for entry in audited] == ["up", "cpu"]
        assert store.quarantined == ()
    for told in (plain, later):
        defined = [entry for entry in told.entries if isinstance(entry.event, CheckDefined)]
        assert defined[0] == recorded
        assert [(entry.lsn, entry.event) for entry in defined] == [
            (entry.lsn, entry.defined) for entry in audited
        ]
    for untold in (observer, check, later_observer, later_check):
        assert sum(isinstance(entry.event, SampleAppended) for entry in untold.entries) == 2
        assert not any(isinstance(entry.event, CheckDefined) for entry in untold.entries)


def test_a_removal_reaches_plain_projections_and_no_check() -> None:
    # As the definition it ends, and with the cause it names, which a projection may show.
    from gregoreo.facts.domain.checks.definition import CheckDefined, CheckRemoved

    m = MemoryMedium()
    with open_memory_store(m) as store:
        store.append(CPU_A, timestamp=0, value=1.0)
    log = LogWriter(m)
    list(log.recover()[1])
    log.finish_recovery()
    definition = append_reported(log, CheckDefined.of(UP, AT))
    fact = CheckRemoved(definition.event.check, definition.event.version, AT + 1)
    recorded = append_reported(log, fact, definition.lsn)
    log.close()
    assert recorded.context == (definition.lsn,)

    plain, observer, check = Told(), ToldObserver(), ToldCheck("cpu")
    later, later_observer, later_check = Told(), ToldObserver(), ToldCheck("later")
    with open_memory_store(m, [plain, observer, check]) as store:
        for projection in (later, later_observer, later_check):
            store.subscribe(projection)
        assert store.quarantined == ()
    for told in (plain, later):
        assert [e for e in told.entries if isinstance(e.event, CheckRemoved)] == [recorded]
    for untold in (observer, check, later_observer, later_check):
        assert sum(isinstance(entry.event, SampleAppended) for entry in untold.entries) == 1
        assert not any(isinstance(entry.event, CheckRemoved) for entry in untold.entries)


@pytest.mark.parametrize("kind", [ScrapersConfigApplied, ScrapingLeaderChanged])
def test_an_observer_subscribed_late_is_not_told_of_the_scrapers(kind: type[DomainEvent]) -> None:
    # Live no observer is told who sends the samples, so its warm-up passes it by as well.
    m = MemoryMedium()
    plain, observer, check = Told(), ToldObserver(), ToldCheck("cpu")
    later, later_observer, later_check = Told(), ToldObserver(), ToldCheck("later")
    with open_memory_store(m, [plain, observer, check], scrapers=ScrapersConfig()) as store:
        store.append({**CPU_A, "gregoreo_cluster": "eu", "__replica__": "a"}, 1, 1.0)
        for projection in (later, later_observer, later_check):
            store.subscribe(projection)
        assert store.quarantined == ()
    for told in (plain, later):
        assert sum(isinstance(entry.event, kind) for entry in told.entries) == 1
    for untold in (observer, check, later_observer, later_check):
        assert sum(isinstance(entry.event, SampleAppended) for entry in untold.entries) == 1
        assert not any(isinstance(entry.event, kind) for entry in untold.entries)


class ToldDecider(Told):
    """A check by its protocol alone, which names no series it wants: `observes` is absent,
    or None. It keeps every entry, and a real check decides for it."""

    def __init__(self, name: str, *, absent: bool) -> None:
        super().__init__()
        self._check = Check(name, {"__name__": "cpu"}, 0.9)
        self.name, self.version, self.identity = name, self._check.version, self._check.identity
        self.drain, self.decided = self._check.drain, self._check.decided
        self.scratchpad, self.alerts = self._check.scratchpad, self._check.alerts
        if not absent:
            self.observes = None

    @override
    def apply(self, entry: Recorded) -> None:
        super().apply(entry)
        self._check.apply(entry)


@pytest.mark.parametrize("absent", [True, False], ids=["absent", "None"])
def test_a_check_that_names_no_series_is_told_late_what_it_is_told_live(*, absent: bool) -> None:
    # It is no Observer, so what keeps the definitions and the recorded decisions from it is
    # that it decides. The rest it is told as any projection that is no Observer. What it
    # decides is recorded nowhere, as no fact defines it, so a real check stands beside it.
    from gregoreo.facts.domain.checks.definition import CheckDefined, CheckRemoved

    m = MemoryMedium()
    log = LogWriter(m)
    list(log.recover()[1])
    log.finish_recovery()
    definition = append_reported(log, CheckDefined.of(UP, AT))
    fact = CheckRemoved(definition.event.check, definition.event.version, AT + 1)
    append_reported(log, fact, definition.lsn)
    log.close()

    plain, check = Told(), ToldDecider("cpu", absent=absent)
    later, later_check = Told(), ToldDecider("later", absent=absent)
    assert isinstance(later_check, DecidingProjection)
    real = Check("real", {"__name__": "cpu"}, 0.9)
    with open_memory_store(m, [plain, check, real], scrapers=ScrapersConfig()) as store:
        store.append({**CPU_A, "gregoreo_cluster": "eu", "__replica__": "a"}, 1, 1.0)
        assert [name.check for name in report_all(store)] == ["up", "cpu", "real"]
        store.subscribe(later)
        store.subscribe(later_check)
        assert store.quarantined == ()
    untold = {CheckDefined, CheckRemoved, SeriesPhaseChanged, AlertChanged}
    for told in (plain, later):
        assert {type(entry.event) for entry in told.entries} >= untold
    assert not {type(entry.event) for entry in check.entries} & untold
    assert later_check.entries == check.entries
