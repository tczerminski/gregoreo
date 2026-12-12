import pytest

from gregoreo.domain import (
    CheckQuarantined,
    DeliveryFailing,
    DeliveryRestored,
    ErrorValue,
    Labels,
    SampleAppended,
    SeriesDefined,
)
from gregoreo.domain.checks import CheckState, ThresholdCheck
from tests.stores import open_disk_store

FIRING = CheckState.FIRING
CPU_A = {"__name__": "cpu", "host": "a"}
CPU_B = {"__name__": "cpu", "host": "b"}
MEM = {"__name__": "mem", "host": "a"}


@pytest.fixture
def path(tmp_path):
    return tmp_path / "data"


class Counting:
    """Counts the events it is given, by type and series. Observer if given a name."""

    def __init__(self, name: str | None = None) -> None:
        if name is not None:
            self.observes = lambda labels: dict(labels.pairs)["__name__"] == name
        self.definitions = 0
        self.samples: list[int] = []

    def apply(self, entry) -> None:
        match entry.event:
            case SeriesDefined():
                self.definitions += 1
            case SampleAppended(series_id, _):
                self.samples.append(series_id)


class CountingCheck(ThresholdCheck):
    def __init__(self, name: str, matcher) -> None:
        super().__init__(name, matcher, threshold=0.9)
        self.samples = 0

    def apply(self, entry) -> None:
        if isinstance(entry.event, SampleAppended):
            self.samples += 1
        super().apply(entry)


def write(store) -> None:
    for ts in range(3):
        store.append(CPU_A, timestamp=ts, value=1.0)
        store.append(CPU_B, timestamp=ts, value=0.1)
        store.append(MEM, timestamp=ts, value=1.0)


def test_a_check_only_gets_samples_of_series_it_tracks(path):
    host_a = CountingCheck("host_a", {"host": "a"})
    cpu_b = CountingCheck("cpu_b", CPU_B)
    with open_disk_store(path, projections=[host_a, cpu_b]) as store:
        write(store)
    assert host_a.samples == 6  # cpu{a} and mem{a}
    assert cpu_b.samples == 3


def test_definitions_reach_every_projection_and_plain_ones_get_every_sample(path):
    plain, cpu_only = Counting(), Counting("cpu")
    with open_disk_store(path, projections=[plain, cpu_only]) as store:
        write(store)
    assert plain.definitions == cpu_only.definitions == 3
    assert len(plain.samples) == 9
    assert len(cpu_only.samples) == 6


class Unrouted:
    """Hides a check behind a plain projection: no observes, so every sample reaches it."""

    def __init__(self, check) -> None:
        self.check = check

    def apply(self, entry) -> None:
        self.check.apply(entry)


def test_routing_changes_no_decision(path):
    def checks():
        return [ThresholdCheck("cpu", {"__name__": "cpu"}, 0.9), ThresholdCheck("all", {}, 0.9)]

    routed, unrouted = checks(), checks()
    with open_disk_store(path, projections=routed) as store:
        write(store)
    with open_disk_store(path.with_name("other.bin"), projections=map(Unrouted, unrouted)) as store:
        write(store)
    assert [c.states() for c in routed] == [c.states() for c in unrouted]
    assert routed[0].states() and len(routed[1].states()) == 3


def test_routes_are_rebuilt_on_restart(path):
    with open_disk_store(path) as store:
        store.append(CPU_A, timestamp=0, value=0.1)
        store.append(MEM, timestamp=0, value=0.1)
    check = CountingCheck("cpu", {"__name__": "cpu"})
    with open_disk_store(path, projections=[check]) as store:
        store.append(CPU_A, timestamp=1, value=1.0)
        store.append(MEM, timestamp=1, value=1.0)
    assert check.samples == 2  # one replayed, one live; never mem
    assert check.state(1).state is FIRING


def test_a_subscribed_check_is_routed_for_old_and_new_series(path):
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
    assert {sid for sid, s in check.states().items() if s.state is FIRING} == {1, 3}


class BrokenSelects(Counting):
    def __init__(self) -> None:
        super().__init__()
        self.observes = self._observes

    def _observes(self, labels) -> bool:
        if dict(labels.pairs)["__name__"] == "mem":
            raise KeyError("bug in observes")
        return True


def test_observes_raising_quarantines_at_the_definition_live_and_on_replay(path):
    healthy = Counting()
    with open_disk_store(path, projections=[BrokenSelects(), healthy]) as store:
        cpu_lsn = store.append(CPU_A, timestamp=0, value=1.0)
        mem_lsn = store.append(MEM, timestamp=0, value=1.0)
        store.append(CPU_A, timestamp=1, value=1.0)
        [quarantine] = store.quarantined
    assert cpu_lsn < quarantine.lsn < mem_lsn  # at mem's definition, before its sample
    assert len(healthy.samples) == 3

    broken = BrokenSelects()
    with open_disk_store(path, projections=[broken]) as store:
        assert [q.lsn for q in store.quarantined] == [quarantine.lsn]
    assert broken.samples == [1]  # the cpu sample before mem was defined


class CountingDrains(ThresholdCheck):
    def __init__(self, name: str, matcher) -> None:
        super().__init__(name, matcher, threshold=0.9)
        self.drains = 0

    def drain(self):
        self.drains += 1
        return super().drain()


def test_only_checks_that_got_an_event_are_drained(path):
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
        self.facts: list = []

    def apply(self, entry) -> None:
        if isinstance(entry.event, CheckQuarantined | DeliveryFailing | DeliveryRestored):
            self.facts.append(entry.event)


class FactsCheck(CountingCheck):
    def __init__(self, name: str, matcher) -> None:
        super().__init__(name, matcher)
        self.facts: list = []

    def apply(self, entry) -> None:
        if isinstance(entry.event, CheckQuarantined | DeliveryFailing | DeliveryRestored):
            self.facts.append(entry.event)
        super().apply(entry)


# The quarantine after another record: a fact is refused unless its failed
# LSN (0) is below its own.
PROBLEMS = [
    DeliveryFailing("cpu", "1", Labels(()), 0, ErrorValue("OSError", "down"), 2),
    CheckQuarantined("cpu@1", 0, None, ErrorValue("KeyError", "'x'"), 1),
    DeliveryRestored(3),
]


def test_problem_facts_reach_plain_projections_only(path):
    # As a Delivered: about the store, not about series, so never to an
    # Observer, and so never to a check (checks are Observers).
    with open_disk_store(path) as store:
        store.append(CPU_A, timestamp=0, value=1.0)
        for fact in PROBLEMS:
            store._log.append(fact)
    plain, observer, check = Facts(), Facts("cpu"), FactsCheck("cpu", {"__name__": "cpu"})
    with open_disk_store(path, projections=[plain, observer, check]) as store:  # replay
        assert plain.facts == PROBLEMS
        assert observer.facts == check.facts == []
        assert check.samples == 1  # it was fed: just not the facts
        late_plain, late_observer = Facts(), Facts("cpu")
        store.subscribe(late_plain)  # warm-up
        store.subscribe(late_observer)
        assert late_plain.facts == PROBLEMS
        assert late_observer.facts == []
        assert store.quarantined == ()


class UnobservingCheck(FactsCheck):
    """A check that isn't an Observer: no observes, so routing gives it everything.

    No check is like this today; it pins that "never to a check" doesn't rest
    on every check being an Observer. It ignores definitions and samples, so
    the missing `observes` is never called.
    """

    observes = None

    def apply(self, entry) -> None:
        if isinstance(entry.event, CheckQuarantined | DeliveryFailing | DeliveryRestored):
            self.facts.append(entry.event)


def test_problem_facts_reach_no_check_even_one_that_is_no_observer(path):
    with open_disk_store(path) as store:
        for fact in PROBLEMS:
            store._log.append(fact)
    configured = UnobservingCheck("configured", {})
    with open_disk_store(path, projections=[configured]) as store:  # replay
        subscribed = UnobservingCheck("subscribed", {})
        store.subscribe(subscribed)  # warm-up
        assert configured.facts == subscribed.facts == []
        assert store.quarantined == ()
