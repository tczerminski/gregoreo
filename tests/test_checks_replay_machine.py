"""What the checks decide while they are defined, redefined and removed, against a plain model
(docs/adr/0026, docs/adr/0086).

A shard is started again and again with other checks: three names, four versions of each. In
between samples move the alerts of two hosts, some of what is owed is delivered, the log
rolls, is compacted and forgets, and the process is cut at a write of a start or of a batch.

The model is the rules in words, and shares nothing with the store. A check fires for a host
whose newest value is above its threshold. A check that comes knows the hosts that wrote from
the newest closed segment on, and says at its definition what is firing. A check that goes, by
its removal or by another definition of its name, is closed at that fact, and the closing takes
the place of all that it owed. After each step what is owed, what is open and what is in force
are the model's, and a restart is the live store: its files, its audit and its snapshot.
"""

import contextlib
from collections import Counter
from typing import Any, ClassVar, override

from hypothesis import event, settings
from hypothesis import strategies as st
from hypothesis.stateful import RuleBasedStateMachine, invariant, run_state_machine_as_test

from gregoreo.facts.domain import Labels, SampleAppended
from gregoreo.facts.domain.checks import Alert, Check, canonical
from gregoreo.facts.domain.checks.definition import CheckDefined, CheckRemoved
from gregoreo.facts.domain.delivery import NotificationName, ReportedDelivery
from gregoreo.facts.infrastructure.medium import MemoryMedium, SimulatedCrash
from gregoreo.ingest.application import TimeSeriesStore
from gregoreo.ingest.application.config import Retention
from gregoreo.verify import verify_log
from tests import restart_tools
from tests.definitions_kept import Fact, Kept
from tests.drawn_types import initialize, rule
from tests.hypothesis_profiles import examples
from tests.medium_tools import files
from tests.stores import compact_inline, copied, open_test_store
from tests.test_retention import Clock

CPU = {"__name__": "cpu"}
# In the order of the names. By identity `a-b` would come before `a`: "-" is below "@".
NAMES = ["a", "a-b", "b"]
THRESHOLDS = [0.2, 0.4, 0.6, 0.8]
VALUES = [0.1, 0.3, 0.5, 0.7, 0.9]
TTL = 1_000
START = 1_000_000

type Config = dict[str, float]  # name -> threshold
_CONFIGS = st.dictionaries(st.sampled_from(NAMES), st.sampled_from(THRESHOLDS))
_MOVES = st.dictionaries(st.sampled_from("xy"), st.sampled_from(VALUES), min_size=1)

REACHED = {
    *(
        f"a check {how}, {alerts}"
        for how in ("defined", "redefined", "removed")
        for alerts in ("an alert open", "none open")
    ),
    "a start of two facts that decide",
    "a start cut after a fact",
    "a batch cut with its record whole",
    "a batch cut before it",
    "a roll",
    "a compaction",
    "a check in force whose definition is no longer in the log",
    "a host that a check that comes does not know",
    "a closing in the place of what was owed",
}


def _check(name: str, threshold: float) -> Check:
    return Check(name, CPU, threshold, independent_by=["host"])


def _group(host: str) -> Labels:
    return Labels.of({"host": host})


def _order(name: NotificationName) -> tuple[Any, ...]:
    """The LSN, closings first, then the check as `name@version`, then the group."""
    group = () if name.group is None else name.group.pairs
    return (name.lsn, name.group is not None, f"{name.check}@{name.version}", group)


class ChecksComeAndGo(RuleBasedStateMachine):
    # Over the examples of a run, for the test of the reach below.
    reached: ClassVar[Counter[str]] = Counter()

    def __init__(self) -> None:
        super().__init__()
        self.medium, self.clock = MemoryMedium(), Clock(START)
        self.store: TimeSeriesStore | None = None
        # The model: the newest value of each host and its LSN, the threshold and the LSN of
        # each definition in force, the alerts open, what is owed, the last fact read.
        self.values: dict[str, tuple[float, int]] = {}
        self.in_force: dict[str, tuple[float, int]] = {}
        self.open: set[tuple[str, str]] = set()
        self.owed: list[NotificationName] = []
        self.read_to = -1

    def _reach(self, what: str) -> None:
        ChecksComeAndGo.reached[what] += 1
        event(what)

    def _opened(self, medium: MemoryMedium, config: Config) -> TimeSeriesStore:
        # Handed over in another order than the names have.
        checks = [_check(name, config[name]) for name in sorted(config, reverse=True)]
        retention = Retention(TTL)
        return open_test_store(
            medium, checks, None, self.clock, segment_size=200, retention=retention
        )

    def _live(self) -> TimeSeriesStore:
        assert self.store is not None
        return self.store

    # --- the model -----------------------------------------------------------------------

    def _expected(self, config: Config) -> list[tuple[Any, tuple[int, ...]]]:
        """The facts a start with these checks writes, each with the LSNs it cites."""
        now = self.clock.now
        gone = [
            (CheckRemoved(name, _check(name, threshold).version, now), (lsn,))
            for name, (threshold, lsn) in sorted(self.in_force.items())
            if name not in config
        ]
        came = [
            (CheckDefined.of(canonical(_check(name, threshold)), now), ())
            for name, threshold in sorted(config.items())
            if name not in self.in_force or self.in_force[name][0] != threshold
        ]
        return [*gone, *came]

    def _decide(self, name: str, host: str, lsn: int) -> None:
        threshold, _ = self.in_force[name]
        above = self.values[host][0] > threshold
        if above != ((name, host) in self.open):
            (self.open.add if above else self.open.discard)((name, host))
            version = _check(name, threshold).version
            self.owed.append(NotificationName(name, version, _group(host), lsn))

    def _apply(self, fact: Fact, config: Config, hot: int) -> None:
        name = fact.event.check
        before = self.in_force.pop(name, None)
        had = {alert for alert in self.open if alert[0] == name}
        if before is not None:
            version = _check(name, before[0]).version
            left = [n for n in self.owed if (n.check, n.version) != (name, version)]
            if len(left) < len(self.owed):
                self._reach("a closing in the place of what was owed")
            self.owed = [*left, NotificationName(name, version, None, fact.lsn)]
            self.open -= had
        if isinstance(fact.event, CheckDefined):
            self.in_force[name] = (config[name], fact.lsn)
            for host, (_, lsn) in self.values.items():
                if lsn >= hot:
                    self._decide(name, host, fact.lsn)
                else:
                    self._reach("a host that a check that comes does not know")
            how = "defined" if before is None else "redefined"
            had = had or {alert for alert in self.open if alert[0] == name}
        else:
            how = "removed"
        self._reach(f"a check {how}, {'an alert open' if had else 'none open'}")

    def _take_in(self, config: Config, *, cut: bool = False) -> None:
        """The facts of a start with these checks, held to what it was to write: all of it, or
        a beginning if it was cut."""
        expected = self._expected(config)
        kept = Kept.of(self.medium)
        facts = [fact for fact in kept.facts if fact.lsn > self.read_to]
        written = [(fact.event, fact.context) for fact in facts]
        assert written == (expected[: len(facts)] if cut else expected)
        if cut and facts:
            self._reach("a start cut after a fact")
        # A start never rolls, so these are the segments it warmed the checks up from.
        hot = kept.heads[-2:][0]
        for fact in facts:
            self._apply(fact, config, hot)
            self.read_to = fact.lsn
        at = {fact.lsn for fact in facts} & {name.lsn for name in self.owed}
        if len(at) > 1:
            self._reach("a start of two facts that decide")

    def _moved(self, moves: dict[str, float], lsns: list[int]) -> None:
        for (host, value), lsn in zip(moves.items(), lsns, strict=True):
            self.values[host] = value, lsn
            for name in self.in_force:
                self._decide(name, host, lsn)

    # --- the steps -----------------------------------------------------------------------

    def _start(self, config: Config) -> None:
        self.store = self._opened(self.medium, config)
        self._take_in(config)

    def _config(self) -> Config:
        return {name: threshold for name, (threshold, _) in self.in_force.items()}

    def _stop(self) -> None:
        self._live().close()
        self.medium = self.medium.crash()

    def _batch(self, moves: dict[str, float]) -> list[tuple[dict[str, str], int, float]]:
        self.clock.now += 1
        return [({**CPU, "host": host}, self.clock.now, value) for host, value in moves.items()]

    @initialize(config=_CONFIGS, moves=_MOVES)
    def first(self, config: Config, moves: dict[str, float]) -> None:
        self._start(config)
        self.append(moves)

    @rule(moves=_MOVES)
    def append(self, moves: dict[str, float]) -> None:
        heads = len(self.medium.names())
        lsns = [lsn for lsn in self._live().append_batch(self._batch(moves)).lsns if lsn]
        self._moved(moves, lsns)
        if len(self.medium.names()) > heads:
            self._reach("a roll")

    @rule(host=st.sampled_from("xy"), values=st.lists(st.sampled_from(VALUES), min_size=4))
    def one_host_alone(self, host: str, values: list[float]) -> None:
        # Long enough that the log rolls twice, and the other host is older than the hot tail.
        for value in values[:6]:
            self.append({host: value})

    @rule(moves=_MOVES, write=st.integers(1, 6), torn=st.booleans())
    def crash_in_a_batch(self, moves: dict[str, float], write: int, *, torn: bool) -> None:
        """The process is cut at a write of the batch, or of the roll after it."""
        batch = self._batch(moves)
        self.medium.fail_after(write, torn=torn)
        with contextlib.suppress(SimulatedCrash):
            self._live().append_batch(batch)
            self._live().roll_and_retain()
        self._stop()
        lsns = [
            entry.lsn
            for entry in Kept.of(self.medium).events
            if isinstance(entry.event, SampleAppended)
            and entry.event.sample.timestamp == self.clock.now
        ]
        if lsns:
            self._moved(moves, lsns)
        self._reach(f"a batch cut {'with its record whole' if lsns else 'before it'}")
        self._start(self._config())

    @rule(picks=st.lists(st.integers(0, 7), min_size=1, max_size=4))
    def deliver(self, picks: list[int]) -> None:
        told = [self.owed[pick % len(self.owed)] for pick in picks] if self.owed else []
        told = list(dict.fromkeys(told))
        reports = [ReportedDelivery(name, self.clock.now, ()) for name in told]
        assert self._live().report_delivered(reports) == []
        self.owed = [name for name in self.owed if name not in told]

    @rule(config=_CONFIGS)
    def restart(self, config: Config) -> None:
        self._stop()
        self.clock.now += 1
        self._start(config)

    @rule(config=_CONFIGS, then=_CONFIGS, same=st.booleans(), write=st.integers(1, 9))
    def crash_in_a_start(self, config: Config, then: Config, write: int, *, same: bool) -> None:
        """A start is cut at a write, and the next has the same checks or others."""
        self._stop()
        self.clock.now += 1
        self.medium.fail_after(write, torn=write % 2 == 0)
        with contextlib.suppress(SimulatedCrash):
            self._opened(self.medium, config).close()
        self.medium = self.medium.crash()
        self._take_in(config, cut=True)
        self.clock.now += 1
        self._start(config if same else then)

    @rule()
    def compact(self) -> None:
        if compact_inline(self._live()) is not None:
            self._reach("a compaction")

    @rule()
    def forget(self) -> None:
        """Every closed segment but the newest goes past the TTL. The hosts go on: each says
        its value again, so no series is dropped and no alert moves."""
        self.clock.now += TTL
        self.append({host: value for host, (value, _) in self.values.items()})
        self._live().roll_and_retain()

    # --- what holds after each -----------------------------------------------------------

    @invariant()
    def the_store_is_the_model_and_a_restart_is_the_store(self) -> None:
        if self.store is None:
            return  # nothing started yet
        self.owed.sort(key=_order)
        live = restart_tools.snapshot_now(self.store)
        self._agrees(self.store)
        kept = Kept.of(self.medium)
        assert kept.in_force == kept.in_force_by_audit == live.definitions
        if any(lsn < kept.first.lsn for _, lsn in self.in_force.values()):
            self._reach("a check in force whose definition is no longer in the log")
        again = copied(self.medium)
        before = files(again)
        with self._opened(again, self._config()) as restarted:
            self._agrees(restarted)
            assert restart_tools.snapshot_now(restarted) == live
        assert files(again) == before  # the audit is one of them

    def _agrees(self, store: TimeSeriesStore) -> None:
        assert [NotificationName.of(one) for one in store.owed] == self.owed
        snapshot = restart_tools.snapshot_now(store)
        identities = {
            _check(name, threshold).identity: name for name, (threshold, _) in self.in_force.items()
        }
        assert {
            (identities[identity], dict(group.pairs)["host"])
            for identity, group, _, state in snapshot.open_alerts.decided
            if state is Alert.State.FIRING
        } == self.open
        assert list(snapshot.definitions) == sorted(self.in_force)
        assert {
            name: (entry.event.identity, entry.lsn) for name, entry in snapshot.definitions.items()
        } == {
            name: (_check(name, threshold).identity, lsn)
            for name, (threshold, lsn) in self.in_force.items()
        }

    @override
    def teardown(self) -> None:
        if self.store is not None:
            self.store.close()
            verify_log(self.medium, None)


ChecksComeAndGo.TestCase.settings = settings(
    max_examples=examples(40), stateful_step_count=20, deadline=None
)
TestChecksComeAndGo = ChecksComeAndGo.TestCase


def test_the_machine_reaches_what_it_is_for() -> None:
    # The same examples at each run, so the reach is a fact about the rules above.
    ChecksComeAndGo.reached.clear()
    fixed = settings(
        max_examples=40, stateful_step_count=20, deadline=None, derandomize=True, database=None
    )
    run_state_machine_as_test(ChecksComeAndGo, settings=fixed)
    assert ChecksComeAndGo.reached.keys() == REACHED
