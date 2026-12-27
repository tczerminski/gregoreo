"""A live store and a restart of it owe the same at every step, and what a model says.

The history is a store's own: samples that move the alerts of a few hosts, reports of what
was delivered and of what failed, turns of a receiver that takes some and then fails,
restarts that add, change and remove checks, all over a log that rolls every few batches. So
a restart begins at a snapshot, at a Delivered, or between the two.

The model is the rules in words, and shares nothing with the store. A check fires for a host
whose newest value is above its threshold; a check that comes with a config knows the hosts
that wrote from the newest closed segment on. A closing supersedes all its check decided before
it. A delivery of what is owed is a fact; it closes the problem of delivery, if one is open.
A failure of what is owed opens it, if none is. A turn hands on what is owed, in order, and
stops at the first failure. From these the model knows the names owed, the alerts open and
every delivery fact of the log; after each step it is held to the live store, and to two
restarts from a copy of its log, one that begins at the newest snapshot and one that reads
the whole log.
"""

from collections import Counter
from typing import Any, ClassVar, override

from hypothesis import event, settings
from hypothesis import strategies as st
from hypothesis.stateful import RuleBasedStateMachine, invariant, run_state_machine_as_test

from gregoreo.facts.domain import (
    CheckDefined,
    CheckRemoved,
    Delivered,
    DeliveryFailed,
    DeliveryRestored,
    ErrorValue,
    Labels,
    Receipt,
)
from gregoreo.facts.domain.checks import Alert, Check
from gregoreo.facts.domain.delivery import NotificationName, ReportedDelivery, ReportedFailure
from gregoreo.facts.domain.owed import Owed
from gregoreo.facts.infrastructure.medium import MemoryMedium
from gregoreo.ingest.application import TimeSeriesStore
from gregoreo.ingest.infrastructure.log_writer import LogWriter
from tests import restart_tools
from tests.delivering import delivering
from tests.drawn_types import rule
from tests.hypothesis_profiles import examples
from tests.stores import copied, locked_reader, log_of, memory_events, with_log
from tests.test_reported_deliveries import Taking, not_owed, refusals

OK, FIRING = Alert.State.OK, Alert.State.FIRING
CPU = {"__name__": "cpu"}
# Name and threshold. Two versions of one check, and another that fires beside the first.
CHECKS = {"high": ("cpu", 0.9), "low": ("cpu", 0.5), "also": ("also", 0.7)}
CONFIGS = [("high", "also"), ("low", "also"), ("high",), ()]
VALUES = [0.1, 0.6, 1.0]
ALICE = Receipt("alice", "slack", "#oncall")
_PICKS = st.lists(st.integers(0, 7), min_size=1, max_size=4)

RARE = {
    "a roll",
    "a restart past a roll",
    "delivered: all that is owed",
    "delivered: not the oldest",
    "delivered: part of one LSN",
    "delivered: a closing",
    "delivered: nothing that is owed",
    "delivered: a name twice",
    "failed: opens the problem",
    "failed: in an outage",
    "failed: nothing that is owed",
    "turn: some, then a failure",
    "turn: some, then a failure, in an outage",
    "turn: all, in an outage",
    "start: a closing supersedes what failed",
}


def _check(key: str) -> Check:
    name, threshold = CHECKS[key]
    return Check(name, CPU, threshold, independent_by=["host"])


def _order(name: NotificationName) -> tuple[Any, ...]:
    """The LSN, closings first, then the check as `name@version`, then the group."""
    group = () if name.group is None else name.group.pairs
    return (name.lsn, name.group is not None, f"{name.check}@{name.version}", group)


class LiveAndRestarted(RuleBasedStateMachine):
    # Over the examples of a run, for the test of the reach below.
    reached: ClassVar[Counter[str]] = Counter()

    def __init__(self) -> None:
        super().__init__()
        self.time = 0
        self.medium, self.receiver = MemoryMedium(), Taking()
        # The model: the newest value of each host, the checks configured, the alerts
        # firing, what is owed, what was owed once, the problem, the log's delivery facts.
        self.values: dict[str, tuple[float, int]] = {}
        self.config: tuple[str, ...] = CONFIGS[0]
        self.open: set[tuple[str, str]] = set()
        self.owed: list[NotificationName] = []
        self.gone: list[NotificationName] = []
        self.failing: NotificationName | None = None
        self.facts: list[tuple[Any, ...]] = []
        self.store = self._opened(self.medium, self.receiver)

    def _reach(self, what: str) -> None:
        LiveAndRestarted.reached[what] += 1
        event(what)

    def _opened(
        self, medium: MemoryMedium, receiver: Taking | None, *, full_read: bool = True
    ) -> TimeSeriesStore:
        log = LogWriter(medium, 512, new_reader=locked_reader(full_read=full_read))
        checks = [_check(key) for key in self.config]
        return with_log(
            delivering(TimeSeriesStore(log, checks, lambda: 7), receiver, lambda: 7), log, medium
        )

    # --- the model -----------------------------------------------------------------------

    def _decide(self, key: str, host: str, lsn: int) -> None:
        name, threshold = CHECKS[key]
        above = self.values[host][0] > threshold
        if above != ((key, host) in self.open):
            (self.open.add if above else self.open.discard)((key, host))
            group = Labels.of({"host": host})
            self.owed.append(NotificationName(name, _check(key).version, group, lsn))

    def _deliver(self, told: list[NotificationName]) -> None:
        """The facts of a report in which `told` were owed."""
        if told:
            self.owed = [name for name in self.owed if name not in told]
            self.gone += told
            self.facts.append(("delivered", tuple(told)))
            self._restore()

    def _restore(self) -> None:
        if self.failing is not None:
            self.failing = None
            self.facts.append(("restored",))

    def _fail(self, name: NotificationName) -> None:
        if self.failing is None:
            self.failing = name
            self.facts.append(("failed", name))

    def _turn(self, takes: int) -> None:
        """A turn of a receiver that takes `takes` and then fails."""
        self.owed.sort(key=_order)
        outage = self.failing is not None
        told, left = self.owed[:takes], self.owed[takes:]
        if told and left:
            self._reach(f"turn: some, then a failure{', in an outage' if outage else ''}")
        elif told and outage:
            self._reach("turn: all, in an outage")
        self._deliver(told)
        if left:
            self._fail(left[0])
        else:
            self._restore()

    # --- the steps -----------------------------------------------------------------------

    @rule(
        moved=st.dictionaries(
            st.sampled_from("abc"), st.sampled_from(VALUES), min_size=1, max_size=3
        ),
        takes=st.sampled_from([0, 0, 0, 1, 2, 9]),
    )
    def append(self, moved: dict[str, float], takes: int) -> None:
        self.time += 1
        self.receiver.left = takes
        segments = len(log_of(self.store).segments())
        batch = [({**CPU, "host": host}, self.time, value) for host, value in moved.items()]
        lsns = self.store.append_batch(batch).lsns
        for (host, value), lsn in zip(moved.items(), lsns, strict=True):
            assert lsn is not None
            self.values[host] = value, lsn
            for key in self.config:
                self._decide(key, host, lsn)
        self._turn(takes)
        if len(log_of(self.store).segments()) > segments:
            self._reach("a roll")

    @rule(takes=st.sampled_from([0, 1, 2, 9]))
    def deliver(self, takes: int) -> None:
        self.receiver.left = takes
        self.store.roll_and_retain()
        self._turn(takes)

    def _named(self, picks: list[int]) -> tuple[list[NotificationName], list[NotificationName]]:
        """The names `picks` stands for, most of them owed; and those that are, once each."""
        known = [*self.owed, *self.gone[-2:]]
        named = [known[pick % len(known)] for pick in picks] if known else []
        owed = [name for name in dict.fromkeys(named) if name in self.owed]
        return named, owed

    def _refused(self, named: list[NotificationName], *, once: bool) -> list[int]:
        """The places in `named` of what is not owed; `once`: nor of a name met before."""
        return [
            at
            for at, name in enumerate(named)
            if name not in self.owed or (once and name in named[:at])
        ]

    @rule(picks=_PICKS, receipts=st.sampled_from([(), (ALICE,)]))
    def report_delivered(self, picks: list[int], receipts: tuple[Receipt, ...]) -> None:
        named, owed = self._named(picks)
        reports = [ReportedDelivery(name, self.time, receipts) for name in named]
        refused = refusals(self.store.report_delivered(reports))
        assert refused == not_owed(*self._refused(named, once=True))
        if named and not owed:
            self._reach("delivered: nothing that is owed")
        if len(set(named)) < len(named) and owed:
            self._reach("delivered: a name twice")
        if owed:
            left = [name for name in self.owed if name not in owed]
            if not left:
                self._reach("delivered: all that is owed")
            elif min(left, key=_order).lsn < owed[0].lsn:
                self._reach("delivered: not the oldest")
            if {name.lsn for name in left} & {name.lsn for name in owed}:
                self._reach("delivered: part of one LSN")
            if any(name.group is None for name in owed):
                self._reach("delivered: a closing")
        self._deliver(owed)

    @rule(picks=_PICKS, recovers=st.booleans())
    def report_delivery_failed(self, picks: list[int], *, recovers: bool) -> None:
        # Nearly always the receiver of a step before opened the problem. So half the time
        # one delivery closes it first, when that leaves something owed.
        if recovers and self.failing is not None and len(self.owed) > 1:
            closes = ReportedDelivery(self.owed[0], self.time, ())
            assert self.store.report_delivered([closes]) == []
            self._deliver(self.owed[:1])
        named, owed = self._named(picks)
        error = ErrorValue("OSError", "unreachable")
        reports = [ReportedFailure(name, self.time, error) for name in named]
        refused = refusals(self.store.report_delivery_failed(reports))
        assert refused == not_owed(*self._refused(named, once=False))
        if named and not owed:
            self._reach("failed: nothing that is owed")
        if owed:
            in_outage = self.failing is not None
            self._reach(f"failed: {'in an outage' if in_outage else 'opens the problem'}")
            self._fail(owed[0])

    @rule(config=st.sampled_from(CONFIGS), takes=st.sampled_from([0, 0, 1, 9]))
    def restart(self, config: tuple[str, ...], takes: int) -> None:
        if len(log_of(self.store).segments()) > 1:
            self._reach("a restart past a roll")
        self.store.close()
        self.medium = self.medium.crash()
        starts = sorted(int(n[4:24]) for n in self.medium.names() if n.startswith("wal/"))
        before, self.config = self.config, config
        self.receiver = Taking(takes)
        self.store = self._opened(self.medium, self.receiver)
        if set(before) != set(config):
            self._apply_config(before, config, starts[-2:][0])
        self._turn(takes)

    def _apply_config(self, before: tuple[str, ...], config: tuple[str, ...], hot: int) -> None:
        # The fact that ended a check, or defined it, is the newest of its name.
        at = {
            r.event.check: r.lsn
            for r in self._log()
            if isinstance(r.event, CheckDefined | CheckRemoved)
        }
        for key in set(before) - set(config):
            check = _check(key)
            of_it = [n for n in self.owed if (n.check, n.version) == (check.name, check.version)]
            if self.failing in of_it:
                self._reach("start: a closing supersedes what failed")
            self.owed = [name for name in self.owed if name not in of_it]
            self.gone += of_it
            self.owed.append(NotificationName(check.name, check.version, None, at[check.name]))
            self.open = {(k, host) for k, host in self.open if k != key}
        for key in set(config) - set(before):
            for host, (_, lsn) in self.values.items():
                if lsn >= hot:
                    self._decide(key, host, at[CHECKS[key][0]])

    # --- what holds after each -----------------------------------------------------------

    def _log(self) -> list[Any]:
        return memory_events(copied(self.medium))

    def _open_alerts(self, store: TimeSeriesStore) -> set[tuple[str, str]]:
        """The alerts `store` knows to be open, as the model names them."""
        keys = {_check(key).identity: key for key in CHECKS}
        return {
            (keys[identity], dict(group.pairs)["host"])
            for identity, group, _, state in restart_tools.snapshot_now(store).open_alerts.decided
            if state is FIRING
        }

    @invariant()
    def live_and_restarted_owe_what_the_model_does(self) -> None:
        self.owed.sort(key=_order)
        found: list[tuple[Any, ...]] = []
        for recorded in self._log():
            match recorded.event:
                case Delivered(deliveries):
                    found.append(("delivered", tuple(one.name for one in deliveries)))
                case DeliveryFailed() as fact:
                    name = NotificationName(fact.check, fact.version, fact.group, fact.lsn)
                    found.append(("failed", name))
                case DeliveryRestored():
                    found.append(("restored",))
                case _:
                    pass
        assert found == self.facts
        self._agrees(self.store)
        problems = [p.kind for p in self.store.problems()]
        assert problems == ["delivery_failed"] * (self.failing is not None)
        alerts = restart_tools.snapshot_now(self.store).open_alerts
        for full_read in (False, True):
            with self._opened(copied(self.medium), None, full_read=full_read) as restarted:
                self._agrees(restarted)
                assert restart_tools.snapshot_now(restarted).open_alerts == alerts
                # Nobody reports to it: the problem is the live one, open or closed.
                assert restarted.problems() == self.store.problems()

    def _agrees(self, store: TimeSeriesStore) -> None:
        assert [NotificationName.of(notification) for notification in store.owed] == self.owed
        oldest = min((name.lsn for name in self.owed), default=0)
        assert store.status_view().owed == Owed.Summary(len(self.owed), oldest)
        assert self._open_alerts(store) == self.open

    @override
    def teardown(self) -> None:
        self.store.close()


LiveAndRestarted.TestCase.settings = settings(
    max_examples=examples(100), stateful_step_count=30, deadline=None
)
test_live_and_restarted_owe_the_same = LiveAndRestarted.TestCase


def test_the_machine_reaches_what_it_is_for() -> None:
    # The same examples at each run, so the reach is a fact about the rules above.
    LiveAndRestarted.reached.clear()
    fixed = settings(
        max_examples=200, stateful_step_count=30, deadline=None, derandomize=True, database=None
    )
    run_state_machine_as_test(LiveAndRestarted, settings=fixed)
    assert LiveAndRestarted.reached.keys() == RARE
