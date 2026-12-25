"""What a receiver holds, at every step of a store's life, against what the audit says.

The receiver keeps every notification it took, across the store's restarts, as a pager does.
The history is a store's own: samples that move the alerts of a few hosts, a value a check
raises on (a quarantine), hosts that go silent past the TTL (a drop closes their alerts), a
receiver that takes some and then fails, configs that add, change and remove checks, and a
crash while a notification is on its way: told, and not recorded.

After each step, with the audit read back from the files:

- owed is what was decided, but for what the receiver took and what a closing or a quarantine
  superseded: nothing is lost, and nothing told is owed again;
- the receiver took only what the audit decided, and nothing twice but what was on its way
  at a crash, once more for each;
- what it was told of one alert came in the order it was decided;
- with nothing owed, the alerts open at the receiver are those the audit has open.

A process of gregoreo's own writes no `Delivered` yet, so what is told, recorded, superseded
and carried over a restart stands on the library here. That the audit owes what the store
does, with reports in any order, is tests/test_owed_in_the_audit_machine.py's.
"""

from collections import Counter
from collections.abc import Callable, Iterable, Sequence
from dataclasses import replace
from typing import ClassVar, override

from hypothesis import currently_in_test_context, event, settings
from hypothesis import strategies as st
from hypothesis.stateful import RuleBasedStateMachine, invariant, run_state_machine_as_test

from gregoreo.facts.domain.audit import (
    AuditEntry,
    CheckQuarantinedEntry,
    CheckRemovedEntry,
    DeliveredEntry,
    TransitionEntry,
    TTLDropEntry,
)
from gregoreo.facts.domain.checks import Notification
from gregoreo.facts.domain.checks.base import Alert, AlertTransition
from gregoreo.facts.domain.delivery import NotificationName, Receipt
from gregoreo.facts.infrastructure.medium import MemoryMedium
from gregoreo.ingest.application import TimeSeriesStore
from gregoreo.ingest.application.config import Retention
from gregoreo.ingest.application.delivery import Notifier, NotifierUnavailable
from tests.audit_entries import name_of
from tests.drawn_types import rule
from tests.hypothesis_profiles import examples
from tests.owed_tools import entries_of, in_store
from tests.stores import copied, open_test_store
from tests.test_owed_in_the_audit_machine import CHECKS, CPU, HOSTS, POISON, TTL, Moody
from tests.test_reported_deliveries import ALICE
from tests.test_retention import Clock

CONFIGS = [("high", "moody"), ("low", "moody"), ("high",), ("moody",)]
ALL = 1_000  # more notifications than any history has

RARE = {
    "a crash mid-delivery",
    "a crash mid-delivery at a start",
    "a repeat",
    "a quarantine",
    "a quarantine superseded an alert",
    "a closing superseded an alert",
    "a closing told",
    "a TTL drop closed an alert",
    "nothing owed, an alert open",
}


class Crash(BaseException):
    """The process dies here. Not an `Exception`: the store would take it for a failure of
    the notifier."""


class Pager(Notifier):
    """Takes `left` notifications, then fails; dies with the store once it took `dies_at` of
    them. `took` is all it ever took, with whether the alert fires."""

    def __init__(self) -> None:
        self.left, self.dies_at = 0, 0
        self.receipts: tuple[Receipt, ...] = (ALICE,)
        self.took: list[tuple[NotificationName, bool]] = []

    @override
    def notify(self, notification: Notification) -> Sequence[Receipt]:
        if not self.left:
            raise NotifierUnavailable("down")
        self.left -= 1
        self.dies_at -= 1
        fires = (
            isinstance(notification, AlertTransition)
            and notification.to_state is Alert.State.FIRING
        )
        self.took.append((NotificationName.of(notification), fires))
        if self.dies_at == 0:
            raise Crash
        return self.receipts


def open_alerts(told: Iterable[tuple[NotificationName, bool]]) -> set[NotificationName]:
    """The alerts open once `told` was heard in this order, each without its LSN. A closing
    (no group) closes all of its check in its version."""
    firing: set[NotificationName] = set()
    for name, fires in told:
        alert = replace(name, lsn=0)
        if name.group is None:
            firing = {one for one in firing if one.identity != name.identity}
        elif fires:
            firing.add(alert)
        else:
            firing.discard(alert)
    return firing


def superseded(entries: Iterable[AuditEntry]) -> set[NotificationName]:
    """What a later closing of its check, or a quarantine from its LSN or before, makes not
    worth telling, whether it was told by then or not."""
    before: list[NotificationName] = []
    gone: set[NotificationName] = set()
    for entry in entries:
        match entry:
            case CheckRemovedEntry():
                gone |= {n for n in before if n.identity == f"{entry.check}@{entry.version}"}
                before.append(name_of(entry))
            case TransitionEntry():
                before.append(name_of(entry))
            case CheckQuarantinedEntry(_, fact):
                gone |= {
                    n
                    for n in before
                    if n.identity == fact.identity
                    and n.group is not None
                    and n.lsn >= fact.failed_lsn
                }
            case _:
                pass
    return gone


# POISON is rare: once quarantined, `moody` decides nothing more in its history.
_MOVED = st.dictionaries(
    st.sampled_from(HOSTS),
    st.sampled_from([0.1] * 10 + [0.6] * 4 + [1.0] * 10 + [POISON]),
    min_size=1,
    max_size=3,
)
_TAKES = st.sampled_from([0, 0, 1, ALL, ALL])
_DIES = st.sampled_from([0, 0, 0, 1, 2])


class StoreAndReceiver(RuleBasedStateMachine):
    # Over the examples of a run, for the test of the reach below.
    reached: ClassVar[Counter[str]] = Counter()

    def __init__(self, config: tuple[str, ...] = CONFIGS[0]) -> None:
        super().__init__()
        self.clock, self.medium, self.pager = Clock(1_000), MemoryMedium(), Pager()
        self.config = config
        self.settled: set[NotificationName] = set()  # taken, and recorded as delivered
        self.repeats: Counter[NotificationName] = Counter()  # how often each may come again
        self.store = self._opened()

    def _reach(self, what: str) -> None:
        StoreAndReceiver.reached[what] += 1
        if currently_in_test_context():  # not in the histories written out below
            event(what)

    def _opened(self) -> TimeSeriesStore:
        return open_test_store(
            self.medium,
            [CHECKS[key]() for key in self.config],
            self.pager,
            self.clock,
            segment_size=768,
            retention=Retention(TTL),
        )

    def _do(self, act: Callable[[], object], takes: int, dies_at: int, *, start: bool) -> None:
        """`act`, with a pager that takes so many. If the store dies of it, it starts again
        from what is durable, with the pager down."""
        self.pager.left, self.pager.dies_at = takes, dies_at
        before = len(self.pager.took)
        died = False
        try:
            act()
        except Crash:
            died = True
            self._reach("a crash mid-delivery at a start" if start else "a crash mid-delivery")
            self.medium, self.pager.left = self.medium.crash(), 0
            self.store = self._opened()
        taken = [name for name, _ in self.pager.took[before:]]
        if died:
            # A round before the one that died may have been recorded: the log says so.
            recorded = {
                one.name
                for entry in entries_of(copied(self.medium))
                if isinstance(entry, DeliveredEntry)
                for one in entry.delivered.deliveries
            }
            self.repeats.update(name for name in taken if name not in recorded)
            taken = [name for name in taken if name in recorded]
        self.settled.update(taken)

    # --- the steps -----------------------------------------------------------------------

    @rule(moved=_MOVED, takes=_TAKES, dies_at=_DIES)
    def append(self, moved: dict[str, float], takes: int = ALL, dies_at: int = 0) -> None:
        self.clock.now += 1
        batch = [({**CPU, "host": h}, self.clock.now, value) for h, value in moved.items()]
        self._do(lambda: self.store.append_batch(batch), takes, dies_at, start=False)

    @rule(takes=_TAKES, dies_at=_DIES, receipts=st.sampled_from([(), (ALICE,)]))
    def deliver(
        self, takes: int = ALL, dies_at: int = 0, receipts: tuple[Receipt, ...] = (ALICE,)
    ) -> None:
        self.pager.receipts = receipts
        self._do(self.store.deliver, takes, dies_at, start=False)

    @rule(age=st.sampled_from([4_000, TTL + 1_000]), takes=_TAKES)
    def grow_old(self, age: int = TTL + 1_000, takes: int = ALL) -> None:
        """Time passes, and only host a reports again: who was silent past the TTL is dropped."""
        self.clock.now += age
        self.append({"a": 0.1}, takes)

    @rule(config=st.sampled_from(CONFIGS), takes=_TAKES, dies_at=_DIES)
    def restart(
        self,
        config: tuple[str, ...],
        takes: int = ALL,
        dies_at: int = 0,
        *,
        bad: bool = False,
    ) -> None:
        """`bad`: `moody` raises on what it had applied, so a start quarantines it from
        there on, and takes the alerts it had decided since off what is owed."""

        def start() -> None:
            self.store = self._opened()

        self.store.close()
        self.medium, self.config = self.medium.crash(), config
        Moody.bad = bad
        try:
            self._do(start, takes, dies_at, start=True)
        finally:
            Moody.bad = False

    @rule(takes=_TAKES, rolls=st.booleans())
    def relapse(self, takes: int, *, rolls: bool) -> None:
        """An alert nobody is told of, perhaps carried over a roll, and then a bad start:
        drawn step by step the three seldom meet."""
        self.append({"b": 0.1}, takes=0)
        self.append({"b": 1.0}, takes=0)
        for _ in range(8 if rolls else 0):
            self.append({"a": 0.1}, takes=0)
        self.restart(self.config, takes, bad=True)

    # --- what holds after each -----------------------------------------------------------

    @invariant()
    def the_receiver_agrees_with_the_audit(self) -> None:
        entries = entries_of(copied(self.medium))
        decided = [
            (name_of(e), isinstance(e, TransitionEntry) and e.to_state is Alert.State.FIRING)
            for e in entries
            if isinstance(e, TransitionEntry | CheckRemovedEntry)
        ]
        names, gone, owed = [name for name, _ in decided], superseded(entries), in_store(self.store)
        assert owed == [n for n in names if n not in gone and n not in self.settled]

        times = Counter(name for name, _ in self.pager.took)
        assert times.keys() <= set(names)
        assert all(times[name] <= 1 + self.repeats[name] for name in times)
        firsts = list(times)  # in the order each came first
        for alert in {replace(name, lsn=0) for name in firsts}:
            lsns = [name.lsn for name in firsts if replace(name, lsn=0) == alert]
            assert lsns == sorted(lsns)

        stopped = {e.fact.identity for e in entries if isinstance(e, CheckQuarantinedEntry)}
        if not owed:
            # What a quarantined check had open, nobody is told more of.
            here, there = (
                {n for n in open_alerts(told) if n.identity not in stopped}
                for told in (self.pager.took, decided)
            )
            assert here == there
            if here:
                self._reach("nothing owed, an alert open")
        self._observe(entries, times, gone)

    def _observe(
        self,
        entries: list[AuditEntry],
        times: Counter[NotificationName],
        gone: set[NotificationName],
    ) -> None:
        untold = gone - times.keys()
        dropped = {e.lsn for e in entries if isinstance(e, TTLDropEntry)}
        closed = {f"{e.check}@{e.version}" for e in entries if isinstance(e, CheckRemovedEntry)}
        stopped = {e.fact.identity for e in entries if isinstance(e, CheckQuarantinedEntry)}
        seen = {
            "a repeat": max(times.values(), default=0) > 1,
            "a quarantine": bool(stopped),
            "a quarantine superseded an alert": any(
                n.identity in stopped and n.identity not in closed for n in untold
            ),
            "a closing superseded an alert": any(n.identity not in stopped for n in untold),
            "a closing told": any(name.group is None for name in times),
            "a TTL drop closed an alert": any(
                isinstance(e, TransitionEntry) and e.lsn in dropped for e in entries
            ),
        }
        for what, happened in seen.items():
            if happened:
                self._reach(what)

    @override
    def teardown(self) -> None:
        self.store.close()


StoreAndReceiver.TestCase.settings = settings(
    max_examples=examples(50), stateful_step_count=25, deadline=None
)
test_the_receiver_agrees_with_the_audit = StoreAndReceiver.TestCase


def test_the_machine_reaches_what_it_is_for() -> None:
    # The same examples at each run, so the reach is a fact about the rules above.
    StoreAndReceiver.reached.clear()
    fixed = settings(
        max_examples=100, stateful_step_count=25, deadline=None, derandomize=True, database=None
    )
    run_state_machine_as_test(StoreAndReceiver, settings=fixed)
    assert StoreAndReceiver.reached.keys() == RARE


# --- one history of each, written out -------------------------------------------------------


def lived(*steps: Callable[[StoreAndReceiver], None]) -> list[tuple[str, str | None, bool]]:
    """What the receiver took over `steps`, held to the audit after each: the check, the host
    (None: a closing) and whether it fires. The config is `high` alone, of `cpu`."""
    history = StoreAndReceiver(("high",))
    for step in steps:
        step(history)
        history.the_receiver_agrees_with_the_audit()
    history.teardown()
    return [
        (name.check, None if name.group is None else dict(name.group.pairs)["host"], fires)
        for name, fires in history.pager.took
    ]


def test_what_is_on_its_way_at_a_crash_is_told_again_and_nothing_else() -> None:
    took = lived(
        lambda h: h.append({"a": 1.0}),
        lambda h: h.append({"b": 1.0}, dies_at=1),
        lambda h: h.deliver(),
        lambda h: h.deliver(),
    )
    assert took == [("cpu", "a", True), ("cpu", "b", True), ("cpu", "b", True)]


def test_an_alert_a_quarantine_superseded_is_never_told() -> None:
    both = ("high", "moody")
    took = lived(
        lambda h: h.restart(both),
        lambda h: h.append({"a": 1.0}, takes=0),
        lambda h: h.restart(both, bad=True),
        lambda h: h.append({"b": 1.0}),
    )
    assert took == [("cpu", "a", True), ("cpu", "b", True)]


def test_a_drop_past_the_ttl_closes_the_alert_at_the_receiver() -> None:
    # Retention works on whole segments: b's has to be closed first, and these batches fill it.
    took = lived(lambda h: h.append({"b": 1.0}), *[lambda h: h.grow_old()] * 12)
    assert took == [("cpu", "b", True), ("cpu", "b", False)]


def test_a_closing_stands_for_what_it_superseded() -> None:
    took = lived(
        lambda h: h.append({"a": 1.0}),
        lambda h: h.append({"a": 0.1, "b": 1.0}, takes=0),
        lambda h: h.restart(("moody",)),
    )
    # Then `moody`, which is new, replays the samples there are, and tells of its own.
    assert took == [("cpu", "a", True), ("cpu", None, False), ("moody@home", "b", True)]
