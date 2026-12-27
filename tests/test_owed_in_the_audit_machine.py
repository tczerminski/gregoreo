"""At every step of a store's life, what `ingest` owes is what the audit says is owed.

The history is a store's own: samples that move the alerts of a few hosts, a value a check
raises on, a check whose record is found false as it is written, reports of what was
delivered and of what failed, turns of a receiver that takes some and then fails, dropped
series, compaction, retention, restarts that add, change and remove checks or in which a check
raises on what it had applied, and a power cut at a write of any of these. The log rolls
every few batches.

After each step the audit is read back from the files. Folded by `audited`, it owes the names
the store owes, in the store's order, and no name was ever decided twice, which is what lets
a delivery be told by its name. That is `IngestAndAudit`. `Readers` lives the same histories
and holds the two readers to the store: `query`'s view counts what the store owes, and
`deliver`, whether it starts now or has followed the audit all along, hands on just that.

No check comes through `subscribe`, and each decides on replay as it did or raises: the two
exceptions are in tests/test_owed_in_the_audit.py.
"""

from collections import Counter
from collections.abc import Callable
from typing import Any, ClassVar, override

from hypothesis import event, settings
from hypothesis import strategies as st
from hypothesis.stateful import RuleBasedStateMachine, invariant, run_state_machine_as_test

from gregoreo.deliver.adapters.audit.followed_audit import FollowedAudit
from gregoreo.deliver.application.deliverer import Deliverer
from gregoreo.facts.domain import Projection, Sample
from gregoreo.facts.domain.audit import (
    CheckQuarantinedEntry,
    DeliveredEntry,
    TransitionEntry,
)
from gregoreo.facts.domain.checks import Check
from gregoreo.facts.domain.checks.series_state import SeriesState
from gregoreo.facts.domain.delivery import NotificationName, ReportedDelivery, ReportedFailure
from gregoreo.facts.infrastructure.audit_follower import AuditFollower
from gregoreo.facts.infrastructure.medium import MemoryMedium, SimulatedCrash
from gregoreo.ingest.application import TimeSeriesStore
from gregoreo.ingest.application.config import Retention
from tests.audit_entries import name_of
from tests.deliver_fakes import MemoryReports, MemorySink, WallClock
from tests.drawn_types import rule
from tests.hypothesis_profiles import examples
from tests.owed_tools import (
    decided_in_audit,
    entries_of,
    handed_on,
    in_audit,
    in_store,
    view_of,
)
from tests.stores import compact_inline, copied, log_of, open_test_store
from tests.test_decision_mismatch import Liar
from tests.test_reported_deliveries import ALICE, GONE, Taking
from tests.test_retention import Clock

CPU = {"__name__": "cpu"}
POISON = 666.0
HOSTS = "abc"
CONFIGS = [("high", "moody"), ("low", "moody", "liar"), ("high",), ("moody",), ()]
TTL = 10_000

RARE = {
    "a roll",
    "a segment expired",
    "a segment compacted",
    "a series dropped",
    "a closing owed",
    "two of one LSN owed",
    "delivered: not the oldest",
    "failed: a report",
    "quarantined live: raised",
    "quarantined live: mismatched",
    "quarantined by a start",
    "quarantined: an alert in the audit is superseded",
    "quarantined: an alert from before it stays owed",
    "a crash in a batch",
    "a crash in a report",
    "a crash in a start",
    "a crash in a drop",
}


class Moody(Check):
    """Raises on POISON, and on every sample while `Moody.bad`, as a check does that is out
    of memory: what it applied before, a start may then fail to replay."""

    bad = False

    @override
    def evaluate(self, current: SeriesState.Variant, sample: Sample) -> SeriesState.Variant:
        if Moody.bad or sample.value == POISON:
            raise MemoryError("out of memory")
        return super().evaluate(current, sample)


# "high" and "low" are two versions of one check. A check's name may hold an "@".
CHECKS: dict[str, Callable[[], Projection]] = {
    "high": lambda: Check("cpu", CPU, 0.9, independent_by=["host"]),
    "low": lambda: Check("cpu", CPU, 0.5, independent_by=["host"]),
    "moody": lambda: Moody("moody@home", CPU, 0.7, independent_by=["host"]),
    "liar": lambda: Liar("liar", CPU, 0.8, independent_by=["host"]),
}
_MOVED = st.dictionaries(
    st.sampled_from(HOSTS),
    st.sampled_from([0.1, 0.1, 0.6, 1.0, 1.0, 1.0, POISON]),
    min_size=1,
    max_size=3,
)
_TAKES = st.sampled_from([0, 0, 0, 1, 9])
_CUT = st.one_of(st.none(), st.none(), st.tuples(st.integers(1, 6), st.booleans()))


class IngestAndAudit(RuleBasedStateMachine):
    # Over the examples of a run, for the test of the reach below.
    reached: ClassVar[Counter[str]] = Counter()

    def __init__(self) -> None:
        super().__init__()
        self.clock, self.medium, self.receiver = Clock(1_000), MemoryMedium(), Taking()
        self.config: tuple[str, ...] = CONFIGS[0]
        self.store = self._opened()

    def _reach(self, what: str) -> None:
        IngestAndAudit.reached[what] += 1
        event(what)

    def _opened(self) -> TimeSeriesStore:
        return open_test_store(
            self.medium,
            [CHECKS[key]() for key in self.config],
            self.receiver,
            self.clock,
            segment_size=768,
            retention=Retention(TTL),
        )

    def _cut(self, what: str, cut: tuple[int, bool] | None, act: Callable[[], Any]) -> None:
        """`act`, with the power cut at a write of it, if `cut` says so and it writes that
        many. A start of the same config follows, with the receiver down."""
        if cut is not None:
            self.medium.fail_after(cut[0], torn=cut[1])
        try:
            act()
        except SimulatedCrash:
            self._reach(f"a crash in {what}")
        else:
            if cut is None:
                return
        self.medium = self.medium.crash()
        self.receiver = Taking()
        self.store = self._opened()

    # --- the steps -----------------------------------------------------------------------

    @rule(moved=_MOVED, takes=_TAKES, cut=_CUT)
    def append(self, moved: dict[str, float], takes: int, cut: tuple[int, bool] | None) -> None:
        self.clock.now += 1
        self.receiver.left = takes
        segments, stopped = len(log_of(self.store).segments()), len(self.store.quarantined)
        batch = [({**CPU, "host": h}, self.clock.now, value) for h, value in moved.items()]
        self._cut("a batch", cut, lambda: self.store.append_batch(batch))
        for one in self.store.quarantined[stopped:]:
            mismatched = one.error.type == "DecisionMismatch"
            self._reach(f"quarantined live: {'mismatched' if mismatched else 'raised'}")
        if len(log_of(self.store).segments()) > segments:
            self._reach("a roll")

    @rule(takes=_TAKES)
    def deliver(self, takes: int) -> None:
        self.receiver.left = takes
        self.store.roll_and_retain()

    @rule(
        picks=st.lists(st.integers(0, 7), min_size=1, max_size=3),
        receipts=st.sampled_from([(), (ALICE,)]),
        cut=_CUT,
    )
    def report_delivered(self, picks: list[int], receipts: Any, cut: Any) -> None:
        owed = in_store(self.store)
        named = [owed[pick % len(owed)] for pick in picks] if owed else []
        if named and owed[0] not in named:
            self._reach("delivered: not the oldest")
        reports = [ReportedDelivery(name, self.clock.now, receipts) for name in named]
        self._cut("a report", cut, lambda: self.store.report_delivered(reports))

    @rule(pick=st.integers(0, 7))
    def report_delivery_failed(self, pick: int) -> None:
        owed = in_store(self.store)
        if owed:
            self._reach("failed: a report")
            failed = ReportedFailure(owed[pick % len(owed)], self.clock.now, GONE)
            assert self.store.report_delivery_failed([failed]) == []

    @rule(host=st.sampled_from(HOSTS), cut=_CUT)
    def drop_series(self, host: str, cut: Any) -> None:
        if self.store.latest({**CPU, "host": host}):
            self._reach("a series dropped")
        matcher = {**CPU, "host": host}
        self._cut("a drop", cut, lambda: self.store.drop_series(matcher, "gone"))

    @rule()
    def compact(self) -> None:
        if compact_inline(self.store) is not None:
            self._reach("a segment compacted")

    @rule(age=st.sampled_from([4_000, 11_000]))
    def grow_old(self, age: int) -> None:
        """Time passes, and the write that comes next finds what is past its TTL."""
        first = log_of(self.store).segments()[0]
        self.clock.now += age
        self.store.append({**CPU, "host": "a"}, self.clock.now, 0.1)
        if log_of(self.store).segments()[0] != first:
            self._reach("a segment expired")

    @rule(config=st.sampled_from(CONFIGS), takes=_TAKES, bad=st.booleans(), cut=_CUT)
    def restart(self, config: tuple[str, ...], takes: int, *, bad: bool, cut: Any) -> None:
        def start() -> None:
            self.store = self._opened()

        before = len(self._stops())
        self.store.close()
        self.medium, self.config = self.medium.crash(), config
        self.receiver, Moody.bad = Taking(takes), bad
        try:
            self._cut("a start", cut, start)
        finally:
            Moody.bad = False
        for _ in self._stops()[before:]:
            self._reach("quarantined by a start")

    @rule(how=st.sampled_from(["lies", "raises", "a start fails"]))
    def fires_and_goes_out(self, how: str) -> None:
        """A check comes anew, a host goes from low to high, and nobody is told. The check goes
        out as it decides that, at a sample after it, or in a start that fails before it."""
        self.receiver = Taking()
        name = "liar" if how == "lies" else "moody"
        # The others stay: each definition is one more for every reading of the audit after it.
        rest = tuple(one for one in self.config if one != name)
        for config in (rest, (*rest, name)):
            self.store.close()
            self.config = config
            self.store = self._opened()
        for value in (0.1, 1.0):
            self.append({"a": value}, 0, None)
        if how == "raises":
            self.append({"a": POISON}, 0, None)
        elif how == "a start fails":
            self.restart(self.config, 0, bad=True, cut=None)

    def _stops(self) -> list[CheckQuarantinedEntry]:
        entries = entries_of(copied(self.medium))
        return [entry for entry in entries if isinstance(entry, CheckQuarantinedEntry)]

    # --- what holds after each -----------------------------------------------------------

    @invariant()
    def the_audit_owes_what_the_store_does(self) -> None:
        owed = in_store(self.store)
        audit = copied(self.medium)
        assert in_audit(audit) == owed
        decided = decided_in_audit(audit)
        assert len(set(decided)) == len(decided)
        assert not set(self.receiver.told) & set(owed)
        self._observe(owed)

    def _observe(self, owed: list[NotificationName]) -> None:
        if any(name.group is None for name in owed):
            self._reach("a closing owed")
        if len({name.lsn for name in owed}) < len(owed):
            self._reach("two of one LSN owed")
        entries = entries_of(copied(self.medium))
        delivered = {
            one.name
            for entry in entries
            if isinstance(entry, DeliveredEntry)
            for one in entry.delivered.deliveries
        }
        told = [
            (f"{one.check}@{one.version}", one.lsn, name_of(one))
            for one in entries
            if isinstance(one, TransitionEntry)
        ]
        for stop in entries:
            if isinstance(stop, CheckQuarantinedEntry):
                for identity, lsn, name in told:
                    if lsn > stop.lsn or identity != stop.fact.identity:
                        continue
                    if name in owed:
                        self._reach("quarantined: an alert from before it stays owed")
                    elif lsn >= stop.fact.failed_lsn and name not in delivered:
                        self._reach("quarantined: an alert in the audit is superseded")

    @override
    def teardown(self) -> None:
        self.store.close()


class Readers(IngestAndAudit):
    def __init__(self) -> None:
        super().__init__()
        self.sink = MemorySink()
        self.followed: MemoryMedium | None = None

    @invariant()
    def the_view_counts_what_the_store_owes(self) -> None:
        assert view_of(copied(self.medium)).owed() == len(self.store.owed)

    @invariant()
    def deliver_hands_on_what_the_store_owes(self) -> None:
        owed = in_store(self.store)
        assert handed_on(copied(self.medium)) == owed
        # And the one that was there all along: what it has not handed on yet. It starts
        # again when the store does, with all that is still owed.
        if self.followed is not self.medium:
            self.followed, self.sink = self.medium, MemorySink()
            source = FollowedAudit(AuditFollower(self.medium))
            self.deliverer = Deliverer(source, self.sink, MemoryReports(), WallClock())
        before = [name_of(told) for _, told in self.sink.lines]
        self.deliverer.poll()
        after = [name_of(told) for _, told in self.sink.lines]
        assert after == before + [name for name in owed if name not in before]


_RUN = settings(max_examples=examples(60), stateful_step_count=25, deadline=None)
IngestAndAudit.TestCase.settings = Readers.TestCase.settings = _RUN
test_the_audit_owes_what_the_store_does = IngestAndAudit.TestCase
test_the_readers_owe_what_the_store_does = Readers.TestCase


def test_the_machine_reaches_what_it_is_for() -> None:
    # The same examples at each run, so the reach is a fact about the rules above.
    IngestAndAudit.reached.clear()
    fixed = settings(
        max_examples=150, stateful_step_count=30, deadline=None, derandomize=True, database=None
    )
    run_state_machine_as_test(IngestAndAudit, settings=fixed)
    assert IngestAndAudit.reached.keys() == RARE
