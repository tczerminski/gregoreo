"""`deliver` beside a real `ingest`, through crashes of either: what is owed goes out.

A real store decides, and a real `Stream` settles what a real `Deliverer` reports, frame by
frame through the page's bytes. The audit is the store's, read as `deliver` reads it. No
process and no socket: a kill of `deliver` is a new `Deliverer` that has the audit and
nothing else, and the journal, which outlives it, is a list. In between streams end before or
after a frame was settled, `ingest` is away or starts again, others report too, the audit is
read late, and checks are removed and quarantined.

At a quiet point, with `ingest` there and `deliver` polling until it has nothing to do:

- `ingest` owes nothing, and neither does the audit, to this `deliver` or to a new one;
- each name `ingest` once owed is in the journal, or another reported it, or it was superseded
  before it went out;
- and at every moment, no name goes out again in the process that was told it is settled.
"""

from collections import Counter
from collections.abc import Iterable, Sequence
from typing import ClassVar, override

from hypothesis import event, settings
from hypothesis import strategies as st
from hypothesis.stateful import RuleBasedStateMachine, invariant, run_state_machine_as_test

from gregoreo.deliver.adapters.audit.followed_audit import FollowedAudit
from gregoreo.deliver.application.deliverer import Deliverer
from gregoreo.deliver.domain.audit_position import AuditPosition
from gregoreo.facts.domain import Receipt
from gregoreo.facts.domain.audit import (
    AuditEntry,
    CheckQuarantinedEntry,
    CheckRemovedEntry,
    DeliveredEntry,
)
from gregoreo.facts.domain.delivery import NotificationName, ReportedDelivery
from gregoreo.facts.domain.owed import AuditedNotification
from gregoreo.facts.domain.port import Acknowledged
from gregoreo.facts.infrastructure.audit_follower import AuditFollower
from gregoreo.facts.infrastructure.medium import MemoryMedium
from gregoreo.facts.infrastructure.port_codec import decode, encode, head
from gregoreo.ingest.application.store import TimeSeriesStore
from gregoreo.ingest.application.stream import Stream
from tests.audit_entries import name_of
from tests.deliver_fakes import RECEIPT, Report, WallClock, reported
from tests.drawn_types import rule
from tests.hypothesis_profiles import examples
from tests.owed_tools import entries_of, handed_on, in_store
from tests.stores import copied, open_test_store
from tests.test_owed_in_the_audit_machine import CHECKS, CONFIGS, CPU, HOSTS, POISON

BOB = Receipt("bob", "pager", "+48 700")
RARE = {
    "killed with lines nobody reported",
    "told again after a kill",
    "a settled frame unacknowledged",
    "refused",
    "ingest away",
    "ingest started again",
    "another reported",
    "a closing told",
    "quarantined",
    "superseded before it was told",
    "superseded in flight",
    "the audit read late",
}


_MOVED = st.dictionaries(
    st.sampled_from(HOSTS), st.sampled_from([0.1, 0.6, 1.0, 1.0, POISON]), min_size=1, max_size=3
)
_FATES = st.lists(
    st.sampled_from(["settled", "away", "lost", "lost", "away", "killed before", "killed after"]),
    min_size=1,
    max_size=3,
)
_LATE = st.sampled_from([0, 0, 0, 0, 0, 1])
_LINES = st.sampled_from([None, None, None, None, None, 0, 1, 2])


class Killed(BaseException):
    """The end of `deliver`, in the middle of whatever it does."""


class Beside(RuleBasedStateMachine):
    # Over the examples of a run, for the test of the reach below.
    reached: ClassVar[Counter[str]] = Counter()

    def __init__(self) -> None:
        super().__init__()
        self.now, self.medium = 1_000, MemoryMedium()
        self.config = CONFIGS[0]
        self.store = self._opened()
        self.journal: list[NotificationName] = []
        self.ever: set[NotificationName] = set()  # all that `ingest` ever owed
        self.taken: set[NotificationName] = set()  # all that anybody ever reported to it
        self.streams: list[str] = []  # what becomes of the next frames
        self.late = 0  # polls that find the audit as it was
        self._deliver_starts()

    def _reach(self, what: str) -> None:
        Beside.reached[what] += 1
        event(what)

    def _opened(self) -> TimeSeriesStore:
        checks = [CHECKS[key]() for key in self.config]
        store = open_test_store(self.medium, checks, clock=lambda: self.now)
        self.stream, self.up_to = Stream(store), 0
        return store

    def _deliver_starts(self) -> None:
        self.settled: set[NotificationName] = set()  # what this process was told is settled
        self.lines_left: int | None = None  # how many it still writes before a kill
        self.source = FollowedAudit(AuditFollower(self.medium))
        self.deliverer = Deliverer(self, self, self, WallClock())

    # --- the ports of `deliver` ----------------------------------------------------------

    @property
    def problem(self) -> str | None:
        return self.source.problem

    @property
    def doubt(self) -> str | None:
        return self.source.doubt

    def poll(self) -> Iterable[tuple[AuditPosition, AuditEntry]]:
        if self.late:
            self.late -= 1
            self._reach("the audit read late")
            return []
        return self.source.poll()

    def notify(self, notification: AuditedNotification, _at: AuditPosition) -> Sequence[Receipt]:
        name = name_of(notification)
        assert name not in self.settled, "told again after its acknowledgement"
        if self.lines_left == 0:
            raise Killed
        if name in self.journal:
            self._reach("told again after a kill")
        if name.group is None:
            self._reach("a closing told")
        self.journal.append(name)
        if self.lines_left is not None:
            self.lines_left -= 1
        return [RECEIPT]

    def settle(self, frame: Report) -> bool:
        fate = self.streams.pop(0) if self.streams else "settled"
        if fate == "away":
            self._reach("ingest away")
            return False
        data = encode(frame)
        read = decode(head(data[:8]), data[8:])
        assert read == frame
        if fate == "killed before":
            raise Killed
        if set(reported(frame)) - set(in_store(self.store)) - self.taken:
            self._reach("superseded in flight")
        self.taken |= set(reported(frame))
        *_, last = self.stream.take(frame)
        assert isinstance(last, Acknowledged)
        self.up_to += len(reported(frame))
        assert last.up_to == self.up_to
        if fate == "killed after":
            raise Killed
        if fate == "lost":
            self._reach("a settled frame unacknowledged")
            self.stream, self.up_to = Stream(self.store), 0
            return False
        if last.refused:
            self._reach("refused")
        self.settled |= set(reported(frame))
        return True

    # --- the steps -----------------------------------------------------------------------

    @rule(moved=_MOVED)
    def append(self, moved: dict[str, float]) -> None:
        self.now += 1
        stopped = len(self.store.quarantined)
        self.store.append_batch([({**CPU, "host": h}, self.now, v) for h, v in moved.items()])
        if len(self.store.quarantined) > stopped:
            self._reach("quarantined")

    @rule(pick=st.integers(0, 7))
    def another_reports(self, pick: int) -> None:
        if owed := in_store(self.store):
            self._reach("another reported")
            one = ReportedDelivery(owed[pick % len(owed)], self.now, (BOB,))
            self.taken.add(one.name)
            assert self.store.report_delivered([one]) == []

    @rule(config=st.sampled_from(CONFIGS))
    def ingest_starts_again(self, config: tuple[str, ...]) -> None:
        self._reach("ingest started again")
        self.store.close()
        # The files are the same ones: `deliver` follows them through the start.
        self.config = config
        self.store = self._opened()

    @rule(moved=_MOVED, fates=_FATES, late=_LATE, lines=_LINES)
    def deliver_polls(
        self, moved: dict[str, float], fates: list[str], late: int, lines: int | None
    ) -> None:
        """Something to tell, most of the time, and as many turns as frames have a fate."""
        self.append(moved)
        self.ever |= set(in_store(self.store))
        self.streams, self.late, self.lines_left = fates, late, lines
        written = len(self.journal)
        try:
            for _ in fates:
                self.deliverer.poll()
        except Killed:
            if len(self.journal) > written:
                self._reach("killed with lines nobody reported")
            self._deliver_starts()

    @rule(moved=_MOVED, config=st.sampled_from(CONFIGS))
    def checks_change_with_a_frame_in_flight(
        self, moved: dict[str, float], config: tuple[str, ...]
    ) -> None:
        """What is in flight may be superseded, which the steps above seldom come to."""
        self.deliver_polls(moved, ["away"], 0, None)
        self.ingest_starts_again(config)
        self.deliver_polls(moved, ["settled"], 0, None)

    # --- what holds ----------------------------------------------------------------------

    @invariant()
    def what_ingest_owes_is_remembered(self) -> None:
        self.ever |= set(in_store(self.store))

    @rule()
    def quiet(self) -> None:
        self.streams, self.late, self.lines_left = [], 0, None
        if self.deliverer.state is Deliverer.State.REPORTING:
            assert self.deliverer.poll() == 0  # what was in flight is settled now
        # Each turn hands on and settles a portion, so one more than there are names is enough.
        turns = [self.deliverer.poll() for _ in range(len(self.ever) + 1)]
        assert turns[-1] == 0
        assert in_store(self.store) == []
        assert handed_on(copied(self.medium)) == []
        entries = entries_of(copied(self.medium))
        by_others = {
            one.name
            for entry in entries
            if isinstance(entry, DeliveredEntry)
            for one in entry.delivered.deliveries
            if one.receipts == (BOB,)
        }
        for name in self.ever - set(self.journal) - by_others:
            assert _superseded(name, entries), f"{name} was never told"
            self._reach("superseded before it was told")

    @override
    def teardown(self) -> None:
        self.quiet()
        self.store.close()


def _superseded(name: NotificationName, entries: list[AuditEntry]) -> bool:
    """Whether a closing or a quarantine after `name` takes it back, by the audit."""

    def takes_back(entry: AuditEntry) -> bool:
        match entry:
            case CheckRemovedEntry(lsn, check, version, _):
                return (check, version) == (name.check, name.version) and lsn > name.lsn
            case CheckQuarantinedEntry(_, fact):
                alert = name.group is not None
                return alert and fact.identity == name.identity and fact.failed_lsn <= name.lsn
            case _:
                return False

    return any(map(takes_back, entries))


Beside.TestCase.settings = settings(
    max_examples=examples(60), stateful_step_count=25, deadline=None
)
test_what_ingest_owes_goes_out_whatever_happens = Beside.TestCase


def test_the_machine_reaches_what_it_is_for() -> None:
    # The same examples at each run, so the reach is a fact about the rules above.
    Beside.reached.clear()
    fixed = settings(
        max_examples=200, stateful_step_count=30, deadline=None, derandomize=True, database=None
    )
    run_state_machine_as_test(Beside, settings=fixed)
    assert Beside.reached.keys() == RARE
