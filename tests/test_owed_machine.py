"""`Owed` equals a model that forgets nothing, at every step of a random history.

The history is one a store could decide. A sample moves the alerts of some groups, in
several checks, all at the sample's LSN; a config closes the checks it leaves out and
announces the new ones, all at its LSN. A check that failed is quarantined and moves nothing
until a config takes it out. Between them notifications are delivered, the oldest, the newest
or any, and the machine is asked for what it must refuse.

The model is the rule in words. It keeps every notification ever decided and every
delivery, and works out from the whole history, each time, where each one stands:

- delivered, if its delivery was taken;
- else superseded, if its check, in its version, was closed after it was decided, or if it
  is an alert and its check was quarantined after that, from its LSN or an earlier one on;
- else owed.

`Owed` keeps only what is owed and changes it fact by fact, so the two share no way of
getting there. After every step both hold the same notifications in the same order, and
each that moved made a move of `Owed.TRANSITIONS`.
"""

from collections import Counter
from typing import ClassVar

import pytest
from hypothesis import event, settings
from hypothesis import strategies as st
from hypothesis.stateful import (
    RuleBasedStateMachine,
    invariant,
    precondition,
    run_state_machine_as_test,
)

from gregoreo.facts.domain import Labels, SeriesId
from gregoreo.facts.domain.checks import (
    Alert,
    AlertTransition,
    Cause,
    CheckClosing,
    Notification,
)
from gregoreo.facts.domain.delivery import NotificationName
from gregoreo.facts.domain.owed import NotOwed, Owed
from tests.drawn_types import initialize, rule
from tests.hypothesis_profiles import examples

OK, FIRING = Alert.State.OK, Alert.State.FIRING

type Identity = tuple[str, str]
type Place = tuple[Identity, Labels]

# Few of each, so that a history comes back to the same alert: two versions of one
# check, and another check with a version of the same name.
IDENTITIES: list[Identity] = [("cpu", "a1"), ("cpu", "a2"), ("mem", "a1")]
# The empty group beside the others, which no one check has: it must not pass for a closing.
GROUPS = [Labels(()), Labels.of({"host": "a"}), Labels.of({"host": "b"})]

_IDENTITY = st.sampled_from(IDENTITIES)
_PLACES = st.lists(
    st.tuples(_IDENTITY, st.sampled_from(GROUPS)), min_size=1, max_size=5, unique=True
)
# A changed check, one version of it in the place of the other, beside any other config:
# the one step that closes and announces at one LSN.
_APPLIED = st.sampled_from([{IDENTITIES[0]}, {IDENTITIES[1]}]) | st.sets(_IDENTITY)
# Where a check failed, from an LSN that is owed: there, beside it, or past every decision.
_OFF = st.sampled_from([0, 0, 0, -1, 1, 1, 100])
# Which of a list: the oldest and the newest more often than the rest.
_PICK = st.sampled_from([0, 0, -1, -1, 1, 2, 3, 5, 8])

REFUSALS = {
    "refused: a delivery of what was never decided",
    "refused: a delivery of what is delivered",
    "refused: a delivery of what is superseded",
    "refused: an alert owed already",
    "refused: a closing owed already",
    "refused: an alert below the newest",
    "refused: a closing below the newest",
}
RARE = {
    "several decided at one LSN",
    "a closing beside an announcement",
    "a closing supersedes a closing",
    "a closing supersedes nothing",
    "a closing leaves another version owed",
    "a quarantine supersedes an alert",
    "a quarantine supersedes at its failed LSN",
    "a quarantine supersedes nothing",
    "a quarantine leaves an alert just below",
    "a quarantine leaves a closing past its failed LSN",
    "a quarantine leaves another version owed",
    "a quarantine takes more than the one before",
    "a closing after a quarantine",
    "delivered: a closing",
    "delivered: not the oldest",
    "nothing owed after a delivery",
}


def _edge(before: Owed.State | None, happened: Owed.Event, after: Owed.State) -> str:
    return f"{before.name if before else None} -{happened.name}-> {after.name}"


class OwedMachine(RuleBasedStateMachine):
    # Over the examples of a run, for the test of the reach below.
    reached: ClassVar[Counter[str]] = Counter()

    def __init__(self) -> None:
        super().__init__()
        self.subject = Owed[Notification]()
        self.lsn = 10  # room below for a decision that comes too late
        self.applied = set(IDENTITIES)
        self.firing: set[Place] = set()
        # The model: all that was ever decided, in order, and the names delivered.
        self.decided: list[tuple[NotificationName, Notification]] = []
        self.delivered: set[NotificationName] = set()
        # And each quarantine: how many were decided before it, whose it is, its failed LSN.
        self.quarantines: list[tuple[int, Identity, int]] = []
        self.stopped: dict[Identity, int] = {}  # those in force, by the lowest failed LSN
        self.stood: dict[NotificationName, Owed.State] = {}  # at the last look

    def _reach(self, what: str) -> None:
        event(what)
        self.reached[what] += 1

    def _stand(self) -> dict[NotificationName, Owed.State]:
        """Where each notification stands, from the whole history."""

        def state(at: int, name: NotificationName) -> Owed.State:
            if name in self.delivered:
                return Owed.State.DELIVERED
            for later, _ in self.decided[at + 1 :]:
                closes = later.group is None
                if closes and (later.check, later.version) == (name.check, name.version):
                    return Owed.State.SUPERSEDED
            for decided, identity, failed in self.quarantines:
                own = identity == (name.check, name.version) and name.group is not None
                if own and at < decided and name.lsn >= failed:
                    return Owed.State.SUPERSEDED
            return Owed.State.OWED

        return {name: state(at, name) for at, (name, _) in enumerate(self.decided)}

    def _in(self, *states: Owed.State) -> list[NotificationName]:
        return [name for name, state in self._stand().items() if state in states]

    def _transition(self, place: Place, lsn: int, cause: Cause) -> AlertTransition:
        """The next move of the alert at `place`: it fires, or resolves if it was firing."""
        (check, version), group = place
        states = (FIRING, OK) if place in self.firing else (OK, FIRING)
        value = 0.97 if cause is Cause.SAMPLE else None
        return AlertTransition(
            check, version, group, *states, lsn, lsn * 10, SeriesId(1), group, value, cause
        )

    def _decide(self, notifications: list[Notification]) -> None:
        for notification in notifications:
            name = NotificationName.of(notification)
            assert name not in dict(self.decided), "two notifications share a name"
            self.subject.decided(name, notification)
            self.decided.append((name, notification))
        if len(notifications) > 1:
            self._reach("several decided at one LSN")

    @initialize(places=_PLACES)
    def the_first_sample(self, places: list[Place]) -> None:
        # Something is decided from the start, or most rules would have nothing to pick.
        self.a_sample_moves_alerts(places)

    @rule(places=_PLACES)
    def a_sample_moves_alerts(self, places: list[Place]) -> None:
        self.lsn += 1
        moved = [place for place in places if place[0] in self.applied - self.stopped.keys()]
        self._decide([self._transition(place, self.lsn, Cause.SAMPLE) for place in moved])
        self.firing ^= set(moved)

    @rule(applied=_APPLIED, firing=_PLACES, announced_first=st.booleans())
    def a_config_is_applied(
        self, applied: set[Identity], firing: list[Place], *, announced_first: bool
    ) -> None:
        """An identity is closed or announced, never both; a new one announces what fires.
        A store tells the closings first; here either may come first, as `Owed` keeps the
        order it is given."""
        self.lsn += 1
        gone = sorted(self.applied - applied)
        self.firing = {place for place in self.firing if place[0] in applied}
        new = [place for place in firing if place[0] in applied - self.applied]
        closings: list[Notification] = [CheckClosing(*identity, self.lsn) for identity in gone]
        announced: list[Notification] = [
            self._transition(place, self.lsn, Cause.CHECK_DEFINED) for place in new
        ]
        standing = self._in(Owed.State.OWED)
        for check, version in gone:
            of_check = [name for name in standing if name.check == check]
            own = [name for name in of_check if name.version == version]
            if not own:
                self._reach("a closing supersedes nothing")
            if any(name.group is None for name in own):
                self._reach("a closing supersedes a closing")
            if own != of_check:
                self._reach("a closing leaves another version owed")
            if (check, version) in self.stopped:
                self._reach("a closing after a quarantine")
                del self.stopped[check, version]
        if closings and announced:
            self._reach("a closing beside an announcement")
        self._decide(announced + closings if announced_first else closings + announced)
        self.firing |= set(new)
        self.applied = applied

    @precondition(lambda self: len(self.subject) > 0)
    @rule(pick=_PICK, off=_OFF, of=st.sampled_from([None, None, None, *IDENTITIES]))
    def a_check_is_quarantined(self, pick: int, off: int, of: Identity | None) -> None:
        """The check of something owed, or any (`of`), failed at about that LSN. Learnt of
        now, so after later decisions too; again and lower, as when a replay fails earlier."""
        owed = self._in(Owed.State.OWED)
        near = owed[pick % len(owed)]
        check, version = identity = of or (near.check, near.version)
        failed = max(near.lsn + off, 0)
        alerts = [name for name in owed if name.group is not None and name.check == check]
        own = [name for name in alerts if name.version == version]
        taken = {name for name in own if name.lsn >= failed}
        self._reach(f"a quarantine supersedes {'an alert' if taken else 'nothing'}")
        if any(name.lsn == failed for name in taken):
            self._reach("a quarantine supersedes at its failed LSN")
        if any(name.lsn == failed - 1 for name in own):
            self._reach("a quarantine leaves an alert just below")
        closings = [name for name in owed if name.group is None and name.lsn >= failed]
        if any((name.check, name.version) == identity for name in closings):
            self._reach("a quarantine leaves a closing past its failed LSN")
        if any(name.version != version and name.lsn >= failed for name in alerts):
            self._reach("a quarantine leaves another version owed")
        if taken and failed < self.stopped.get(identity, 0):
            self._reach("a quarantine takes more than the one before")
        self.subject.quarantined(check, version, failed)
        self.quarantines.append((len(self.decided), identity, failed))
        if identity in self.applied:
            self.stopped[identity] = min(failed, self.stopped.get(identity, failed))

    @precondition(lambda self: len(self.subject) > 0)
    @rule(picks=st.lists(_PICK, min_size=1, max_size=4))
    def something_is_delivered(self, picks: list[int]) -> None:
        for pick in picks:
            owed = self._in(Owed.State.OWED)
            if not owed:
                return
            name = owed[pick % len(owed)]
            assert self.subject.delivered(name) is dict(self.decided)[name]
            self.delivered.add(name)
            if name.group is None:
                self._reach("delivered: a closing")
            if name != owed[0]:
                self._reach("delivered: not the oldest")
            if owed == [name]:
                self._reach("nothing owed after a delivery")

    @precondition(lambda self: len(self.decided) > len(self.subject))
    @rule(pick=_PICK, state=st.sampled_from([Owed.State.DELIVERED, Owed.State.SUPERSEDED]))
    def deliver_what_is_owed_no_more(self, pick: int, state: Owed.State) -> None:
        gone = self._in(state) or self._in(Owed.State.DELIVERED, Owed.State.SUPERSEDED)
        name = gone[pick % len(gone)]
        with pytest.raises(NotOwed):
            self.subject.delivered(name)
        self._reach(f"refused: a delivery of what is {self._stand()[name].name.lower()}")

    @rule(pick=_PICK, group=st.sampled_from([None, *GROUPS]), later=st.sampled_from([0, 0, 1]))
    def deliver_what_was_never_decided(self, pick: int, group: Labels | None, later: int) -> None:
        """A name one or two fields away from one that was decided."""
        near = self.decided[pick % len(self.decided)][0]
        name = NotificationName(near.check, near.version, group, near.lsn + later)
        if name in dict(self.decided):
            return
        with pytest.raises(NotOwed):
            self.subject.delivered(name)
        self._reach("refused: a delivery of what was never decided")

    @precondition(lambda self: len(self.subject) > 0)
    @rule(pick=_PICK)
    def decide_what_is_owed(self, pick: int) -> None:
        # The newest LSN only: of an older one the LSN alone is a reason to refuse it.
        newest = self.decided[-1][0].lsn
        owed = [name for name in self._in(Owed.State.OWED) if name.lsn == newest]
        if not owed:
            return
        name = owed[pick % len(owed)]
        # Another notification under the name: the one owed must stay the first.
        with pytest.raises(ValueError, match="already owed"):
            self.subject.decided(name, CheckClosing("another", "one", newest))
        self._reach(f"refused: {'a closing' if name.group is None else 'an alert'} owed already")

    @rule(identity=_IDENTITY, group=st.sampled_from([None, None, *GROUPS]), back=st.integers(1, 3))
    def decide_below_the_newest(self, identity: Identity, group: Labels | None, back: int) -> None:
        lsn = self.decided[-1][0].lsn - back
        name = NotificationName(*identity, group, lsn)
        if name in dict(self.decided):
            return
        with pytest.raises(ValueError, match="below"):
            self.subject.decided(name, CheckClosing(*identity, lsn))
        self._reach(f"refused: {'a closing' if group is None else 'an alert'} below the newest")

    @invariant()
    def the_same_is_owed(self) -> None:
        stand = self._stand()
        owed = [(name, told) for name, told in self.decided if stand[name] is Owed.State.OWED]
        assert list(self.subject) == owed
        assert len(self.subject) == len(owed)
        oldest = min((name.lsn for name, _ in owed), default=0)
        assert self.subject.summary() == Owed.Summary(len(owed), oldest)
        for name, after in stand.items():
            before = self.stood.get(name)
            if before is not after:
                [happened] = [
                    happened
                    for (start, happened), end in Owed.TRANSITIONS.items()
                    if (start, end) == (before, after)
                ]
                self._reach(_edge(before, happened, after))
        self.stood = stand


OwedMachine.TestCase.settings = settings(
    max_examples=examples(100), stateful_step_count=30, deadline=None
)
test_owed_equals_its_model = OwedMachine.TestCase


def test_the_machine_reaches_every_move_and_every_refusal() -> None:
    # The same examples at each run, so the reach is a fact about the rules above and not
    # luck. A refusal no history asks for would leave the machine green and blind to it.
    OwedMachine.reached.clear()
    fixed = settings(
        max_examples=60, stateful_step_count=30, deadline=None, derandomize=True, database=None
    )
    run_state_machine_as_test(OwedMachine, settings=fixed)
    edges = {_edge(start, happened, end) for (start, happened), end in Owed.TRANSITIONS.items()}
    assert OwedMachine.reached.keys() == edges | REFUSALS | RARE
