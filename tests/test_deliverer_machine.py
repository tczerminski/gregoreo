"""The real `Deliverer` over the fakes of its ports, against a model, at every step.

The audit is written at random: alerts, removals, a `Delivered` that names some of them, a
quarantine, entries of no notification. Its LSNs go up, as in every audit, and entries of
one write share its offset. Polls, damage, a sink or a source that fails and a stop come in
between, and `ingest` acknowledges, refuses, says nothing or blames the frame.

The model is the rule in words. A poll takes the entries written since the last one, in
order. A notification among them is owed, until a later one closes its check in that
version, delivers it whole by its name, or quarantines the check at or before it. With
nothing in flight all that is owed goes out and is in flight, until a report of it is
acknowledged: it is owed no more then, refused or not. With something in flight that is
reported once more, and nothing goes out. The state is the table's (tests/test_lifecycle.py).
"""

import errno
from collections import Counter
from collections.abc import Sequence
from typing import Any, ClassVar

import pytest
from hypothesis import HealthCheck, event, settings
from hypothesis import strategies as st
from hypothesis.stateful import (
    RuleBasedStateMachine,
    invariant,
    precondition,
    run_state_machine_as_test,
)

from gregoreo.deliver.application.deliverer import AuditDamaged, Deliverer
from gregoreo.deliver.application.ports import Blamed
from gregoreo.deliver.domain.audit_position import AuditPosition
from gregoreo.deliver.domain.lifecycle import IllegalTransition
from gregoreo.facts.domain import CheckQuarantined, Delivered, Delivery, ErrorValue, Labels
from gregoreo.facts.domain.audit import (
    AuditEntry,
    CheckQuarantinedEntry,
    CheckRemovedEntry,
    DeliveredEntry,
    TransitionEntry,
)
from gregoreo.facts.domain.checks.base import Alert
from gregoreo.facts.domain.delivery import NotificationName
from gregoreo.facts.domain.owed import AuditedNotification
from gregoreo.facts.domain.port import Refusal
from tests.audit_entries import name_of
from tests.deliver_fakes import (
    VERSION,
    Answer,
    MemoryReports,
    MemorySink,
    ScriptedAuditSource,
    WallClock,
    removal,
    transition,
    unowed,
)
from tests.drawn_types import initialize, rule
from tests.hypothesis_profiles import examples

D = Deliverer.State
DE = Deliverer.Event
FINAL = (D.STOPPED, D.FAILED)
CHECKS = ("hot", "a@b")  # a check's name may hold an "@"; a version does not
GROUPS = (Labels.of({"host": "a"}), Labels.of({"host": "b"}))
KINDS = ("alert", "alert", "alert", "removed", "delivered", "delivered", "quarantined", "unowed")
BROKEN = ErrorValue("ZeroDivisionError", "division by zero")

type Written = tuple[str, int, int, bool]
"""An entry as drawn: its kind, two numbers that choose among what there is, a flag."""
_ENTRIES = st.lists(
    st.tuples(st.sampled_from(KINDS), st.integers(0, 7), st.integers(0, 3), st.booleans()),
    min_size=1,
    max_size=5,
)

_ONCE_IN_SIX = st.sampled_from([False] * 5 + [True])
_NOT_OWED = (Refusal(1, 13, "not owed"),)
_ANSWERS: st.SearchStrategy[Answer] = st.sampled_from(
    [*[None] * 6, (), (), (), _NOT_OWED, _NOT_OWED, Blamed("a bug")]
)
"""What `ingest` says to the reports of one turn."""

RARE = {
    "closed before its poll",
    "closed after it was handed on",
    "delivered before its poll",
    "delivered after it was handed on",
    "a leading part before its poll",
    "quarantined before its poll",
    "a quarantine leaves an alert from before it",
    "a quarantine leaves a closing",
    "two of one LSN",
    "superseded in flight",
    "delivered in flight",
    "refused",
    "a failure reported",
    "damage waits for an acknowledgement",
    "a doubt with notifications owed",
    *(f"a doubt in {state.name}" for state in (D.RESUMING, D.FOLLOWING, D.REPORTING)),
    *(
        f"{state.name} -{happened.name}-> {to.name}"
        for (state, happened), to in Deliverer.TRANSITIONS.items()
    ),
}


class DelivererMachine(RuleBasedStateMachine):
    # Over the examples of a run, for the test of the reach below.
    reached: ClassVar[Counter[str]] = Counter()

    def _reach(self, what: str) -> None:
        DelivererMachine.reached[what] += 1
        event(what)

    @initialize(fail_after=st.one_of(st.none(), st.none(), st.integers(0, 2)), first=_ENTRIES)
    def start(self, fail_after: int | None, first: list[Written]) -> None:
        self.sink, self.reports = MemorySink(), MemoryReports()
        self.script: list[list[Any]] = []
        self.source = ScriptedAuditSource(self.script)
        self.deliverer = Deliverer(self.source, self.sink, self.reports, WallClock())
        self.state = D.RESUMING
        self.unread: list[tuple[AuditPosition, AuditEntry]] = []
        self.told: list[AuditedNotification] = []  # every notification of the audit
        self.lines: list[tuple[AuditPosition, AuditedNotification]] = []  # the sink's
        self.owed: list[tuple[AuditPosition, AuditedNotification]] = []
        self.in_flight: list[NotificationName] = []
        self.frames: list[list[NotificationName]] = []
        self.answer: Answer = ()  # what `ingest` says to every report of a turn
        self.lsn = self.offset = 0
        self.damaged = self.damage_read = self.source_raises = self.doubted = False
        self.sink.fail_after = self.fail_after = fail_after
        self.audit_write(first)

    def _edge(self, happened: DE, to: D) -> None:
        self._reach(f"{self.state.name} -{happened.name}-> {to.name}")
        self.state = to

    @rule(entries=_ENTRIES)
    def audit_write(self, entries: list[Written]) -> None:
        def entry(kind: str, which: int, back: int, *, flag: bool) -> AuditEntry:
            check, group = CHECKS[which % 2], GROUPS[which // 2 % 2]
            here = [one for one in self.told if one.lsn == self.lsn]
            recent = self.told[-1 - back % len(self.told)] if self.told else None
            self.lsn += 1
            match kind:
                case "alert":
                    if flag and here and isinstance(here[-1], TransitionEntry):
                        # Another check or group of the sample before.
                        name = NotificationName(check, VERSION, group, self.lsn - 1)
                        if name not in map(name_of, here):
                            self._reach("two of one LSN")
                            self.lsn -= 1
                    to = Alert.State.FIRING if which < 4 else Alert.State.OK
                    return transition(self.lsn, to, check=check, group=group)
                case "removed":
                    return removal(self.lsn, check)
                case "delivered" if recent is not None:
                    name = name_of(recent)
                    ok = Alert.State.OK
                    one = Delivery(name, ok, 5_000, (), last=flag)
                    return DeliveredEntry(self.lsn, Delivered((one,)))
                case "quarantined" if recent is not None:
                    identity = f"{recent.check}@{VERSION}"
                    fact = CheckQuarantined(identity, recent.lsn, None, BROKEN, 5_000)
                    return CheckQuarantinedEntry(self.lsn, fact)
                case _:
                    return unowed(self.lsn)

        for index, (kind, which, back, flag) in enumerate(entries):
            made = entry(kind, which, back, flag=flag)
            self.unread.append(((self.offset, index), made))
            if isinstance(made, TransitionEntry | CheckRemovedEntry):
                self.told.append(made)
        self.offset += 10

    # What ends a run is drawn now and then, or most runs would end before there is a history.

    @precondition(lambda self: not self.damaged and not self.doubted)
    @rule(now=st.sampled_from([False, False, True]))
    def doubt(self, *, now: bool) -> None:
        """The next poll does not read to the end: what it read may not be all there is."""
        if not now:
            return
        self.source.doubts.append("an error (scripted)")
        self.doubted = True

    @precondition(lambda self: not self.damaged and not self.doubted)
    @rule(now=st.sampled_from([False, False, True]))
    def damage(self, *, now: bool) -> None:
        if not now:
            return
        self.source.problem_after = self.source.polled + 1
        self.damaged = True

    @precondition(lambda self: self.fail_after is None)
    @rule(n=st.integers(0, 9))
    def sink_fails(self, n: int) -> None:
        self.sink.fail_after = self.fail_after = n

    @precondition(lambda self: not self.source_raises)
    @rule(now=_ONCE_IN_SIX)
    def source_fails(self, *, now: bool) -> None:
        if not now:
            return
        self.source.raises = OSError(errno.EIO, "Input/output error")
        self.source_raises = True

    def _read(self, entries: list[tuple[AuditPosition, AuditEntry]]) -> None:
        """Bring `owed` up to date with `entries`."""
        new = [told for _, told in entries]

        def drop(what: str, gone: Sequence[AuditedNotification]) -> None:
            if any(told in new for told in gone):
                self._reach(f"{what} before its poll")
            if any(name_of(told) in self.in_flight for told in gone):
                self._reach(
                    "delivered in flight" if what == "delivered" else "superseded in flight"
                )
            self.owed = [(at, told) for at, told in self.owed if told not in gone]

        handed_on = [told for _, told in self.lines]
        for position, entry in entries:
            here = [told for _, told in self.owed]
            match entry:
                case TransitionEntry():
                    self.owed.append((position, entry))
                case CheckRemovedEntry(_, check):
                    if any(told.check == check for told in handed_on):
                        self._reach("closed after it was handed on")
                    drop("closed", [told for told in here if told.check == check])
                    self.owed.append((position, entry))
                case DeliveredEntry(_, Delivered((one,))):
                    named = [told for told in here if name_of(told) == one.name]
                    if one.last:
                        if one.name in map(name_of, handed_on):
                            self._reach("delivered after it was handed on")
                        drop("delivered", named)
                    elif any(told in new for told in named):
                        self._reach("a leading part before its poll")
                case CheckQuarantinedEntry(_, fact):
                    of_it = [told for told in here if f"{told.check}@{VERSION}" == fact.identity]
                    after = [told for told in of_it if told.lsn >= fact.failed_lsn]
                    alerts = [told for told in after if isinstance(told, TransitionEntry)]
                    if len(alerts) < len(after):
                        self._reach("a quarantine leaves a closing")
                    if len(after) < len(of_it):
                        self._reach("a quarantine leaves an alert from before it")
                    drop("quarantined", alerts)
                case _:
                    pass

    def _reports(self, names: list[NotificationName]) -> bool:
        """A try of a frame of `names`: whether it is acknowledged. Blamed, if it is."""
        self.reports.answers.append(self.answer)
        self.frames.append(names)
        if isinstance(self.answer, Blamed):
            raise self.answer
        return self.answer is not None

    def _hand_on(self) -> int:
        """All that is owed goes out, in order, up to the first the sink fails on."""
        names: list[NotificationName] = []
        for position, told in self.owed:
            self.lines.append((position, told))
            if self.fail_after == 0:
                self._reach("a failure reported")
                if not names or self._reports(names):
                    self._reports([name_of(told)])
                raise OSError
            if self.fail_after is not None:
                self.fail_after -= 1
            names.append(name_of(told))
        if names:
            self._edge(DE.TOLD, D.REPORTING)
            self.in_flight = names
        return len(names)

    def _settle(self) -> None:
        if self.in_flight and self._reports(self.in_flight):
            if self.answer:
                self._reach("refused")
            self.owed = [one for one in self.owed if name_of(one[1]) not in self.in_flight]
            self.in_flight = []
            self._edge(DE.ACKNOWLEDGED, D.FOLLOWING)

    def _polled(self) -> int:
        """What a poll does, and gives or raises, by the model."""
        if self.source_raises:
            raise OSError
        entries, self.unread = self.unread, []
        if not (self.damaged and self.damage_read):
            self.script.append(entries)
            self._read(entries)
        self.damage_read = self.damaged
        doubted, self.doubted = self.doubted, False
        if doubted:
            self._reach(f"a doubt in {self.state.name}")
            if self.owed and not self.in_flight:
                self._reach("a doubt with notifications owed")
        else:
            self._edge(DE.POLLED, D.REPORTING if self.in_flight else D.FOLLOWING)
        count = 0 if self.in_flight or doubted else self._hand_on()
        self._settle()
        if self.damaged and not self.owed and not self.in_flight:
            raise AuditDamaged
        if self.damaged and self.in_flight:
            self._reach("damage waits for an acknowledgement")
        return count

    @rule(answer=_ANSWERS)
    def poll(self, answer: Any) -> None:
        self.answer = answer
        if self.state in FINAL:
            event(f"refused poll in {self.state.name}")
            with pytest.raises(IllegalTransition):
                self.deliverer.poll()
            return
        try:
            count = self._polled()
        except (OSError, Blamed, AuditDamaged) as raised:
            self._edge(DE.FAILED, D.FAILED)
            # A sink that failed, and then a blamed report of it: either may be raised.
            with pytest.raises((type(raised), OSError)):
                self.deliverer.poll()
        else:
            assert self.deliverer.poll() == count

    @rule(entries=_ENTRIES, answer=_ANSWERS)
    def audit_write_and_poll(self, entries: list[Written], answer: Any) -> None:
        # What `deliver` lives through nearly always, so a rule of its own: more histories
        # have something handed on before the next write.
        self.audit_write(entries)
        self.poll(answer)

    @rule(waits=st.integers(0, 5), answer=_ANSWERS)
    def stop(self, waits: int, answer: Any) -> None:
        # More often with a portion in flight, or hardly a run would end with one.
        if waits > (2 if self.in_flight else 0):
            return
        self.answer = answer
        if self.state in FINAL:
            event(f"refused stop in {self.state.name}")
            with pytest.raises(IllegalTransition):
                self.deliverer.stop()
            return
        try:
            self._settle()
        except Blamed:
            self._edge(DE.FAILED, D.FAILED)
            with pytest.raises(Blamed):
                self.deliverer.stop()
            return
        self._edge(DE.STOP_ASKED, D.STOPPED)
        self.deliverer.stop()

    @invariant()
    def same(self) -> None:
        assert self.deliverer.state is self.state
        assert self.sink.lines == self.lines
        assert self.reports.told == self.frames
        positions = [position for position, _ in self.lines]
        assert positions == sorted(set(positions))  # each once, in order


DelivererMachine.TestCase.settings = settings(
    max_examples=examples(60),
    stateful_step_count=30,
    deadline=None,
    suppress_health_check=[HealthCheck.too_slow, HealthCheck.data_too_large],
)
test_the_deliverer_equals_its_model = DelivererMachine.TestCase


def test_the_machine_reaches_what_it_is_for() -> None:
    # The same examples at each run, so the reach is a fact about the rules above.
    DelivererMachine.reached.clear()
    fixed = settings(
        max_examples=800, stateful_step_count=30, deadline=None, derandomize=True, database=None
    )
    run_state_machine_as_test(DelivererMachine, settings=fixed)
    assert DelivererMachine.reached.keys() == RARE
