"""The real `Deliverer` over the fakes of its ports, against a model, at every step.

The audit is written at random: alerts, removals, a `Delivered` that names some of them, a
quarantine, entries of no notification. Its LSNs go up, as in every audit, and entries of
one write share its offset. Polls, damage, a sink or a source that fails and a stop come in
between. The sink may hold a position from before.

The model is the rule in words. A poll takes the entries written since the last one, in
order. A notification among them is to go out, unless a later one of them closes its check
in that version, delivers it whole by its name, or quarantines the check at or before it.
What lies at or before the sink's first position does not go out. The state is the table's
(tests/test_lifecycle.py).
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
from tests.audit_entries import name_of
from tests.deliver_fakes import (
    VERSION,
    MemorySink,
    ScriptedAuditSource,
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
    "at or before the sink's first position",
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

    @initialize(
        held=st.one_of(st.none(), st.tuples(st.integers(0, 6), st.integers(0, 3))),
        fail_after=st.one_of(st.none(), st.none(), st.integers(0, 2)),
        first=_ENTRIES,
    )
    def start(
        self, held: tuple[int, int] | None, fail_after: int | None, first: list[Written]
    ) -> None:
        # Writes land at offsets 0, 10, 20, ...; the sink may hold a position among them.
        self.after = None if held is None else (held[0] * 10, held[1])
        self.lines: list[tuple[AuditPosition, AuditedNotification]] = (
            [] if self.after is None else [(self.after, removal(0))]
        )
        self.sink = MemorySink(self.lines)
        self.script: list[list[Any]] = []
        self.source = ScriptedAuditSource(self.script)
        self.deliverer = Deliverer(self.source, self.sink)
        self.state = D.RESUMING
        self.unread: list[tuple[AuditPosition, AuditEntry]] = []
        self.told: list[AuditedNotification] = []  # every notification of the audit
        self.lsn = self.offset = 0
        self.damaged = self.source_raises = False
        # A sink that fails from the start: its first poll is RESUMING -FAILED-> FAILED.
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

    # What ends a run is drawn once in six, or most runs would end before there is a history.

    @precondition(lambda self: not self.damaged)
    @rule(now=_ONCE_IN_SIX)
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

    def _to_go_out(
        self, entries: list[tuple[AuditPosition, AuditEntry]]
    ) -> list[tuple[AuditPosition, AuditedNotification]]:
        """What of `entries` is still owed once all of them are known."""
        left: list[tuple[AuditPosition, AuditedNotification]] = []

        def drop(what: str, gone: Sequence[AuditedNotification]) -> None:
            if gone:
                self._reach(f"{what} before its poll")
            left[:] = [(at, told) for at, told in left if told not in gone]

        handed_on = [told for _, told in self.lines]
        for position, entry in entries:
            here = [told for _, told in left]
            match entry:
                case TransitionEntry():
                    left.append((position, entry))
                case CheckRemovedEntry(_, check):
                    if any(told.check == check for told in handed_on):
                        self._reach("closed after it was handed on")
                    drop("closed", [told for told in here if told.check == check])
                    left.append((position, entry))
                case DeliveredEntry(_, Delivered((one,))):
                    named = [told for told in here if name_of(told) == one.name]
                    if one.last:
                        if one.name in map(name_of, handed_on):
                            self._reach("delivered after it was handed on")
                        drop("delivered", named)
                    elif named:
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
        out = [(at, told) for at, told in left if self.after is None or at > self.after]
        if len(out) < len(left):
            self._reach("at or before the sink's first position")
        return out

    @rule()
    def poll(self) -> None:
        if self.state in FINAL:
            event(f"refused poll in {self.state.name}")
            with pytest.raises(IllegalTransition):
                self.deliverer.poll()
            return
        if self.source_raises:
            # The source raises before it hands out anything: fail-stop.
            self._edge(DE.FAILED, D.FAILED)
            with pytest.raises(OSError, match="Input/output error"):
                self.deliverer.poll()
            return
        entries, self.unread = self.unread, []
        self.script.append(entries)
        count = 0
        raised: type[Exception] | None = None
        for position, told in self._to_go_out(entries):
            self.lines.append((position, told))
            if self.fail_after == 0:
                self.fail_after, raised = None, OSError
                break
            if self.fail_after is not None:
                self.fail_after -= 1
            count += 1
        if raised is None:
            self._edge(DE.POLLED, D.FOLLOWING)
            if self.damaged:
                raised = AuditDamaged
        if raised is not None:
            self._edge(DE.FAILED, D.FAILED)
            with pytest.raises(raised):
                self.deliverer.poll()
        else:
            assert self.deliverer.poll() == count

    @rule(entries=_ENTRIES)
    def audit_write_and_poll(self, entries: list[Written]) -> None:
        # What `deliver` lives through nearly always, so a rule of its own: more histories
        # have something handed on before the next write.
        self.audit_write(entries)
        self.poll()

    @rule(now=_ONCE_IN_SIX)
    def stop(self, *, now: bool) -> None:
        if not now:
            return
        if self.state in FINAL:
            event(f"refused stop in {self.state.name}")
            with pytest.raises(IllegalTransition):
                self.deliverer.stop()
            return
        self._edge(DE.STOP_ASKED, D.STOPPED)
        self.deliverer.stop()

    @invariant()
    def same(self) -> None:
        assert self.deliverer.state is self.state
        assert self.sink.lines == self.lines
        new = [position for position, _ in self.lines[1 if self.after else 0 :]]
        assert new == sorted(set(new))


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
        max_examples=300, stateful_step_count=30, deadline=None, derandomize=True, database=None
    )
    run_state_machine_as_test(DelivererMachine, settings=fixed)
    assert DelivererMachine.reached.keys() == RARE
