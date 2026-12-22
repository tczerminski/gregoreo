"""`deliver`'s two lifecycles, `Deliverer.State` and `Journal.Tail`, as explicit machines.

Each machine's transitions sit in one table inside its class
(`Deliverer.TRANSITIONS`, `Journal.TRANSITIONS`), stepped by the one
`step` of gregoreo/deliver/domain/lifecycle.py, which refuses any pair not
in the table (ADR 0048). Held here:

- the tables, literally, and their drawing in gregoreo/deliver/docs/lifecycle.md;
- every pair outside a table refused by `step`, and, where the public API
  can reach it, refused by the object with nothing changed (state, sink
  lines, the journal's bytes);
- every edge reached through the public API, asserted by a scripted walk;
- two equivalence machines, one per lifecycle, driving the real object
  through its public API against a reference model a few lines long, with
  the edges a run reached reported by `event()`.
"""

import errno
import os
import re
import shutil
import tempfile
from collections.abc import Callable, Sequence
from enum import Enum
from itertools import product
from pathlib import Path
from typing import Any, TypeIs, override
from unittest import mock

import pytest
from hypothesis import HealthCheck, event, settings
from hypothesis import strategies as st
from hypothesis.stateful import RuleBasedStateMachine, invariant, precondition

from gregoreo.deliver.adapters.journal.journal import Journal
from gregoreo.deliver.application.deliverer import AuditDamaged, Deliverer
from gregoreo.deliver.domain.lifecycle import IllegalTransition, step
from gregoreo.deliver.domain.owed import AuditedNotification, AuditPosition
from gregoreo.facts.domain import DropReason, Labels
from gregoreo.facts.domain.audit import AuditEntry, CheckRemovedEntry, DropCause, TransitionEntry
from gregoreo.facts.domain.checks.base import Alert, Cause
from tests.deliver_fakes import (
    JOURNAL_OPEN,
    MemorySink,
    ScriptedAuditSource,
    WriteFailure,
    removal,
    transition,
    unowed,
)
from tests.drawn_types import initialize, rule
from tests.hypothesis_profiles import examples
from tests.test_journal import UNICODE, line_of

ROOT = Path(__file__).resolve().parent.parent
D = Deliverer.State
DE = Deliverer.Event
J = Journal.Tail
JE = Journal.Event

DELIVERER_TABLE = {
    (D.RESUMING, DE.POLLED): D.FOLLOWING,
    (D.FOLLOWING, DE.POLLED): D.FOLLOWING,
    (D.RESUMING, DE.STOP_ASKED): D.STOPPED,
    (D.FOLLOWING, DE.STOP_ASKED): D.STOPPED,
    (D.RESUMING, DE.FAILED): D.FAILED,
    (D.FOLLOWING, DE.FAILED): D.FAILED,
}
JOURNAL_TABLE = {
    (J.TORN, JE.SEALED): J.COMPLETE,
    (J.EMPTY, JE.APPENDED): J.UNSYNCED,
    (J.COMPLETE, JE.APPENDED): J.UNSYNCED,
    (J.UNSYNCED, JE.SYNCED): J.COMPLETE,
}
FINAL = (D.STOPPED, D.FAILED)


def test_the_tables_are_exactly() -> None:
    assert dict(Deliverer.TRANSITIONS) == DELIVERER_TABLE
    assert dict(Journal.TRANSITIONS) == JOURNAL_TABLE
    assert set(Deliverer.State) == {D.RESUMING, D.FOLLOWING, D.STOPPED, D.FAILED}
    assert set(Deliverer.Event) == {DE.POLLED, DE.STOP_ASKED, DE.FAILED}
    assert set(Journal.Tail) == {J.EMPTY, J.COMPLETE, J.TORN, J.UNSYNCED}
    assert set(Journal.Event) == {JE.SEALED, JE.APPENDED, JE.SYNCED}


def test_step_follows_the_table() -> None:
    def follows[S, E](table: dict[tuple[S, E], S]) -> None:
        for (state, happened), after in table.items():
            assert step(table, state, happened) is after

    follows(DELIVERER_TABLE)
    follows(JOURNAL_TABLE)


# --- refusals ----------------------------------------------------------------------


def _stopped() -> tuple[Deliverer, ScriptedAuditSource, MemorySink]:
    source, sink = ScriptedAuditSource([[((10, 0), transition(1))]]), MemorySink()
    deliverer = Deliverer(source, sink)
    deliverer.stop()
    return deliverer, source, sink


def _failed() -> tuple[Deliverer, ScriptedAuditSource, MemorySink]:
    source = ScriptedAuditSource([[((10, 0), transition(1))], [((20, 0), removal(2))]])
    sink = MemorySink()
    sink.fail_after = 0
    deliverer = Deliverer(source, sink)
    with pytest.raises(OSError, match="Input/output error"):
        deliverer.poll()
    return deliverer, source, sink


def _fsync_failing_once() -> Callable[[int], None]:
    real = os.fsync
    calls: list[int] = []

    def fsync(fd: int) -> None:
        calls.append(fd)
        if len(calls) == 1:
            raise OSError(errno.EIO, "Input/output error")
        real(fd)

    return fsync


def test_every_pair_outside_a_table_is_refused_and_changes_nothing(tmp_path: Path) -> None:
    def refuses[S: Enum, E: Enum](
        table: dict[tuple[S, E], S], states: type[S], events: type[E]
    ) -> None:
        outside = [pair for pair in product(states, events) if pair not in table]
        assert outside
        for state, happened in outside:
            with pytest.raises(IllegalTransition) as refused:
                step(table, state, happened)
            assert state.name in str(refused.value)
            assert happened.name in str(refused.value)
            assert isinstance(refused.value, ValueError)

    refuses(DELIVERER_TABLE, Deliverer.State, Deliverer.Event)
    refuses(JOURNAL_TABLE, Journal.Tail, Journal.Event)

    # Through the public API: a final Deliverer refuses poll and stop, and
    # calls nothing (the source is not polled, the sink holds what it held).
    for make in (_stopped, _failed):
        deliverer, source, sink = make()
        state, polled, lines = deliverer.state, source.polled, list(sink.lines)
        for call in (deliverer.poll, deliverer.stop):
            with pytest.raises(IllegalTransition):
                call()
            assert (deliverer.state, source.polled, sink.lines) == (state, polled, lines)

    # A journal whose last line was never synced refuses the next line: no byte written.
    path = tmp_path / "journal"
    journal = Journal(path)
    journal.notify(transition(1), (10, 0))
    with (
        mock.patch.object(os, "fsync", _fsync_failing_once()),
        pytest.raises(OSError, match="Input/output error"),
    ):
        journal.notify(removal(2), (20, 0))
    assert journal.tail is J.UNSYNCED
    held = path.read_bytes()
    assert held == (line_of(transition(1), (10, 0)) + line_of(removal(2), (20, 0))).encode()
    with pytest.raises(IllegalTransition):
        journal.notify(transition(3), (30, 0))
    assert (journal.tail, path.read_bytes()) == (J.UNSYNCED, held)
    journal.close()


# --- the drawing -------------------------------------------------------------------

EDGE = re.compile(r"^\s*(\w+)\s*-->\s*(\w+)\s*:\s*(\w+)\s*$")


def test_the_diagrams_draw_exactly_the_tables() -> None:
    text = (ROOT / "gregoreo" / "deliver" / "docs" / "lifecycle.md").read_text(encoding="utf-8")
    blocks = re.findall(r"```mermaid\n(.*?)```", text, flags=re.DOTALL)
    drawn = []
    for block in blocks:
        arrows = [line for line in block.splitlines() if "-->" in line]
        edges = [EDGE.match(line) for line in arrows]
        matched = [m for m in edges if m is not None]
        assert len(matched) == len(arrows), arrows  # only `A --> B : EVENT`
        drawn.append(frozenset(m.groups() for m in matched))
    tables = [
        frozenset((s.name, t.name, e.name) for (s, e), t in table.items())
        for table in (DELIVERER_TABLE, JOURNAL_TABLE)
    ]
    assert sorted(drawn, key=sorted) == sorted(tables, key=sorted)


# --- reach -------------------------------------------------------------------------


def _state(deliverer: Deliverer) -> Deliverer.State:
    """The deliverer's state, read anew: a call may have moved it, which the
    type checker, narrowing by the assert before the call, can't see."""
    return deliverer.state


def test_every_edge_is_reached_through_the_public_api(tmp_path: Path) -> None:
    reached = set()

    # Deliverer: RESUMING -POLLED-> FOLLOWING -POLLED-> FOLLOWING -STOP_ASKED-> STOPPED.
    deliverer = Deliverer(ScriptedAuditSource([[((10, 0), transition(1))]]), MemorySink())
    assert _state(deliverer) is D.RESUMING
    deliverer.poll()
    assert _state(deliverer) is D.FOLLOWING
    reached.add((D.RESUMING, DE.POLLED))
    deliverer.poll()
    assert _state(deliverer) is D.FOLLOWING
    reached.add((D.FOLLOWING, DE.POLLED))
    deliverer.stop()
    assert _state(deliverer) is D.STOPPED
    reached.add((D.FOLLOWING, DE.STOP_ASKED))
    # RESUMING -STOP_ASKED-> STOPPED.
    deliverer = Deliverer(ScriptedAuditSource([]), MemorySink())
    deliverer.stop()
    assert _state(deliverer) is D.STOPPED
    reached.add((D.RESUMING, DE.STOP_ASKED))
    # RESUMING -FAILED-> FAILED: the first poll's sink fails.
    deliverer, _, _ = _failed()
    assert _state(deliverer) is D.FAILED
    reached.add((D.RESUMING, DE.FAILED))
    # RESUMING -POLLED-> FOLLOWING -FAILED-> FAILED: damage after the first poll.
    deliverer = Deliverer(ScriptedAuditSource([[((10, 0), transition(1))]], 1), MemorySink())
    with pytest.raises(AuditDamaged):
        deliverer.poll()
    assert _state(deliverer) is D.FAILED
    reached.add((D.FOLLOWING, DE.FAILED))
    assert reached == set(DELIVERER_TABLE)

    # Journal: the tail at each sync is UNSYNCED (APPENDED taken), COMPLETE after (SYNCED).
    journal_reached: set[tuple[Journal.Tail, Journal.Event]] = set()
    at_sync: list[Journal.Tail] = []
    holder: dict[str, Journal] = {}
    real = os.fsync

    def watching(fd: int) -> None:
        at_sync.append(holder["journal"].tail)
        real(fd)

    path = tmp_path / "journal"
    holder["journal"] = journal = Journal(path)
    assert journal.tail is J.EMPTY
    with mock.patch.object(os, "fsync", watching):
        journal.notify(transition(1), (10, 0))
    assert (at_sync[-1], journal.tail) == (J.UNSYNCED, J.COMPLETE)
    journal_reached |= {(J.EMPTY, JE.APPENDED), (J.UNSYNCED, JE.SYNCED)}
    with mock.patch.object(os, "fsync", watching):
        journal.notify(removal(2), (20, 0))
    assert (at_sync[-1], journal.tail) == (J.UNSYNCED, J.COMPLETE)
    journal_reached.add((J.COMPLETE, JE.APPENDED))
    journal.close()
    # TORN -SEALED-> COMPLETE, at open.
    path.write_bytes(path.read_bytes() + line_of(transition(3), (30, 0)).encode()[:9])
    journal = Journal(path)
    assert journal.tail is J.COMPLETE
    assert path.read_bytes().endswith(b"\n")
    journal_reached.add((J.TORN, JE.SEALED))
    journal.close()
    assert journal_reached == set(JOURNAL_TABLE)


# --- biased entries ----------------------------------------------------------------

NAMES = st.one_of(
    st.sampled_from(["host", "rack", "zażółć", "東京", "__name__"]), st.text(min_size=1)
)
VALUES = st.one_of(st.sampled_from(["", "a", "🔥", "\n", '"', "\\", "東京"]), st.text())
LABELS = st.one_of(
    st.just(Labels.of({})), st.dictionaries(NAMES, VALUES, max_size=3).map(Labels.of)
)
SAMPLE_VALUES = st.one_of(
    st.sampled_from([float("inf"), float("-inf"), 0.0, -0.0, 1e308, 5e-324, 0.95]),
    st.floats(allow_nan=False),
)
STATES = st.sampled_from(Alert.State)


KINDS = ("sample", "config", "dropped", "removed", "unowed")


@st.composite
def notifications(draw: st.DrawFn, kinds: Sequence[str] = KINDS) -> AuditEntry:
    """A transition of each cause, a removal, or an entry that is no notification."""
    lsn = draw(st.integers(0, 2**40))
    kind = draw(st.sampled_from(kinds))
    if kind == "unowed":
        return unowed(lsn)
    check = draw(st.sampled_from(["hot", "zażółć", ""]))
    if kind == "removed":
        return removal(lsn, check)
    group, to = draw(LABELS), draw(STATES)
    if kind == "sample":
        return transition(lsn, to, value=draw(SAMPLE_VALUES), series=draw(LABELS), group=group)
    if kind == "config":
        other = Alert.State.OK if to is Alert.State.FIRING else Alert.State.FIRING
        return TransitionEntry(lsn, check, "v", group, other, to, lsn, Cause.CONFIG, None, None)
    reason = draw(st.sampled_from(DropReason))
    note = "" if reason is DropReason.TTL else draw(VALUES)
    drop = DropCause(reason, note, draw(LABELS))
    return TransitionEntry(
        lsn, check, "v", group, Alert.State.FIRING, Alert.State.OK, lsn,
        Cause.SERIES_DROPPED, None, drop,
    )  # fmt: skip


def _is_notification(entry: AuditEntry) -> TypeIs[AuditedNotification]:
    return isinstance(entry, TransitionEntry | CheckRemovedEntry)


# --- the Deliverer's machine ---------------------------------------------------------


class DelivererMachine(RuleBasedStateMachine):
    """The real Deliverer over the fakes, against a model: state, `after`, the lines."""

    @initialize(
        held=st.one_of(st.none(), st.tuples(st.integers(0, 6), st.integers(0, 3))),
        fail_after=st.one_of(st.none(), st.integers(0, 2)),
        first=st.lists(notifications(), max_size=4),
    )
    def start(
        self, held: tuple[int, int] | None, fail_after: int | None, first: list[AuditEntry]
    ) -> None:
        # Writes land at offsets 0, 10, 20, ...; the sink may already hold one of them.
        held = None if held is None else (held[0] * 10, held[1])
        self.start_after = self.after = held
        self.lines: list[tuple[AuditPosition, AuditedNotification]] = (
            [] if held is None else [(held, removal(0))]
        )
        self.sink = MemorySink(self.lines)
        self.script: list[list[Any]] = []
        self.source = ScriptedAuditSource(self.script)
        self.deliverer = Deliverer(self.source, self.sink)
        self.state = D.RESUMING
        self.bucket: list[tuple[AuditPosition, AuditEntry]] = []
        self.offset = 0
        self.damaged = self.source_raises = False
        # A sink that fails from the start: its first poll is RESUMING -FAILED-> FAILED.
        self.sink.fail_after = self.fail_after = fail_after
        if first:
            self.audit_write(first)

    def _edge(self, happened: DE, to: D) -> None:
        event(f"deliverer: {self.state.name} -{happened.name}-> {to.name}")
        self.state = to

    @rule(entries=st.lists(notifications(), min_size=1, max_size=4))
    def audit_write(self, entries: list[AuditEntry]) -> None:
        self.bucket += [((self.offset, i), entry) for i, entry in enumerate(entries)]
        self.offset += 10

    @precondition(lambda self: not self.damaged)
    @rule()
    def damage(self) -> None:
        self.source.problem_after = self.source.polled + 1
        self.damaged = True

    @precondition(lambda self: self.fail_after is None)
    @rule(n=st.integers(0, 2))
    def sink_fails(self, n: int) -> None:
        self.sink.fail_after = self.fail_after = n

    @precondition(lambda self: not self.source_raises)
    @rule()
    def source_fails(self) -> None:
        self.source.raises = OSError(errno.EIO, "Input/output error")
        self.source_raises = True

    @rule()
    def poll(self) -> None:
        items, self.bucket = self.bucket, []
        if self.state in FINAL:
            event(f"deliverer: refused poll in {self.state.name}")
            with pytest.raises(IllegalTransition):
                self.deliverer.poll()
            return
        if self.source_raises:
            # The source raises before it hands out anything: fail-stop.
            self._edge(DE.FAILED, D.FAILED)
            with pytest.raises(OSError, match="Input/output error"):
                self.deliverer.poll()
            return
        self.script.append(items)
        count = 0
        raised: type[Exception] | None = None
        for position, entry in items:
            if not _is_notification(entry) or (self.after is not None and position <= self.after):
                continue
            self.lines.append((position, entry))
            if self.fail_after == 0:
                self.fail_after, raised = None, OSError
                break
            if self.fail_after is not None:
                self.fail_after -= 1
            self.after, count = position, count + 1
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

    @rule()
    def stop(self) -> None:
        if self.state in FINAL:
            event(f"deliverer: refused stop in {self.state.name}")
            with pytest.raises(IllegalTransition):
                self.deliverer.stop()
            return
        self._edge(DE.STOP_ASKED, D.STOPPED)
        self.deliverer.stop()

    @invariant()
    def same(self) -> None:
        assert self.deliverer.state is self.state
        assert self.sink.lines == self.lines
        new = [position for position, _ in self.lines[1 if self.start_after else 0 :]]
        assert new == sorted(set(new))
        assert self.start_after is None or all(p > self.start_after for p in new)


DelivererMachine.TestCase.settings = settings(
    max_examples=examples(60),
    stateful_step_count=30,
    deadline=None,
    suppress_health_check=[HealthCheck.too_slow, HealthCheck.data_too_large],
)
test_the_deliverer_equals_its_model = DelivererMachine.TestCase


# --- the Journal's machine -----------------------------------------------------------

HELD = line_of(transition(1, series=UNICODE), (5, 0)).encode()
TORN_FROM = line_of(transition(2, series=UNICODE), (6, 0)).encode()


class JournalMachine(RuleBasedStateMachine):
    """The real Journal on a file, against a model: its tail, the file's bytes."""

    def __init__(self) -> None:
        super().__init__()
        self.directory = Path(tempfile.mkdtemp())
        self.failing = False
        self.writes = WriteFailure()
        real = os.fsync

        def fsync(fd: int) -> None:
            if self.failing:
                self.failing = False
                raise OSError(errno.EIO, "Input/output error")
            real(fd)

        self.patch = mock.patch.object(os, "fsync", fsync)
        self.patch.start()
        self.open_patch = mock.patch(JOURNAL_OPEN, self.writes.open, create=True)
        self.open_patch.start()

    @override
    def teardown(self) -> None:
        self.patch.stop()
        self.open_patch.stop()
        if hasattr(self, "journal"):
            self.journal.close()
        shutil.rmtree(self.directory)

    @initialize(
        start=st.sampled_from(["missing", "empty", "whole", "torn"]),
        cut=st.integers(1, len(TORN_FROM) - 1),
    )
    def begin(self, start: str, cut: int) -> None:
        self.path = self.directory / "journal"
        initial = {
            "missing": None,
            "empty": b"",
            "whole": HELD,
            "torn": HELD + TORN_FROM[:cut],
        }[start]
        if initial is not None:
            self.path.write_bytes(initial)
        self.bytes = initial or b""
        self.last = None if start in ("missing", "empty") else (5, 0)
        if start == "torn" and cut == len(TORN_FROM) - 1:
            self.last = (6, 0)  # the whole object, only its newline missing
        self.offset = 10
        self.journal = Journal(self.path)
        if start == "torn":
            event("journal: TORN -SEALED-> COMPLETE")
            self.bytes += b"\n"
        self.tail = J.EMPTY if not self.bytes else J.COMPLETE

    def _edge(self, happened: JE, to: J) -> None:
        event(f"journal: {self.tail.name} -{happened.name}-> {to.name}")
        self.tail = to

    def _notify(self, entry: TransitionEntry | CheckRemovedEntry, fails: str | None) -> None:
        position = (self.offset, 0)
        self.offset += 10
        if self.tail is J.UNSYNCED:
            event("journal: refused APPENDED in UNSYNCED")
            with pytest.raises(IllegalTransition):
                self.journal.notify(entry, position)
            return
        self._edge(JE.APPENDED, J.UNSYNCED)
        self.failing = fails == "sync"
        self.writes.armed = fails == "write"
        if fails is not None:
            event(f"journal: the {fails} fails")
            with pytest.raises(
                OSError, match=os.strerror(errno.EIO if fails == "sync" else errno.ENOSPC)
            ):
                self.journal.notify(entry, position)
        else:
            self.journal.notify(entry, position)
            self._edge(JE.SYNCED, J.COMPLETE)
        if fails == "write":
            self.bytes += self.writes.written  # half a line: no notification
        else:
            self.bytes += line_of(entry, position).encode()
            self.last = position

    @rule(entry=notifications(KINDS[:-1]))
    def notify(self, entry: AuditedNotification) -> None:
        self._notify(entry, None)

    @rule(entry=notifications(KINDS[:-1]))
    def notify_and_the_sync_fails(self, entry: AuditedNotification) -> None:
        self._notify(entry, "sync")
        self.failing = False

    @rule(entry=notifications(KINDS[:-1]))
    def notify_and_the_write_fails(self, entry: AuditedNotification) -> None:
        self._notify(entry, "write")
        self.writes.armed = False

    @rule()
    def reopen(self) -> None:
        self.journal.close()
        self.journal = Journal(self.path)
        if self.bytes and not self.bytes.endswith(b"\n"):
            event("journal: TORN -SEALED-> COMPLETE (a write that failed)")
            self.bytes += b"\n"
        self.tail = J.EMPTY if not self.bytes else J.COMPLETE
        assert self.journal.last_position() == self.last

    @invariant()
    def same(self) -> None:
        assert self.journal.tail is self.tail
        raw = self.path.read_bytes()
        assert raw == self.bytes
        # Never glued onto a torn line: the file ends a line, but after a
        # write that failed partway, which only a reopen seals.
        assert raw == b"" or raw.endswith(b"\n") or self.tail is J.UNSYNCED


JournalMachine.TestCase.settings = settings(
    max_examples=examples(40),
    stateful_step_count=25,
    deadline=None,
    suppress_health_check=[HealthCheck.too_slow, HealthCheck.data_too_large],
)
test_the_journal_equals_its_model = JournalMachine.TestCase
