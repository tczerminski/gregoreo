"""The definitions `ingest` holds, against a model, whatever happens to the log
(docs/adr/0085, docs/adr/0086).

After every step four accounts of the definitions in force are one: the live store's, a
restart's on a copy of its files (the hot tail and a snapshot), a fold of the whole retained
log, and a fold of the audit. The folds are tests/definitions_kept.py, which knows the rule
and no store. The model says which facts each start writes.
"""

import contextlib
import hashlib
from typing import override

import pytest
from hypothesis import event, settings
from hypothesis import strategies as st
from hypothesis.control import currently_in_test_context
from hypothesis.stateful import RuleBasedStateMachine, invariant

from gregoreo.facts.domain.checks import Check
from gregoreo.facts.domain.checks import check as check_module
from gregoreo.facts.domain.checks.definition import CheckDefined, CheckRemoved
from gregoreo.facts.infrastructure.medium import MemoryMedium, SimulatedCrash
from gregoreo.ingest.application import TimeSeriesStore
from gregoreo.ingest.application.config import Retention
from tests.check_facts import (
    AT,
    CPU_80,
    CPU_80_IDENTITY,
    CPU_90,
    CPU_90_IDENTITY,
    UP,
    UP_IDENTITY,
)
from tests.definitions_kept import Fact, Kept, cpu, up
from tests.drawn_types import initialize, rule
from tests.medium_tools import files
from tests.stores import compact_inline, copied, open_test_store
from tests.test_retention import Clock

SERIES = {"__name__": "up", "job": "node"}
SECOND = 1_000

# The checks a config asks for: three definitions of two names, by the semantics
# implemented (1) or by another release's (2). The identities of the second are the sha256
# of the same bytes with a 2, by hand.
_BYTES = {
    1: {"up": UP, "cpu 90": CPU_90, "cpu 80": CPU_80},
    2: {
        "up": UP.replace(b'"semantics":1', b'"semantics":2'),
        "cpu 90": CPU_90.replace(b'"semantics":1', b'"semantics":2'),
        "cpu 80": CPU_80.replace(b'"semantics":1', b'"semantics":2'),
    },
}
_IDENTITY = {
    1: {"up": UP_IDENTITY, "cpu 90": CPU_90_IDENTITY, "cpu 80": CPU_80_IDENTITY},
    2: {
        "up": "up@2be3050b576fb57c",
        "cpu 90": "cpu_high@7ddc267be85c1351",
        "cpu 80": "cpu_high@0d8bccb86756b3f4",
    },
}
_CONFIGS = [
    (),
    ("up",),
    ("cpu 90",),
    ("cpu 80",),
    ("up", "cpu 90"),
    ("cpu 80", "up"),
]


def version_of(definition: bytes) -> str:
    return hashlib.sha256(definition).hexdigest()[:16]


class HeldDefinitionsMachine(RuleBasedStateMachine):
    """A live store whose config changes, that rolls, compacts and forgets, and crashes."""

    def __init__(self) -> None:
        super().__init__()
        self.medium = MemoryMedium()
        self.clock = Clock(AT)
        self.release = 1
        self.asked: tuple[str, ...] = ()
        self.store: TimeSeriesStore | None = None
        # The model: the bytes and the LSN of each definition in force, by name.
        self.model: dict[str, tuple[bytes, int]] = {}
        self.patched = pytest.MonkeyPatch()

    # --- the store, and what a start must write ----------------------------------------------

    def _opened(self, medium: MemoryMedium) -> TimeSeriesStore:
        self.patched.setattr(check_module, "EVALUATION_SEMANTICS", self.release)
        checks: dict[str, Check] = {"up": up(), "cpu 90": cpu(90.0), "cpu 80": cpu(80.0)}
        return open_test_store(
            medium,
            [checks[name] for name in self.asked],
            None,
            self.clock,
            segment_size=512,
            retention=Retention(30 * SECOND),
        )

    def _wanted(self) -> dict[str, bytes]:
        """The definitions the config asks for, by name, ascending."""
        found = {self._name(asked): _BYTES[self.release][asked] for asked in self.asked}
        return dict(sorted(found.items()))

    @staticmethod
    def _name(asked: str) -> str:
        return _IDENTITY[1][asked].partition("@")[0]

    def _start(self) -> None:
        """A start that nothing cuts short, and the facts it must write, to the last one."""
        before = Kept.of(self.medium) if self.medium.names() else None
        facts: list[Fact] = before.facts if before else []
        audited = before.audited if before else []
        wanted, now = self._wanted(), self.clock.now
        gone = [name for name in sorted(self.model) if name not in wanted]
        came = [n for n, one in wanted.items() if n not in self.model or self.model[n][0] != one]
        self.store = self._opened(self.medium)
        after = Kept.of(self.medium)
        new = after.facts[len(facts) :]
        assert after.facts[: len(facts)] == facts
        assert [(e.event, e.context) for e in new] == [
            *(
                (CheckRemoved(name, version_of(self.model[name][0]), now), (self.model[name][1],))
                for name in gone
            ),
            *(
                (
                    CheckDefined.of(wanted[name], now),
                    tuple(self.model[name][1:]) if name in self.model else (),
                )
                for name in came
            ),
        ]
        # The audit had all but what a crash came before; each fact is in it once.
        assert after.audited[: len(audited)] == audited
        assert [one for one in after.audited if one[0] >= after.first.lsn] == after.said
        self._count(gone, came)
        for name in gone:
            del self.model[name]
        for entry in new[len(gone) :]:
            self.model[entry.event.check] = (wanted[entry.event.check], entry.lsn)

    def _count(self, gone: list[str], came: list[str]) -> None:
        if not currently_in_test_context():
            return
        event(f"a start writes {len(gone)} removals and {len(came)} definitions")
        if any(name in self.model for name in came):
            event("a start redefines a check")

    # --- rules -------------------------------------------------------------------------------

    @initialize(config=st.sampled_from(_CONFIGS))
    def first(self, config: tuple[str, ...]) -> None:
        self.asked = config
        self._start()

    @rule(config=st.sampled_from(_CONFIGS), release=st.sampled_from([1, 1, 1, 2]))
    def restart(self, config: tuple[str, ...], release: int) -> None:
        self._stop()
        self.clock.now += 1
        self.asked, self.release = config, release
        self._start()

    @rule(
        config=st.sampled_from(_CONFIGS),
        write=st.integers(1, 8),
        torn=st.booleans(),
        same=st.booleans(),
    )
    def crash_during_a_start(
        self, config: tuple[str, ...], write: int, *, torn: bool, same: bool
    ) -> None:
        """The start is cut at a write, and the next has the same config or the one before."""
        self._stop()
        self.clock.now += 1
        old, self.asked = self.asked, config
        self.medium.fail_after(write, torn=torn)
        with contextlib.suppress(SimulatedCrash):
            self._opened(self.medium).close()
        self.medium = self.medium.crash()
        left = Kept.of(self.medium)
        cut = {name: (e.event.definition, e.lsn) for name, e in left.in_force.items()}
        if cut != self.model:  # what a start writes here is one record, so all of it
            assert {name: definition for name, (definition, _) in cut.items()} == self._wanted()
            if currently_in_test_context():
                event("a crash left what a start wrote")
        self.model = cut
        self.clock.now += 1
        if not same:
            self.asked = old
        self._start()

    @rule(samples=st.integers(1, 12))
    def report(self, samples: int) -> None:
        for _ in range(samples):
            self.clock.now += SECOND
            self._live().append(SERIES, self.clock.now, 0.25)
        self._live().roll_and_retain()

    @rule()
    def compact(self) -> None:
        compact_inline(self._live())

    @rule()
    def forget(self) -> None:
        """Every closed segment but the newest is past the TTL."""
        for _ in range(2):  # as the newest one stays whatever its age
            self.clock.now += 31 * SECOND
            self.report(12)

    # --- the four accounts -------------------------------------------------------------------

    @invariant()
    def every_account_is_one(self) -> None:
        if self.store is None:
            return  # nothing started yet
        live = self.store.snapshot(1 << 40).definitions
        assert {n: (e.event.definition, e.lsn) for n, e in live.items()} == self.model
        assert {name: entry.event.definition for name, entry in live.items()} == self._wanted()
        kept = Kept.of(self.medium)
        assert kept.in_force == live
        assert kept.in_force_by_audit == live
        again = copied(self.medium)
        before = files(again)
        with self._opened(again) as restarted:
            assert restarted.snapshot(1 << 40).definitions == live
        assert files(again) == before  # nothing changed, so nothing is written
        if currently_in_test_context() and any(e.lsn < kept.first.lsn for e in live.values()):
            event("a definition in force is older than the log")

    def _live(self) -> TimeSeriesStore:
        assert self.store is not None
        return self.store

    def _stop(self) -> None:
        self._live().close()
        self.medium = self.medium.crash()

    @override
    def teardown(self) -> None:
        if self.store is not None:
            self.store.close()
        self.patched.undo()


TestHeldDefinitions = HeldDefinitionsMachine.TestCase
TestHeldDefinitions.settings = settings(max_examples=60, stateful_step_count=20, deadline=None)


def test_the_machine_s_rules_in_the_order_that_meets_every_part() -> None:
    # What a random run may miss: a definition left by a crash and then not asked for, another
    # release and back, and a definition that outlives its record.
    machine = HeldDefinitionsMachine()

    def step() -> None:
        machine.every_account_is_one()

    machine.first(("up",))
    step()
    machine.crash_during_a_start(("up", "cpu 90"), 2, torn=False, same=True)
    step()
    machine.crash_during_a_start(("cpu 80", "up"), 3, torn=False, same=False)
    step()
    machine.report(12)
    step()
    machine.compact()
    step()
    machine.restart(("up", "cpu 90"), 2)
    step()
    machine.restart(("up", "cpu 90"), 1)
    step()
    for _ in range(4):
        machine.report(12)
        machine.forget()
        step()
    assert Kept.of(machine.medium).facts == []
    machine.restart(("cpu 80",), 1)
    step()
    machine.restart((), 1)
    step()
    machine.restart(("cpu 80",), 1)
    step()
    machine.teardown()
