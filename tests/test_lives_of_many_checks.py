"""Random lives of a shard whose configs hold many checks, small and of the greatest size there
is: starts of several records, cut anywhere, over rolls, compaction and retention.

The machines (tests/test_definitions_machine.py, tests/test_checks_replay_machine.py) have a few
small checks, so each of their starts is one record. Here a start may write several, and one
write of the audit may take two records, and a cut may fall between any two of these.

The oracle is a fold of the audit, which is never deleted, by the rule of docs/adr/0086 written
again here, and stricter than what a reader asks: each definition cites the one in force, each
end is of it, and each redefinition has the end of what it replaced. By it are held what the
store says is in force, the newest end, what the log still has, and a second start on a copy.
"""

import contextlib
import itertools
import random
from collections import Counter
from collections.abc import Callable
from dataclasses import replace

import pytest

from gregoreo.facts.domain.audit import AuditEntry, CheckDefinedEntry, CheckRemovedEntry
from gregoreo.facts.domain.checks import Check, canonical
from gregoreo.facts.domain.checks.definition import CheckDefined
from gregoreo.facts.domain.events import Recorded
from gregoreo.facts.infrastructure.audit_codec import decode_audit_record
from gregoreo.facts.infrastructure.audit_log import AUDIT
from gregoreo.facts.infrastructure.medium import MemoryMedium, SimulatedCrash
from gregoreo.ingest.application import TimeSeriesStore
from gregoreo.ingest.application.config import Retention
from gregoreo.verify import verify_log
from tests.check_facts import AT
from tests.definitions_kept import Kept, records
from tests.sized_checks import sized
from tests.stores import compact_inline, copied, holds, open_test_store
from tests.test_retention import Clock

type Made = Callable[[], list[Check]]
type InForce = dict[str, CheckDefinedEntry]

TEMP = {"__name__": "temp"}
SMALL = [f"c{n:02}" for n in range(14)]
# Each life has the one or the other. Great ones leave much of a record empty; of medium ones a
# record is full, and then what the audit says of it is too long for one record there.
SIZED = {
    "great": ([f"great{n:02}" for n in range(12)], [700, 9_000, 16_000, 16_384], 0.6),
    "medium": ([f"medium{n:03}" for n in range(130)], [600, 650], 0.95),
}
LIVES = 24

REACHED = {
    "a start of one record",
    "a start of several",
    "a check removed",
    "a check redefined",
    "a cut before the first record of a start",
    "a cut between a record and its audit",
    "a cut between two records of one write of the audit",
    "a cut between two records of a start",
    "another config after a cut",
    "a compaction",
    "a definition in force that the log has no more",
}


def _drawn(rng: random.Random, kind: str) -> Made:
    """A config, made again for each start: a check keeps the state of its series."""
    names, sizes, share = SIZED[kind]
    small = [(name, rng.choice([1.0, 50.0, 99.0])) for name in SMALL if rng.random() < 0.6]
    others = [
        (name, rng.choice(sizes), rng.choice([0.5, 0.6, 0.7, 0.8, 0.9]))
        for name in names
        if rng.random() < share
    ]
    return lambda: [
        *(Check(name, TEMP, threshold) for name, threshold in small),
        *(sized(*each) for each in others),
    ]


def _in_force(made: Made) -> dict[str, bytes]:
    return {check.name: canonical(check) for check in made()}


def _folded(audit: list[AuditEntry]) -> tuple[InForce, int]:
    """The definitions in force and the newest end, by the audit alone."""
    in_force: InForce = {}
    newest_end = 0
    owed: tuple[int, str, str] | None = None  # the end that a redefinition has beside it
    assert [entry.lsn for entry in audit] == sorted(entry.lsn for entry in audit)
    for entry in audit:
        match entry:
            case CheckDefinedEntry(lsn, defined, cited):
                assert owed is None
                held = in_force.get(defined.check)
                assert cited == (() if held is None else (held.lsn,))
                if held is not None:
                    assert held.defined.version != defined.version
                    owed = lsn, defined.check, held.defined.version
                in_force[defined.check] = entry
            case CheckRemovedEntry(lsn, check, version, _):
                if owed is not None:
                    assert (lsn, check, version) == owed
                    owed = None
                    continue
                assert in_force.pop(check).defined.version == version
                assert lsn > newest_end
                newest_end = lsn
            case _:
                pass
    assert owed is None
    return in_force, newest_end


class Life:
    """One shard, by one seed."""

    def __init__(self, seed: int, reached: Counter[str]) -> None:
        self.rng, self.reached = random.Random(seed), reached
        self.kind = self.rng.choice(list(SIZED))
        self.medium, self.clock = MemoryMedium(), Clock(AT)
        self.size = self.rng.choice([512, 4_096, 70_000, 200_000])
        self.retention = Retention(self.rng.choice([3_000, 20_000]))

    def lived(self) -> None:
        with self._opened(self.medium, list):
            pass
        for _ in range(self.rng.randint(4, 9)):
            wanted = _drawn(self.rng, self.kind)
            if self.rng.random() < 0.6 and self._cut(wanted) and self.rng.random() < 0.5:
                wanted = _drawn(self.rng, self.kind)
                self.reached["another config after a cut"] += 1
            end = self._facts_end()
            with self._opened(self.medium, wanted) as store:
                self._note(end)
                self._goes_on(store)
                self._holds(store, wanted)
            self.clock.now += 1_000

    def _opened(self, medium: MemoryMedium, wanted: Made) -> TimeSeriesStore:
        return open_test_store(
            medium, wanted(), None, self.clock, segment_size=self.size, retention=self.retention
        )

    def _facts_end(self) -> int:
        """The LSN of the last record of a bundle that is retained."""
        return max((lsn for lsn, _, _ in records(self.medium)), default=-1)

    def _note(self, end: int) -> None:
        """What a start that nothing cut has written, after the record at `end`."""
        written = [facts for lsn, _, facts in records(self.medium) if lsn > end]
        if written:
            self.reached[f"a start of {'one record' if len(written) == 1 else 'several'}"] += 1
        for fact in itertools.chain(*written):
            if isinstance(fact.content, tuple):
                self.reached["a check removed"] += 1
            elif fact.cited:
                self.reached["a check redefined"] += 1

    def _cut(self, wanted: Made) -> bool:
        """The power goes at a write of a start, if it makes so many. Whether it did."""
        audited = len(Kept.of(self.medium).audited)
        self.medium.fail_after(self.rng.randint(1, 6), torn=self.rng.random() < 0.5)
        with contextlib.suppress(SimulatedCrash):
            self._opened(self.medium, wanted).close()
        cut = not self.medium.failure_pending
        self.medium = self.medium.crash()
        self.clock.now += 7
        if cut:
            self._note_cut(audited)
        return cut

    def _note_cut(self, before: int) -> None:
        [*_, last] = [each for each in self.medium.content(AUDIT) if isinstance(each, tuple)]
        found = Kept.of(self.medium)
        audited = {lsn for lsn, _ in found.audited}
        if last[0] and decode_audit_record(last[2])[0]:  # 0: the header
            where = "between two records of one write of the audit"
        elif {fact.lsn for fact in found.facts} - audited:
            where = "between a record and its audit"
        elif len(audited) == before:
            where = "before the first record of a start"
        else:
            where = "between two records of a start"
        self.reached[f"a cut {where}"] += 1

    def _goes_on(self, store: TimeSeriesStore) -> None:
        for _ in range(self.rng.randint(0, 12)):
            self.clock.now += self.rng.choice([100, 1_000])
            series = TEMP | {"host": self.rng.choice("abc")}
            store.append(series, self.clock.now, self.rng.choice([0.0, 60.0, 100.0]))
            store.roll_and_retain()
            if self.rng.random() < 0.2 and compact_inline(store) is not None:
                self.reached["a compaction"] += 1

    # --- what holds ----------------------------------------------------------------------------

    def _holds(self, store: TimeSeriesStore, wanted: Made) -> None:
        kept, now = Kept.of(self.medium), store.snapshot(1 << 40)
        in_force, newest_end = _folded(kept.audit)
        assert {name: one.defined.definition for name, one in in_force.items()} == _in_force(wanted)
        assert now.definitions == {
            name: Recorded(one.lsn, one.defined, context=one.context)
            for name, one in in_force.items()
        }
        assert now.newest_end == newest_end
        # What the log still has is what the audit said there, with what it cites.
        defined = {one.lsn: one for one in kept.audit if isinstance(one, CheckDefinedEntry)}
        for fact in kept.facts:
            if holds(fact, CheckDefined):
                one = defined[fact.lsn]
                assert (fact.event, fact.context) == (one.defined, one.context)
            else:
                [cited] = fact.context
                assert defined[cited].defined.identity == fact.event.identity
        verify_log(copied(self.medium), None)
        if any(one.lsn < min(kept.heads) for one in in_force.values()):
            self.reached["a definition in force that the log has no more"] += 1
        with self._opened(copied(self.medium), wanted) as again:
            # A start knows the newest samples of the segments it reads, the last two.
            assert replace(again.snapshot(1 << 40), newest_samples={}) == replace(
                now, newest_samples={}
            )


@pytest.mark.timelapse
def test_whatever_cuts_the_starts_of_many_checks_one_account_of_them_is_left() -> None:
    reached: Counter[str] = Counter()
    for seed in range(LIVES):
        print(f"seed {seed}")
        Life(seed, reached).lived()
    print(dict(sorted(reached.items())))
    assert reached.keys() == REACHED
