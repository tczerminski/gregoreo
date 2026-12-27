"""A start brings checks, and one of them raises as it warms up.

Its definition and its quarantine are in two records. Between them the check is in force, and
nothing says that it is out. If the audit has the definition by then and the process ends, the
next start may find the check well, and what it announces at the definition's LSN comes too
late for an audit that has that LSN: `ingest` owes an alert that nobody is told of. So the
quarantines are written right after the record with the definitions they are about, before the
next record, and the audit gets them all, with what the definitions decided, in one write.

Each start here is cut at every write, and at every system call of a disk, and the next has
the same checks, which no longer raise.
"""

from collections import Counter
from collections.abc import Iterable, Mapping
from contextlib import suppress
from dataclasses import dataclass, field
from pathlib import Path
from typing import override

import pytest

from gregoreo.facts.domain import CheckDefined, CheckQuarantined, CheckRemoved, Sample
from gregoreo.facts.domain.audit import (
    AuditEntry,
    CheckDefinedEntry,
    CheckQuarantinedEntry,
    CheckRemovedEntry,
    TransitionEntry,
)
from gregoreo.facts.domain.checks import Check
from gregoreo.facts.domain.checks.series_state import SeriesState
from gregoreo.facts.infrastructure.disk_medium import DiskMedium
from gregoreo.facts.infrastructure.medium import Medium, MemoryMedium, SimulatedCrash
from gregoreo.facts.infrastructure.segments import base_of
from gregoreo.ingest.application import TimeSeriesStore
from tests.definitions_kept import Kept
from tests.disk_faults import CachingOps, Unsynced
from tests.medium_tools import files
from tests.owed_tools import handed_on, in_audit, in_store
from tests.sized_checks import matcher_for
from tests.stores import audit_writes, copied, open_test_store

CPU = {"__name__": "cpu"}
type Config = dict[str, float]  # name -> threshold


class _Raises(Check):
    """Raises at every sample over its threshold: at the one it would fire on."""

    @override
    def evaluate(self, current: SeriesState.Variant, sample: Sample) -> SeriesState.Variant:
        if sample.value > self.threshold:
            raise ValueError("no sample is good enough")
        return super().evaluate(current, sample)


def _checks(
    config: Config, raising: Iterable[str] = (), series: Mapping[str, str] = CPU
) -> list[Check]:
    return [
        (_Raises if name in raising else Check)(name, series, threshold, independent_by=["host"])
        for name, threshold in config.items()
    ]


# What makes a definition the greatest there may be: 16,384 bytes, so a record holds three.
WIDE = matcher_for(16_384, lambda matcher: Check("a", matcher, 0.5, independent_by=["host"]))


def _open(medium: Medium, checks: list[Check], at: int = 7) -> TimeSeriesStore:
    return open_test_store(medium, checks, None, lambda: at)


@dataclass(frozen=True)
class Start:
    """A start to cut: the checks before it, those it brings, and those that raise in it. Every
    check fires for host a, which is at 1.0, and none for host b. `series`: what they match."""

    before: Config
    config: Config
    raising: frozenset[str]
    series: Mapping[str, str] = field(default_factory=lambda: CPU)

    def seed(self, medium: Medium) -> None:
        with _open(medium, _checks(self.before, series=self.series)) as store:
            hosts = {"a": 1.0, "b": 0.1}
            store.append_batch(
                [({**self.series, "host": host}, 1, value) for host, value in hosts.items()]
            )

    def run(self, medium: Medium) -> None:
        _open(medium, self.checks(self.raising)).close()

    def checks(self, raising: Iterable[str] = ()) -> list[Check]:
        """Those it brings, well but for the ones that raise."""
        return _checks(self.config, raising, self.series)


FOUR = dict.fromkeys("abcd", 0.5)
ALL_IN_ONE = "one redefined, one new, and a removal"
TWO_RECORDS = "the same, in two records"
STARTS = {
    "a new one": Start({}, FOUR, frozenset("a")),
    "two new ones": Start({}, FOUR, frozenset("ac")),
    "one redefined, its alert open": Start({"a": 0.4, "b": 0.4}, FOUR, frozenset("a")),
    ALL_IN_ONE: Start({"a": 0.4, "z": 0.4}, FOUR, frozenset("ad")),
    TWO_RECORDS: Start({"a": 0.4, "z": 0.4}, FOUR, frozenset("ad"), WIDE),
}
starts = pytest.mark.parametrize("start", STARTS.values(), ids=STARTS)


def _said(medium: MemoryMedium | DiskMedium) -> tuple[set[str], set[str]]:
    """The identities that the log defines, and those that it quarantines."""
    events = [recorded.event for recorded in Kept.of(medium).events]
    return (
        {event.identity for event in events if isinstance(event, CheckDefined)},
        {event.identity for event in events if isinstance(event, CheckQuarantined)},
    )


def _agree(medium: MemoryMedium | DiskMedium, start: Start, out: set[str], when: str) -> None:
    """After a start whose checks do not raise: the audit has what `ingest` owes, and that is
    the alert of each check that no fact says is out."""
    with _open(medium, start.checks(), at=8) as store:
        owed = in_store(store)
        read = copied(medium) if isinstance(medium, MemoryMedium) else medium
        assert in_audit(read) == handed_on(read) == owed, when
        firing = {name.identity for name in owed if name.group is not None}
    assert firing == {check.identity for check in start.checks()} - out, when


def _between(start: Start, defined: set[str], out: set[str]) -> bool:
    """Whether the log has the definition of a check that raised, and not its quarantine."""
    raised = {c.identity for c in start.checks() if c.name in start.raising}
    return bool(raised & defined - out)


@starts
def test_a_start_cut_at_any_write_and_a_check_well_again_owe_what_the_audit_says(
    start: Start,
) -> None:
    seed = MemoryMedium()
    start.seed(seed)
    reached: Counter[bool] = Counter()
    n, crashed = 0, True
    while crashed:
        n += 1
        for torn in (False, True):
            medium = copied(seed)
            medium.fail_after(n, torn=torn)
            try:
                start.run(medium)
            except SimulatedCrash:
                pass
            else:
                assert medium.failure_pending, f"the start went on after its crash at write {n}"
                crashed = False
            medium = medium.crash()
            defined, out = _said(medium)
            reached[_between(start, defined, out)] += 1
            when = f"write {n}{', torn' if torn else ''}"
            _agree(medium, start, out, when)
            medium = medium.crash()
            settled = files(medium)
            _agree(medium, start, out, f"{when}, and one more start")
            assert files(medium) == settled, when
    assert set(reached) == {False, True}, "no cut left a definition without its quarantine"


@pytest.mark.parametrize(
    "start",
    [
        pytest.param(start, id=name, marks=() if name == ALL_IN_ONE else pytest.mark.timelapse)
        for name, start in STARTS.items()
    ],
)
def test_a_power_cut_at_any_call_and_a_check_well_again_owe_what_the_audit_says(
    start: Start, tmp_path: Path
) -> None:
    seed = tmp_path / "seed"
    seed.mkdir()
    with DiskMedium(seed, base_of) as medium:
        start.seed(medium)
    reached: Counter[bool] = Counter()
    n, crashed = 0, True
    while crashed:
        n += 1
        # Torn, and with every page written back; or clean, with only what was synced: the
        # two ends of what a cut leaves.
        for torn in (False, True):
            ops = CachingOps(tmp_path / f"{n}-{torn}", seed=seed)
            ops.fail_after(n, torn=torn)
            try:
                with DiskMedium(ops.root, base_of, ops=ops) as medium:
                    start.run(medium)
            except OSError:
                assert not ops.failure_pending
            else:
                assert ops.failure_pending, f"the start went on after its cut at call {n}"
                crashed = False
            root = ops.crash(writeback=torn)
            when = f"call {n}{', torn' if torn else ''}"
            with DiskMedium(root, base_of, ops=Unsynced()) as medium:
                defined, out = _said(medium)
                reached[_between(start, defined, out)] += 1
                _agree(medium, start, out, when)
            with DiskMedium(root, base_of, ops=Unsynced()) as medium:
                _agree(medium, start, out, f"{when}, and one more start")
    assert set(reached) == {False, True}, "no cut left a definition without its quarantine"


@starts
def test_a_start_cut_and_begun_again_cut_too_leaves_the_two_equal(start: Start) -> None:
    """The check raises in both starts. The second finds the definition of the first in the log,
    perhaps with no quarantine and in no audit: it is a definition like those the start writes,
    so its quarantine is due before the next record, and in one write of the audit with it."""

    def _cut(medium: MemoryMedium, write: int) -> tuple[MemoryMedium, bool]:
        medium.fail_after(write)
        with suppress(SimulatedCrash):
            start.run(medium)
        return medium.crash(), not medium.failure_pending

    def _facts(medium: MemoryMedium) -> list[tuple[int, str]]:
        kinds = CheckDefined | CheckRemoved | CheckQuarantined
        found = Kept.of(medium).events
        return [(r.lsn, r.event.identity) for r in found if isinstance(r.event, kinds)]

    seed = MemoryMedium()
    start.seed(seed)
    whole, _ = _cut(copied(seed), 1_000)
    first, cut = 0, True
    while cut:
        first += 1
        begun, cut = _cut(copied(seed), first)
        again, second, facts = True, 0, _facts(begun)
        while again:
            second += 1
            medium, again = _cut(copied(begun), second)
            facts = _facts(medium)
            assert facts == _facts(whole)[: len(facts)], (first, second)
            _agree(medium, start, _said(medium)[1], f"write {first}, then write {second}")
        assert facts == _facts(whole), first


# --- the order of a start's facts ------------------------------------------------------------

type _Said = list[tuple[str, str]]  # (the kind, the check) of each fact or entry


def _told(data: Path, start: Start) -> tuple[_Said, list[_Said]]:
    """The facts of the checks that the start writes, by LSN, and its writes to the audit. An
    entry is at the LSN of the fact it is of, the entries are in the order of the LSNs, and
    they are of the facts that the audit lacked."""
    kinds = {CheckDefined: "defined", CheckRemoved: "removed", CheckQuarantined: "quarantined"}

    def _facts(kept: Kept) -> dict[int, tuple[str, str]]:
        return {
            recorded.lsn: (kinds[type(recorded.event)], recorded.event.identity.partition("@")[0])
            for recorded in kept.events
            if isinstance(recorded.event, CheckDefined | CheckRemoved | CheckQuarantined)
        }

    def _of(entry: AuditEntry) -> tuple[str, str]:
        match entry:
            case CheckDefinedEntry(_, fact):
                return "defined", fact.check
            case CheckQuarantinedEntry(_, fact):
                return "quarantined", fact.identity.partition("@")[0]
            case CheckRemovedEntry(lsn, check):
                return "removed" if at[lsn] == ("removed", check) else "closed", check
            case TransitionEntry(_, check):
                return "announced", check
            case _:
                raise AssertionError(entry)

    with DiskMedium(data, base_of, ops=Unsynced()) as medium:
        before = Kept.of(medium)
        held = len(audit_writes(data))
        start.run(medium)
        at = _facts(Kept.of(medium))
    assert list(at) == sorted(at)
    writes = list(audit_writes(data).values())[held:]
    lsns = [entry.lsn for write in writes for entry in write]
    assert lsns == sorted(lsns)
    assert set(lsns) == at.keys() - {entry.lsn for entry in before.audit}
    new = [fact for lsn, fact in at.items() if lsn not in _facts(before)]
    return new, [[_of(entry) for entry in write] for write in writes]


def _started(data: Path, start: Start) -> tuple[_Said, list[_Said]]:
    with DiskMedium(data, base_of) as medium:
        start.seed(medium)
    return _told(data, start)


def test_a_quarantine_is_written_after_the_record_of_its_definition_and_audited_with_it(
    tmp_path: Path,
) -> None:
    facts, writes = _started(tmp_path, STARTS[ALL_IN_ONE])
    assert facts == [
        ("removed", "z"),
        ("defined", "a"),
        ("defined", "b"),
        ("defined", "c"),
        ("defined", "d"),
        ("quarantined", "a"),
        ("quarantined", "d"),
    ]
    assert writes == [
        [
            ("removed", "z"),
            # The version before is closed all the same, and nothing is announced.
            *[("defined", "a"), ("closed", "a")],
            *[("defined", "b"), ("announced", "b")],
            *[("defined", "c"), ("announced", "c")],
            ("defined", "d"),
            *[("quarantined", "a"), ("quarantined", "d")],
        ]
    ]


def test_the_quarantines_of_a_record_come_before_the_next_record(tmp_path: Path) -> None:
    facts, writes = _started(tmp_path, STARTS[TWO_RECORDS])
    assert facts == [
        ("removed", "z"),
        ("defined", "a"),
        ("defined", "b"),
        ("defined", "c"),
        ("quarantined", "a"),
        ("defined", "d"),
        ("quarantined", "d"),
    ]
    assert writes == [
        [
            ("removed", "z"),
            *[("defined", "a"), ("closed", "a")],
            *[("defined", "b"), ("announced", "b")],
            *[("defined", "c"), ("announced", "c")],
            ("quarantined", "a"),
        ],
        [("defined", "d"), ("quarantined", "d")],
    ]


def test_a_check_in_force_that_raises_in_the_replay_is_quarantined_after_the_definitions(
    tmp_path: Path,
) -> None:
    """Its definition is in the audit since another start, with what it announced there: there
    is nothing to keep it together with. It comes first by its name, and still last."""
    in_force = Start({"a": 0.5}, dict.fromkeys("abc", 0.5), frozenset("a"))
    facts, writes = _started(tmp_path, in_force)
    assert facts == [("defined", "b"), ("defined", "c"), ("quarantined", "a")]
    assert writes == [
        [("defined", "b"), ("announced", "b"), ("defined", "c"), ("announced", "c")],
        [("quarantined", "a")],
    ]


def test_one_in_force_and_one_that_comes_are_each_quarantined_in_their_place(
    tmp_path: Path,
) -> None:
    facts, writes = _started(
        tmp_path, Start({"a": 0.5}, dict.fromkeys("abc", 0.5), frozenset("ab"))
    )
    assert facts == [
        ("defined", "b"),
        ("defined", "c"),
        ("quarantined", "b"),
        ("quarantined", "a"),
    ]
    assert writes == [
        [("defined", "b"), ("defined", "c"), ("announced", "c"), ("quarantined", "b")],
        [("quarantined", "a")],
    ]


def test_the_definitions_that_a_cut_left_alone_are_audited_with_their_quarantines(
    tmp_path: Path,
) -> None:
    """The checks raise again in the start after the cut. The audit had nothing of the last
    record, and gets it, what it decided and the quarantines it still lacked in one write, the
    first. What the cut left of the quarantines is not written again."""
    start = STARTS[TWO_RECORDS]
    seed = tmp_path / "seed"
    seed.mkdir()
    with DiskMedium(seed, base_of) as medium:
        start.seed(medium)

    def _left_alone(root: Path) -> str:
        """The log's last fact, if it is a check's and the audit lacks it; or nothing."""
        with DiskMedium(root, base_of, ops=Unsynced()) as medium:
            kept = Kept.of(medium)
        [*_, last] = kept.events
        if last.lsn > max(entry.lsn for entry in kept.audit) and isinstance(
            last.event, CheckDefined | CheckQuarantined
        ):
            return f"{type(last.event).__name__} {last.event.identity[0]}"
        return ""

    told: dict[str, tuple[_Said, list[_Said]]] = {}
    n, crashed = 0, True
    while crashed:
        n += 1
        ops = CachingOps(tmp_path / f"{n}", seed=seed)
        ops.fail_after(n)
        try:
            with DiskMedium(ops.root, base_of, ops=ops) as medium:
                start.run(medium)
        except OSError:
            assert not ops.failure_pending
        else:
            crashed = False
        root = ops.crash()
        left = _left_alone(root)
        if left and left not in told:
            told[left] = _told(root, start)
    first = [
        ("removed", "z"),
        *[("defined", "a"), ("closed", "a")],
        *[("defined", "b"), ("announced", "b")],
        *[("defined", "c"), ("announced", "c")],
        ("quarantined", "a"),
    ]
    second = [("defined", "d"), ("quarantined", "d")]
    assert told == {
        "CheckDefined c": ([("quarantined", "a"), *second], [first, second]),
        "CheckQuarantined a": (second, [first, second]),
        "CheckDefined d": ([("quarantined", "d")], [second]),
        "CheckQuarantined d": ([], [second]),
    }
