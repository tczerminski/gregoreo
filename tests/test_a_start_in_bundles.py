"""A start writes what its config changes as bundles: as many facts to a record as fit, in one
order, the removals by name and then the definitions by name (docs/adr/0087).

A record is one write and one sync, and the audit gets what it decided in one write after it.
So a crash leaves some of the first records, each whole, and the next start writes the rest.

What fits is worked out by hand. A record's payload has at most 65,536 bytes: 12 of its own,
then of each fact KIND and SIGNATURE, 2 bytes, 8 for the distance to what it cites, if it cites
something, and its content: a definition with its length, 2 bytes, or the name and the version of
a removed check with theirs. So a first definition of d bytes takes d + 4, one that replaces
another d + 12, and the removal of a check whose name has n bytes 30 + n.

The checks here have no debounce: the newest sample of a series alone says whether one fires.
"""

import os
from contextlib import suppress
from functools import partial
from itertools import dropwhile
from pathlib import Path
from typing import override

import pytest

from gregoreo.facts.domain import CheckQuarantined, Recorded, Sample
from gregoreo.facts.domain.audit import CheckDefinedEntry
from gregoreo.facts.domain.checks import Alert, Check, CheckClosing
from gregoreo.facts.domain.checks.base import AlertTransition
from gregoreo.facts.domain.checks.definition import CheckDefined, CheckRemoved
from gregoreo.facts.domain.checks.series_state import SeriesState
from gregoreo.facts.infrastructure.audit_log import AUDIT
from gregoreo.facts.infrastructure.disk_medium import DiskMedium, FileOps
from gregoreo.facts.infrastructure.medium import Medium, MemoryMedium, SimulatedCrash
from gregoreo.facts.infrastructure.segments import base_of
from gregoreo.ingest.application import TimeSeriesStore
from gregoreo.verify import verify_log
from tests.bundle_bytes import BUNDLE, FIRST, definition_of, payload_of, removal_of
from tests.check_facts import (
    AT,
    CPU_90,
    HOT_60_IDENTITY,
    HOT_65,
    NEW,
    NEW_IDENTITY,
    UP,
    UP_IDENTITY,
)
from tests.definitions_kept import Kept, cpu, records, up
from tests.disk_faults import CachingOps, Unsynced, for_each_syscall_failure
from tests.faults import for_each_failure
from tests.medium_tools import files, segments
from tests.owed_tools import handed_on, in_store
from tests.sized_checks import matcher_for, matcher_of, sized
from tests.stores import audit_writes, copied, open_test_store, read_segment

LATER = AT + 60_000
TEMP = {"__name__": "temp"}


class Trace(FileOps):
    """The medium's system calls, noting each write to and each sync of the log's segments and
    of the audit, in their order."""

    def __init__(self) -> None:
        self.calls: list[tuple[str, str]] = []
        self._files: dict[int, str] = {}

    @override
    def open(self, path: str | os.PathLike[str], flags: int, mode: int = 0o644) -> int:
        fd = super().open(path, flags, mode)
        if Path(path).suffix == ".seg":
            self._files[fd] = "log"
        elif Path(path).name == AUDIT:
            self._files[fd] = "audit"
        return fd

    @override
    def write(self, fd: int, data: bytes) -> int:
        self._note("write", fd)
        return super().write(fd, data)

    @override
    def fsync(self, fd: int) -> None:
        self._note("sync", fd)
        super().fsync(fd)

    @override
    def close(self, fd: int) -> None:
        self._files.pop(fd, None)  # the kernel gives the number to the next file
        super().close(fd)

    def _note(self, call: str, fd: int) -> None:
        if fd in self._files:
            self.calls.append((call, self._files[fd]))


def _written(*files: str) -> list[tuple[str, str]]:
    """A write and a sync of each of these files, one after another."""
    return [(call, file) for file in files for call in ("write", "sync")]


def _start(medium: Medium, *checks: Check, at: int = LATER, size: int = 64 << 20) -> None:
    open_test_store(medium, checks, None, lambda: at, segment_size=size).close()


def _traced(data: Path, *checks: Check) -> list[tuple[str, str]]:
    """What a start with these checks calls from its first write on: before it, it syncs what
    it has read."""
    trace = Trace()
    with DiskMedium(data, base_of, ops=trace) as medium:
        _start(medium, *checks)
    return list(dropwhile(lambda call: call[0] == "sync", trace.calls))


def _begun(data: Path, *checks: Check) -> None:
    with DiskMedium(data, base_of) as medium:
        _start(medium, *checks, at=AT)


def _hot(threshold: float) -> Check:
    return Check("hot", TEMP, threshold)


def _new() -> Check:
    return Check("new", TEMP, 1.0)


def _payloads(medium: Medium) -> list[tuple[int, bytes]]:
    """The BUNDLE records of a log of one segment, each its LSN and its payload."""
    assert len(segments(medium)) == 1
    return [(lsn, payload) for lsn, kind, payload in read_segment(medium, 0) if kind == BUNDLE]


# --- one record --------------------------------------------------------------------------


def test_a_first_start_with_two_checks_is_one_record(tmp_path: Path) -> None:
    _begun(tmp_path)
    assert _traced(tmp_path, up(), cpu(90.0)) == _written("log", "audit")
    with DiskMedium(tmp_path, base_of) as medium:
        [(record, payload)] = _payloads(medium)
        kept = Kept.of(medium)
        verify_log(medium, None)
    assert payload == payload_of(definition_of(CPU_90), definition_of(UP), at=LATER)
    assert len(payload) == 12 + 160 + 149 == 321
    # By name: `cpu_high`, 160 bytes, then `up`.
    first, second = CheckDefined.of(CPU_90, LATER), CheckDefined.of(UP, LATER)
    assert kept.facts == [Recorded(record + 29, first), Recorded(record + 189, second)]
    [write] = audit_writes(tmp_path).values()
    assert write == [CheckDefinedEntry(record + 29, first), CheckDefinedEntry(record + 189, second)]


def test_a_removal_a_redefinition_and_a_definition_are_one_record(tmp_path: Path) -> None:
    """The removal first though its name is the last, and each cites the definition that it
    ends, of the start before."""
    _begun(tmp_path, _hot(60.0), up())
    assert _traced(tmp_path, _new(), _hot(65.0)) == _written("log", "audit")
    with DiskMedium(tmp_path, base_of) as medium:
        [(begun, _), (record, payload)] = _payloads(medium)
        verify_log(medium, None)
    # `hot` and `up`: 153 bytes of the first, then the second. Then the removal's 32 bytes and
    # the 161 of the redefinition.
    hot, gone = begun + FIRST, begun + FIRST + 153
    removal = record + FIRST
    assert payload == payload_of(
        removal_of(removal - gone),
        definition_of(HOT_65, removal + 32 - hot),
        definition_of(NEW),
        at=LATER,
    )
    assert len(payload) == 12 + 32 + 161 + 152


def test_a_start_with_nothing_to_change_calls_for_no_write(tmp_path: Path) -> None:
    _begun(tmp_path, up(), cpu(90.0))
    assert _traced(tmp_path, cpu(90.0), up()) == []


# --- as many to a record as fit ------------------------------------------------------------


def _facts_in_each(medium: MemoryMedium) -> list[list[str]]:
    """The names of the checks that each record of the log is about, in its order."""
    named = {fact.lsn: fact.event.check for fact in Kept.of(medium).facts}
    return [[named[fact.lsn] for fact in facts] for _, _, facts in records(medium)]


def _many(count: int, size: int = 250, threshold: float = 0.5) -> list[Check]:
    """Of names as long as each other, so of definitions as long too. Handed over from the
    last name to the first."""
    matcher = matcher_for(size, lambda matcher: Check("c0000", matcher, threshold))
    return [Check(f"c{n:04}", matcher, threshold) for n in reversed(range(count))]


@pytest.mark.parametrize(
    ("size", "count", "each"),
    [
        # 257 * 254 = 65,278 bytes of the 65,524 there are, and one more is 65,532.
        (250, 256, [256]),
        (250, 257, [257]),
        (250, 258, [257, 1]),
        (250, 514, [257, 257]),
        (250, 515, [257, 257, 1]),
        # The greatest: 3 * 16,388 = 49,164.
        (16_384, 3, [3]),
        (16_384, 4, [3, 1]),
        (16_384, 7, [3, 3, 1]),
        # 4 * 16,381 = 65,524: to the last byte, and one byte a definition more.
        (16_377, 4, [4]),
        (16_377, 5, [4, 1]),
        (16_378, 4, [3, 1]),
    ],
)
def test_a_first_start_fills_each_record_before_the_next(
    size: int, count: int, each: list[int]
) -> None:
    medium = MemoryMedium()
    # A segment full at its first byte: a start never rolls, whatever it writes.
    _start(medium, *_many(count, size), size=1)
    names = _facts_in_each(medium)
    assert [len(record) for record in names] == each
    assert [name for record in names for name in record] == [f"c{n:04}" for n in range(count)]
    assert len(segments(medium)) == 1
    verify_log(medium, None)


@pytest.mark.parametrize(("last", "each"), [(16_356, [4]), (16_357, [3, 1])])
def test_a_record_is_full_at_65_536_bytes_and_not_at_one_more(last: int, each: list[int]) -> None:
    # Three of the greatest leave 65,524 - 49,164 = 16,360 bytes, 4 of them the fact's own.
    medium = MemoryMedium()
    _start(medium, *(sized(name, 16_384) for name in "abc"), sized("d", last))
    assert [len(record) for record in _facts_in_each(medium)] == each
    [first, *_] = _payloads(medium)
    assert len(first[1]) == (65_536 if each == [4] else 49_176)


def test_a_small_fact_does_not_go_before_a_great_one_that_did_not_fit() -> None:
    # `e` would fit beside the first three. The order of the names is the order of the log.
    medium = MemoryMedium()
    _start(medium, *(sized(name, 16_384) for name in "abcd"), sized("e", 250))
    assert _facts_in_each(medium) == [["a", "b", "c"], ["d", "e"]]


@pytest.mark.parametrize(
    ("sizes", "each"),
    [
        # `d` takes 16,388 of the 65,524 bytes, which leaves room for all five small ones.
        ([16_384] * 4 + [250] * 5, [3, 6]),
        # 257 small ones leave 246 bytes. Then the greatest go by three.
        ([250] * 257 + [16_384] * 4, [257, 3, 1]),
    ],
    ids=["the great ones first", "the small ones first"],
)
def test_each_record_takes_what_fits_it_and_not_what_fitted_the_one_before(
    sizes: list[int], each: list[int]
) -> None:
    medium = MemoryMedium()
    _start(medium, *(sized(f"c{n:04}", size) for n, size in enumerate(sizes)))
    names = _facts_in_each(medium)
    assert [len(record) for record in names] == each
    assert [name for record in names for name in record] == [f"c{n:04}" for n in range(len(sizes))]


@pytest.mark.parametrize(("count", "each"), [(250, [250]), (251, [250, 1])])
def test_a_definition_that_replaces_another_takes_eight_bytes_more(
    count: int, each: list[int]
) -> None:
    # 250 * 262 = 65,500, and one more is 65,762.
    medium = MemoryMedium()
    _start(medium, *_many(count), at=AT)
    before = Kept.of(medium).facts
    [(begun, _)] = _payloads(medium)
    _start(medium, *_many(count, threshold=0.6))
    names = _facts_in_each(medium)
    assert [len(record) for record in names] == [count, *each]
    # Each cites the one of its own name, and none a fact of the start that wrote it.
    facts = Kept.of(medium).facts
    assert [fact.context for fact in facts[count:]] == [(fact.lsn,) for fact in before]
    assert facts[0].lsn == begun + FIRST


# 65,524 // 35 = 1,872 removals of names of five bytes.
@pytest.mark.parametrize(("count", "each"), [(1_872, [1_872]), (1_873, [1_872, 1])])
def test_a_removal_takes_what_its_name_takes(count: int, each: list[int]) -> None:
    medium = MemoryMedium()
    _start(medium, *(Check(f"c{n:04}", TEMP, 0.5) for n in range(count)), at=AT)
    begun = len(records(medium))
    _start(medium)
    names = _facts_in_each(medium)[begun:]
    assert [len(record) for record in names] == each
    assert [name for record in names for name in record] == [f"c{n:04}" for n in range(count)]
    verify_log(medium, None)


def test_removals_and_definitions_share_the_records_in_one_order() -> None:
    """Two removals take 62 bytes, so three of the greatest have room after them; the fourth
    begins the next record. `b` is in both starts, and has no fact in the second."""
    medium = MemoryMedium()
    _start(medium, *(sized(name, 16_384) for name in "bdxy"), at=AT)
    _start(
        medium,
        *(sized(name, 16_384) for name in "abce"),
        sized("d", 16_384, 0.6),
    )
    assert _facts_in_each(medium)[2:] == [["x", "y", "a", "c", "d"], ["e"]]
    kept = Kept.of(medium)
    was = {fact.event.check: fact.lsn for fact in kept.facts[:4]}
    assert [(type(fact.event), fact.context) for fact in kept.facts[4:]] == [
        (CheckRemoved, (was["x"],)),
        (CheckRemoved, (was["y"],)),
        (CheckDefined, ()),
        (CheckDefined, ()),
        (CheckDefined, (was["d"],)),
        (CheckDefined, ()),
    ]
    assert kept.in_force == kept.in_force_by_audit
    assert list(kept.in_force) == ["a", "b", "c", "d", "e"]
    assert {at for _, at, _ in records(medium)[2:]} == {LATER}
    verify_log(medium, None)


# --- what a record costs --------------------------------------------------------------------


def test_600_checks_of_250_bytes_are_three_records(tmp_path: Path) -> None:
    """Three writes and three syncs of the log, for 257, 257 and 86 facts. An entry of the audit
    takes 13 bytes, then the stored definition, 11 bytes and its own: 274 here. 257 of them
    are 70,418, more than one record of the audit holds, so that write is of two; 86 are one."""
    _begun(tmp_path)
    assert _traced(tmp_path, *_many(600)) == [
        *_written("log", "audit", "audit"),
        *_written("log", "audit", "audit"),
        *_written("log", "audit"),
    ]
    assert [len(write) for write in audit_writes(tmp_path).values()] == [257, 257, 86]


def test_a_start_with_many_checks_costs_a_sync_a_record(tmp_path: Path) -> None:
    _begun(tmp_path)
    calls = _traced(tmp_path, *_many(1_000))
    # 257 + 257 + 257 + 229.
    assert calls.count(("sync", "log")) == calls.count(("write", "log")) == 4


# --- what a record decides ------------------------------------------------------------------


def _owed(store: TimeSeriesStore) -> list[tuple[str, str, int]]:
    """What is owed, in its order: the kind, the identity and the LSN."""
    return [
        ("closing", f"{one.check}@{one.version}", one.lsn)
        if isinstance(one, CheckClosing)
        else (one.to_state.value, f"{one.check}@{one.version}", one.lsn)
        for one in store.owed
    ]


def _firing_hot() -> MemoryMedium:
    """`hot` at 60 and `up` in force, and a sample of 62: `hot` fires, and nobody was told."""
    medium = MemoryMedium()
    with open_test_store(medium, [_hot(60.0), up()], None, lambda: AT) as store:
        fired = store.append(TEMP, AT, 62.0)
        assert fired is not None
        assert _owed(store) == [("firing", HOT_60_IDENTITY, fired)]
    return medium


def test_a_changed_and_a_removed_check_in_one_record_close_and_announce_at_their_own_lsns() -> None:
    medium = _firing_hot()
    with open_test_store(medium, [_hot(65.0)], None, lambda: LATER) as store:
        owed = list(store.owed)
    [_, (record, _, facts)] = records(medium)
    first, second = record + FIRST, record + FIRST + 32
    assert [fact.lsn for fact in facts] == [first, second]
    # 62 is under 65, so the new version announces nothing.
    assert owed == [
        CheckClosing("up", UP_IDENTITY.partition("@")[2], first),
        CheckClosing("hot", HOT_60_IDENTITY.partition("@")[2], second),
    ]
    assert handed_on(medium) == in_store(store)


def _changed(medium: Medium) -> tuple[TimeSeriesStore, list[tuple[str, str, int]]]:
    """A start that removes `up`, gives `hot` a version that fires too, and defines `new`,
    which fires; and what it owes after it."""
    checks = [_new(), Check("hot", TEMP, 61.0)]
    with open_test_store(medium, checks, None, lambda: LATER) as store:
        return store, _owed(store)


def test_what_a_record_decides_is_owed_in_the_order_of_its_facts() -> None:
    medium = _firing_hot()
    store, owed = _changed(medium)
    [_, (record, _, _)] = records(medium)
    removed = record + FIRST
    redefined = removed + 32
    defined = redefined + 1 + 1 + 8 + 2 + 149
    assert owed == [
        ("closing", UP_IDENTITY, removed),
        # At one LSN the closing first, then what the later version says.
        ("closing", HOT_60_IDENTITY, redefined),
        ("firing", Check("hot", TEMP, 61.0).identity, redefined),
        ("firing", NEW_IDENTITY, defined),
    ]
    assert [one.from_state for one in store.owed if isinstance(one, AlertTransition)] == [
        Alert.State.OK
    ] * 2
    assert handed_on(medium) == in_store(store)


@pytest.mark.parametrize("cut", [None, False, True], ids=["whole", "no audit", "half its audit"])
def test_a_replay_decides_a_record_as_the_start_that_wrote_it(*, cut: bool | None) -> None:
    """After a start that ended, and after one cut between the record and its audit."""
    seed = _firing_hot()
    whole = copied(seed)
    _, owed = _changed(whole)
    medium = copied(seed)
    if cut is not None:
        medium.fail_after(2, torn=cut)  # the record, then the audit
    with suppress(SimulatedCrash):
        _changed(medium)
    medium = medium.crash()
    assert len(records(medium)) == 2
    if cut is not None:
        assert Kept.of(medium).audit == Kept.of(seed).audit
    for _ in range(2):
        assert _changed(medium)[1] == owed
        assert files(medium) == files(whole)


# --- a crash between two records --------------------------------------------------------------


GREATEST = 16_384


def _four() -> list[Check]:
    return [sized(name, GREATEST) for name in "abcd"]


def test_a_crash_between_two_records_leaves_the_first_and_the_next_start_writes_the_rest() -> None:
    medium = MemoryMedium()
    _start(medium, at=AT)
    medium.fail_after(3)  # a record and its audit, then the second record
    with pytest.raises(SimulatedCrash):
        _start(medium, *_four())
    medium = medium.crash()
    assert _facts_in_each(medium) == [["a", "b", "c"]]
    first = Kept.of(medium)
    assert first.audited == first.said
    with open_test_store(medium, _four(), None, lambda: LATER + 1) as store:
        in_force = store.snapshot(1 << 40).definitions
    assert _facts_in_each(medium) == [["a", "b", "c"], ["d"]]
    kept = Kept.of(medium)
    assert kept.facts[:3] == first.facts
    assert [fact.event.at for fact in kept.facts] == [LATER] * 3 + [LATER + 1]
    assert in_force == {fact.event.check: fact for fact in kept.facts}
    assert kept.audited == kept.said
    verify_log(medium, None)


class _Told:
    """A plain projection, that keeps the facts it is told."""

    def __init__(self) -> None:
        self.facts: list[Recorded] = []

    def apply(self, entry: Recorded) -> None:
        self.facts.append(entry)


def test_nobody_is_told_of_a_fact_before_its_record_is_synced(tmp_path: Path) -> None:
    """The power is cut at each call of the start: what a projection was told by then is what
    the log keeps, or a record less."""
    seed, told, met = tmp_path / "seed", _Told(), set()
    seed.mkdir()
    _begun(seed)

    def scenario(ops: CachingOps) -> None:
        told.facts.clear()
        with DiskMedium(ops.root, base_of, ops=ops) as medium:
            open_test_store(medium, [*_four(), told], None, lambda: LATER).close()

    def check(root: Path) -> None:
        with DiskMedium(root, base_of, ops=Unsynced()) as medium:
            kept = Kept.of(medium).facts
        assert told.facts == kept[: len(told.facts)]
        met.add((len(told.facts), len(kept)))

    for_each_syscall_failure(scenario, check, ops=partial(CachingOps, seed=seed))
    # The second of each two: cut after the sync, before anything came of it.
    assert met - {(0, 3), (3, 4)} == {(0, 0), (3, 3), (4, 4)}


def test_a_start_after_a_crash_fills_its_own_records() -> None:
    """The first record of the cut start had `a`, `b` and `c`. With `c` changed since, what is
    missing is `c` and the last three: `c`, `d` and `e`, then `f`."""
    medium = MemoryMedium()
    _start(medium, at=AT)
    medium.fail_after(3)
    six = [sized(name, GREATEST) for name in "abcdef"]
    with pytest.raises(SimulatedCrash):
        _start(medium, *six)
    medium = medium.crash()
    six[2] = sized("c", GREATEST, 0.6)
    _start(medium, *six, at=LATER + 1)
    assert _facts_in_each(medium) == [["a", "b", "c"], ["c", "d", "e"], ["f"]]


def test_a_crash_at_any_write_of_a_start_of_several_records_recovers() -> None:
    """Two removed, two redefined and three defined, in records of 5 and 2 facts. Whatever
    the crash left, the next start ends with the log and the audit of one that met none."""
    seed = MemoryMedium()
    with open_test_store(
        seed, [sized(name, GREATEST) for name in "bcxy"], None, lambda: AT
    ) as store:
        store.append(matcher_of(sized("b", GREATEST)), AT, 0.55)  # all four fire

    def wanted() -> list[Check]:
        return [
            *(sized(name, GREATEST) for name in "ade"),
            *(sized(name, GREATEST, 0.6) for name in "bc"),
        ]

    whole = copied(seed)
    _start(whole, *wanted())
    assert _facts_in_each(whole)[2:] == [["x", "y", "a", "b", "c"], ["d", "e"]]
    kept, left = Kept.of(whole), set()

    def scenario(medium: MemoryMedium) -> None:
        for name in seed.names():  # `replace` is no write an armed failure counts
            medium.replace(name, seed.content(name), base_of(name))
        _start(medium, *wanted())

    def check(medium: MemoryMedium) -> None:
        found = Kept.of(medium)
        assert found.facts == kept.facts[: len(found.facts)]
        left.add((len(found.facts) - 4, len(found.audited) - 4))
        _start(medium, *wanted())
        assert files(medium) == files(whole)
        verify_log(medium, None)

    # A record and its audit, twice.
    assert for_each_failure(scenario, check) == 4
    assert left == {(0, 0), (5, 0), (5, 5), (7, 5), (7, 7)}


# --- a check that raises as it comes ---------------------------------------------------------


class _Raises(Check):
    """Raises at every sample."""

    @override
    def evaluate(self, current: SeriesState.Variant, sample: Sample) -> SeriesState.Variant:
        raise ValueError("no sample is good enough")


def _said(medium: MemoryMedium | DiskMedium) -> list[str]:
    """The checks' facts of the log by their names, a quarantine in brackets."""
    found = []
    for entry in Kept.of(medium).events:
        match entry.event:
            case CheckDefined(check=name):
                found.append(name)
            case CheckQuarantined(identity=identity):
                found.append(f"({identity.partition('@')[0]})")
            case _:
                pass
    return found


def _greatest(names: str, raising: str) -> list[Check]:
    return [
        (_Raises if name in raising else Check)(name, matcher_of(sized(name, GREATEST)), 0.5)
        for name in names
    ]


def _sampled(data: Path, *samples: dict[str, str]) -> None:
    with (
        DiskMedium(data, base_of) as medium,
        open_test_store(medium, [], None, lambda: AT) as store,
    ):
        for labels in samples:
            store.append(labels, AT, 1.0)


def test_a_check_that_raises_at_its_definition_is_quarantined_right_after_its_record(
    tmp_path: Path,
) -> None:
    _sampled(tmp_path, {"__name__": "up"}, {"job": "api"})
    checks = [Check("ok", {"job": "api"}, 0.5), _Raises("up", {"__name__": "up"}, 0.5)]
    # The record, the quarantine, and one write of the audit with both and the announcement.
    assert _traced(tmp_path, *checks) == _written("log", "log", "audit")
    with DiskMedium(tmp_path, base_of) as medium:
        [record] = records(medium)
        kept = Kept.of(medium)
        assert _said(medium) == ["ok", "up", "(up)"]
    [ok, up_] = kept.facts
    quarantine = kept.events[-1]
    # The record is a header, 12 bytes, 154 of `ok` and 149 of `up`.
    assert len(record[2]) == 2
    assert quarantine.lsn >= up_.lsn + 149
    [*_, write] = audit_writes(tmp_path).values()
    assert [entry.lsn for entry in write] == [ok.lsn, ok.lsn, up_.lsn, quarantine.lsn]
    before = {path: path.read_bytes() for path in tmp_path.rglob("*") if path.is_file()}
    assert _traced(tmp_path, *checks) == []
    assert {path: path.read_bytes() for path in tmp_path.rglob("*") if path.is_file()} == before


@pytest.mark.parametrize(
    ("raising", "said", "order"),
    [
        ("c", ["a", "b", "c", "(c)", "d", "e"], ["log", "log", "audit", "log", "audit"]),
        (
            "abde",
            ["a", "b", "c", "(a)", "(b)", "d", "e", "(d)", "(e)"],
            ["log", "log", "log", "audit", "log", "log", "log", "audit"],
        ),
    ],
    ids=["one", "all but one"],
)
def test_the_quarantines_of_a_record_stand_between_it_and_the_next_in_the_order_of_its_facts(
    tmp_path: Path, raising: str, said: list[str], order: list[str]
) -> None:
    _sampled(tmp_path, matcher_of(sized("a", GREATEST)))
    calls = _traced(tmp_path, *_greatest("abcde", raising))
    # Entries as long as these definitions may need several records of the audit for one write.
    parts = [file for call, file in calls if call == "write"]
    assert calls == _written(*parts)
    once = [file for at, file in enumerate(parts) if parts[at - 1 : at + 1] != ["audit"] * 2]
    assert once == order
    with DiskMedium(tmp_path, base_of) as medium:
        assert _said(medium) == said
        verify_log(medium, None)
