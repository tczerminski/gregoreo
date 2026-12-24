"""A sound log is never refused: whatever write a crash cut, whoever reads it, and
whatever `ingest` does under the read.

The other half of tests/test_log_refusals.py. Each refusal there rests on something
no crash of ours leaves, and what a crash does leave is here: a roll cut short
beside a whole segment, the catalog behind the active segment by its last write,
a creation cut short, a start cut short after any of these. Read by a start, by
`query` and by `verify`, and by the last two with `ingest` at work between any two of
their calls to the medium.
"""

import contextlib
import errno
import itertools
import os
import re
from collections import Counter
from collections.abc import Callable
from typing import Any, override

import pytest

from gregoreo.facts.domain import SampleAppended
from gregoreo.facts.infrastructure.audit_log import AUDIT
from gregoreo.facts.infrastructure.catalog import catalog_name
from gregoreo.facts.infrastructure.event_log import RecordType
from gregoreo.facts.infrastructure.log_reader import LogReader
from gregoreo.facts.infrastructure.medium import (
    TORN,
    MemoryMedium,
    MemoryRecordFile,
    SimulatedCrash,
)
from gregoreo.facts.infrastructure.open_log import LogNotCreated
from gregoreo.facts.infrastructure.segments import base_of, segment_name
from gregoreo.facts.infrastructure.wal import MAX_PAYLOAD_SIZE, WALCorrupted
from gregoreo.verify import LogKeptMoving, verify_log
from tests import medium_tools
from tests.faults import for_each_failure
from tests.log_tools import recovered
from tests.medium_tools import PortSpy, files
from tests.small_logs import (
    READERS,
    Clock,
    Sample,
    aged,
    cataloged,
    end_by_hand,
    lineage_by_hand,
    newest,
    retained,
    rolling,
    samples,
    starts_of,
    store_on,
    until_it_rolls,
    write,
    write_on,
)
from tests.stores import compact_inline, copied

# How many of the calls the sweep under `verify` passes over between two it tries.
STRIDE = 5

type Files = dict[str, Any]


def _accepted(m: MemoryMedium, written: list[Sample]) -> None:
    """Every reader takes the log, a start gives back every sample `written`, and what
    the start leaves is as sound."""
    assert samples(m)[: len(written)] == written
    for name in ("query", "verify", "start", "verify"):
        READERS[name](m)


# --- a roll cut short -------------------------------------------------------------------


@pytest.mark.parametrize("first", [False, True], ids=["aged", "first segment"])
def test_a_whole_segment_beside_a_roll_cut_after_any_of_its_writes_is_accepted(
    *, first: bool
) -> None:
    log, unfinished = rolling(first=first)
    name = segment_name(unfinished)
    head = log.medium.content(name)
    assert [r[1] for r in head if isinstance(r, tuple)] == [
        RecordType.SEGMENT_HEADER,
        RecordType.SNAPSHOT,
        RecordType.SNAPSHOT_END,
    ]
    assert end_by_hand(log.medium, segment_name(log.active)) == unfinished
    for done in range(len(head) + 1):
        for left in (head[:done], [*head[:done], TORN]):
            # The segment before may have a torn tail too: not counted.
            for before in ([], [TORN]):
                m = copied(log.medium)
                m.replace(name, left, unfinished)
                if done < len(head):
                    active = segment_name(log.active)
                    m.replace(active, [*m.content(active), *before], log.active)
                _accepted(m, retained(m, log.written))
                assert (name in m.names()) == (done == len(head))


@pytest.mark.parametrize(
    ("reader", "nth"), [("query", 1), ("verify", 1), ("verify", 2)], ids=["query", "before", "pass"]
)
def test_a_segment_written_on_after_a_restart_deleted_the_unfinished_one_is_accepted(
    reader: str, nth: int
) -> None:
    # A reader without the lock has the unfinished segment open when `ingest`
    # starts again: it deletes that one and writes on in the one before, which
    # this read then finds to end past where the unfinished one began. `verify`
    # reads the log's layout before its pass: the restart falls in either.
    log, unfinished = rolling()
    m = log.medium
    name = segment_name(unfinished)
    m.replace(name, m.content(name)[:1], unfinished)
    reads: list[str] = []

    def restart(read: str) -> None:
        if read != name:
            return
        reads.append(read)
        if len(reads) == nth:
            write_on(m)
            assert name not in m.names()

    READERS[reader](PortSpy(m, restart))
    assert len(reads) == nth
    _accepted(m, [])


def test_a_segment_that_retention_deletes_under_a_local_read_is_accepted() -> None:
    # Active when `query` opened it; then `ingest` rolls, and its time comes. Refused
    # under the lock only: this read appends nothing, and has the file open.
    m, clock, written = MemoryMedium(), Clock(0), list[Sample]()
    with store_on(m, clock) as store:
        write(store, clock, "ab", written)
        log = LogReader(m)
        events = log.recover()[1]
        acknowledged = list(written)
        while segment_name(0) in m.names():
            write(store, clock, "ab", written)
        read = [
            (r.lsn, r.event.sample.timestamp, r.event.sample.value)
            for r in events
            if isinstance(r.event, SampleAppended)
        ]
        # Noted for `verify` alone, which has to explain it.
        assert log.gone() == {}
        log.close()
    assert read[: len(acknowledged)] == acknowledged


# --- the catalog behind by the last write -----------------------------------------------


def test_a_catalog_behind_the_active_segment_is_accepted_and_repaired() -> None:
    log = aged()
    m = log.medium
    kept = m.content(log.catalog)
    # Its last entry is the definition the active segment holds.
    assert len(lineage_by_hand(m, log.active)) == 1
    for left in (kept[:-1], [*kept[:-1], TORN]):
        lagging = copied(m)
        lagging.replace(log.catalog, left)
        _accepted(lagging, retained(m, log.written))
        assert lagging.content(log.catalog) == kept


def test_a_drop_the_catalog_lacks_in_the_active_segment_is_repaired() -> None:
    m = aged().medium
    write_on(m)
    [catalog] = medium_tools.generations(m)
    kept = m.content(catalog)
    m.replace(catalog, kept[:-1])
    _accepted(m, [])
    assert m.content(catalog) == kept


# --- a crash at any write ---------------------------------------------------------------


def _lived(m: MemoryMedium, written: list[Sample]) -> None:
    """Definitions, a drop split into records, rolls, compactions, deletions past the
    TTL and a catalog generation without the dropped series."""
    clock = Clock(0)
    with store_on(m, clock) as store:
        write(store, clock, "abcd", written)
        # A note that leaves a record room for one series.
        store.drop_series({"host": "c"}, "")
        write(store, clock, "abef", written)
        first = medium_tools.generations(m)
        while medium_tools.generations(m) == first:
            write(store, clock, "ab", written)
            compact_inline(store)
        write(store, clock, "abh", written)
        write(store, clock, "ab", written)


def _split_drop(m: MemoryMedium, written: list[Sample]) -> None:
    """A drop of three series, a record each, that fills the segment: the roll follows."""
    clock = Clock(0)
    with store_on(m, clock) as store:
        write(store, clock, "abcd", written)
        store.drop_series({"__name__": "cpu"}, "n" * (MAX_PAYLOAD_SIZE - 1 - 8 - 2 - 4 - 8))
        write(store, clock, "a", written)


@pytest.mark.parametrize(("scenario", "writes"), [(_lived, 80), (_split_drop, 20)])
def test_no_crash_leaves_what_a_reader_refuses(
    scenario: Callable[[MemoryMedium, list[Sample]], None], writes: int
) -> None:
    written: list[Sample] = []
    seen: set[str] = set()

    def run(m: MemoryMedium) -> None:
        written.clear()
        scenario(m, written)

    def check(m: MemoryMedium) -> None:
        try:
            READERS["query"](m)
        except LogNotCreated:
            assert written == []
            # A later generation, finished or not, is only beside a whole segment.
            assert medium_tools.generations(m) in ([], [catalog_name(0)])
            seen.add("not created")
            return
        # What the refusals rest on, from the files' own records.
        *closed, last = starts_of(m)
        name = segment_name(last)
        records = [r[1] for r in m.content(name) if isinstance(r, tuple)]
        if RecordType.SNAPSHOT_END not in records:
            seen.add("roll cut short")
            assert end_by_hand(m, segment_name(closed[-1])) == last
        held = cataloged(m)
        for start in closed:
            assert set(lineage_by_hand(m, start)) <= held
        if not set(lineage_by_hand(m, last)) <= held:
            seen.add("catalog behind")
        if len(medium_tools.generations(m)) > 1:
            seen.add("two generations")
        _accepted(m, retained(m, written))

    assert for_each_failure(run, check, deletes=True) > writes
    assert seen >= {"not created", "roll cut short", "catalog behind"}
    assert ("two generations" in seen) == (scenario is _lived)


# --- a start cut short, and the start after it ------------------------------------------


@pytest.mark.parametrize("scenario", [_lived, _split_drop])
def test_a_start_after_a_crash_cut_at_any_write_or_delete_is_made_good_by_the_next(
    scenario: Callable[[MemoryMedium, list[Sample]], None],
) -> None:
    # Two crashes: `ingest`'s at any of its writes, then its next start's at any of its
    # own, the repairs, the facts and the deletes. The start after both leaves what one
    # never cut would have left, so nothing is made twice and nothing is left undone;
    # and every sample, definition and drop that was durable is there. A crash often
    # leaves what another did, to end as that one: such a log is started once.
    written: list[Sample] = []
    seen: set[tuple[str, str, int]] = set()
    cut_at: Counter[int] = Counter()

    def start(m: MemoryMedium) -> None:
        store_on(m, Clock(written[-1][1] if written else 0)).close()

    def run(m: MemoryMedium) -> None:
        written.clear()
        scenario(m, written)

    def made_good(m: MemoryMedium, once: Files, facts: dict[int, Any]) -> None:
        start(m)
        assert files(m) == once
        acknowledged = retained(m, written)
        assert samples(m)[: len(acknowledged)] == acknowledged
        held = {lsn for lsn in facts if lsn >= starts_of(m)[0]}
        kept = {lsn: e for s in starts_of(m) for lsn, e in lineage_by_hand(m, s).items()}
        assert kept == {lsn: facts[lsn] for lsn in held}
        assert held <= cataloged(m)
        verify_log(m, None)

    def cut_again(m: MemoryMedium) -> None:
        facts = {lsn: e for s in starts_of(m) for lsn, e in lineage_by_hand(m, s).items()}
        whole = copied(m)
        start(whole)
        once = files(whole)
        for n in itertools.count(1):
            for torn in (False, True):
                second = copied(m)
                second.fail_after(n, torn=torn, deletes=True)
                try:
                    start(second)
                except SimulatedCrash:
                    cut_at[n] += 1
                    left = second.crash()
                    known = (repr(files(left)), repr(once), len(written))
                    if known not in seen:
                        seen.add(known)
                        made_good(left, once, facts)
                else:
                    return

    for_each_failure(run, cut_again, deletes=True)
    assert set(cut_at) >= set(range(1, 8))


# --- a first start ----------------------------------------------------------------------


def test_a_first_start_cut_twice_at_any_write_or_delete_is_followed_by_one_that_works() -> None:
    # tests/test_snapshots.py's test_a_crash_creating_the_log_starts_it_again cuts one
    # creation, short of its last write. Here at all of them, and then the next start,
    # which deletes what the first left unfinished, at each of its own.
    def create(m: MemoryMedium) -> None:
        recovered(m).close()

    left: set[tuple[str, ...]] = set()

    def works(m: MemoryMedium) -> None:
        left.add(tuple(m.names()))
        written: list[Sample] = []
        clock = Clock(0)
        with store_on(m, clock) as store:
            write(store, clock, "a", written)
        assert samples(m) == written
        verify_log(m, None)

    def again(m: MemoryMedium) -> None:
        for n in range(1, 100):
            for torn in (False, True):
                second = copied(m)
                second.fail_after(n, torn=torn, deletes=True)
                try:
                    create(second)
                except SimulatedCrash:
                    works(second.crash())
                else:
                    works(copied(second))
                    return
        raise AssertionError("a start of a hundred writes")

    # The catalog's header and end, the audit's header, the segment's three.
    assert for_each_failure(create, again, deletes=True) == 6
    catalog, segment = "series.00000000000000000000.catalog", segment_name(0)
    # Deleted by the second start, and not written again yet: nothing is left.
    assert left == {(), (catalog,), (AUDIT, catalog), (AUDIT, catalog, segment)}


# --- `verify` with `ingest` at work under it --------------------------------------------


def _become(m: MemoryMedium, held: Files) -> None:
    """`m` made to hold these files, in place: a file open in a reader stays the one
    it opened, written on or deleted under it."""
    for name in m.names():
        if name not in held:
            m.delete(name)
    for name, records in held.items():
        if name not in m.names() or m.content(name) != records:
            m.replace(name, records, base_of(name))


def _ingest_at_work() -> list[Files]:
    """All the medium holds after each change `ingest` makes to it, in order: two series
    dropped, rolls, compactions, deletions past the TTL, a catalog generation; then a
    roll that a crash cuts after its first record, and the start after it."""
    states: list[Files] = []

    class Noting(PortSpy):
        @override
        def called(self, call: str, *, change: bool = False) -> None:
            if change:
                note()
            super().called(call, change=change)

    def note() -> None:
        held = files(m)
        if not states or states[-1] != held:
            states.append(held)

    m, clock = MemoryMedium(), Clock(0)
    with store_on(Noting(m), clock) as store:
        write(store, clock, "abcd", [])
        store.drop_series({"host": "c"}, "")
        first = medium_tools.generations(m)
        while medium_tools.generations(m) == first:
            write(store, clock, "ab", [])
            compact_inline(store)
        write(store, clock, "abe", [])
        store.drop_series({"host": "e"}, "")
        until_it_rolls(m, store, clock, [])
        until_it_rolls(m, store, clock, [])
    unfinished = segment_name(newest(m))
    cut = next(i for i, held in enumerate(states) if len(held.get(unfinished, ())) == 1)
    del states[cut + 1 :]
    m = MemoryMedium()
    _become(m, states[cut])
    with store_on(Noting(m), clock) as store:
        store.drop_series({"host": "a"}, "")
        write(store, clock, "bg", [])
        assert unfinished not in m.names()
        until_it_rolls(m, store, clock, [], "b")
    note()
    return states


class _Directory:
    """A medium as a read-only DiskMedium shows it: a name that is gone is
    FileNotFoundError, never a new file."""

    def __init__(self, medium: MemoryMedium) -> None:
        self._medium = medium

    def names(self) -> list[str]:
        return self._medium.names()

    def open(self, name: str, base: int = 0) -> MemoryRecordFile:
        self.size(name)
        return self._medium.open(name, base)

    def size(self, name: str) -> int:
        if name not in self._medium.names():
            raise FileNotFoundError(errno.ENOENT, os.strerror(errno.ENOENT), name)
        return self._medium.size(name)

    def delete(self, name: str) -> None:
        raise AssertionError(f"a reader deletes {name}")


class _Beside(PortSpy):
    """The log at one of its `states`, `jump` changes further from the `when`-th call on:
    `ingest` makes them between two calls of the reader, all at once."""

    def __init__(self, states: list[Files], at: int, when: int, jump: int) -> None:
        self.held = MemoryMedium()
        _become(self.held, states[at])
        super().__init__(_Directory(self.held))
        self._coming = states[at + 1 : at + 1 + jump]
        self._when = when

    @override
    def called(self, call: str, *, change: bool = False) -> None:
        if len(self.calls) == self._when:
            for held in self._coming:
                _become(self.held, held)
        super().called(call, change=change)


def _created(states: list[Files]) -> int:
    """The first state with a whole segment 0."""
    return next(i for i, held in enumerate(states) if len(held.get(segment_name(0), ())) == 3)


def test_verify_never_refuses_a_log_that_ingest_works_on_under_it() -> None:
    # From each state of the log, `ingest` makes its next few changes between two of
    # the calls `verify` makes to the medium: between each two, over the states. The
    # changes come at once: what `verify` does when they never stop is its retry
    # rule's (tests/test_verify.py).
    states = _ingest_at_work()
    calls: set[int] = set()
    for at in range(_created(states), len(states)):
        for when in range(at % STRIDE, 200, STRIDE):
            beside = _Beside(states, at, when, jump=(1, 3, 8, 20)[(at // STRIDE + when) % 4])
            with contextlib.suppress(LogKeptMoving):
                verify_log(beside, None)
            assert beside.left_open == []
            if len(beside.calls) <= when:
                break
            calls.add(when)
    assert calls >= set(range(50))


# What a local read beside `ingest` may say of a sound log, all older than the refusals
# of docs/adr/0078: the files read first are behind those read after. `query` reads again.
_MOVED = re.compile(
    r"the manifest lists"
    r"|was compacted, but its \.col is missing"
    r"|audit leads the log"
    r"|catalog holds (?:definitions|a drop) the log doesn't"
)


def test_query_meets_only_files_that_moved_while_ingest_works_under_its_read() -> None:
    # Every state and every call, and one of the five jumps for each: all of them take
    # five times as long. The longest is as far as it takes the segment that was active
    # at the start of the read to be closed and deleted.
    states = _ingest_at_work()
    met: Counter[str] = Counter()
    refused: list[str] = []
    calls: set[int] = set()
    for at in range(_created(states), len(states)):
        for when in range(200):
            jump = (1, 3, 8, 20, 80)[(at + when) % 5]
            beside = _Beside(states, at, when, jump)
            try:
                READERS["query"](beside)
            except FileNotFoundError:
                met["gone"] += 1
            except WALCorrupted as error:
                if (moved := _MOVED.search(str(error))) is None:
                    refused.append(f"state {at}, call {when}, {jump} on: {error}")
                else:
                    met[moved[0]] += 1
                    READERS["query"](beside.held)  # it stands still now
            else:
                met["read"] += 1
            assert beside.left_open == []
            if len(beside.calls) <= when:
                break
            calls.add(when)
    assert refused == []
    assert calls >= set(range(30))
    assert set(met) >= {"read", "gone", "the manifest lists", "audit leads the log"}
