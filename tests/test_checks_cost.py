"""What a check costs as it comes, and what many of them cost a snapshot.

A check that comes to a shard warms up: one read of the hot tail, the newest closed segment
and the active one, whatever the check matches and however much older data there is. On a
shard with no sample that read is of the definitions written so far, so many checks that come
one after another read the square of them. And each segment begins with every definition in
force and the state of every check.

Counts, never times: the bytes are those the medium's `pread` gave of the files in `wal/`, so
they hold on any machine. What is expected is the files' sizes, or worked out by hand from the
layouts: a record is a header of 17 bytes (CRC u32, LENGTH u32, LSN u64, TYPE u8) and its
payload.
"""

import os
from collections import Counter
from pathlib import Path
from typing import override

import pytest

from gregoreo.facts.domain.checks import Check, canonical
from gregoreo.facts.infrastructure.disk_medium import DiskMedium, FileOps
from gregoreo.facts.infrastructure.event_log import RecordType
from gregoreo.facts.infrastructure.medium import MemoryMedium
from gregoreo.facts.infrastructure.segments import base_of
from gregoreo.ingest.application import TimeSeriesStore
from tests import definitions_section
from tests.medium_tools import segment_start, segments, snapshot_of
from tests.stores import open_test_store, whole_records

AT = 1_765_000_000_000
SEGMENT = 1 << 20
SERIES = 1_000

RECORD = 17
SEGMENT_HEADER = RECORD + 16 + 8 + 32  # the log's id, START, the hash before it
SNAPSHOT_END = RECORD
# VERSION, BODY_LENGTH and BODY_CRC32; then the LSN, the counts of the checks, the times, the
# decided, the closed and the owed, no scrapers' config, the counts of the leaders, the
# problems and the manifest, and the definitions' section: NEWEST_END and a count.
EMPTY_SECTION = 8 + 4
EMPTY_SNAPSHOT = (1 + 8 + 4) + 8 + 5 * 4 + 1 + 3 * 4 + EMPTY_SECTION
# Of a first definition in a snapshot, which cites nothing: SIGNATURE, AT and LENGTH, before
# its bytes.
DEFINED = 1 + 8 + 2
# Of a record, AT and the COUNT of its facts; of a definition in it KIND, SIGNATURE and LENGTH.
BUNDLE = 8 + 4
FACT = 1 + 1 + 2


class CountsReads(FileOps):
    """The medium's system calls, counting the bytes read of each segment, by its name."""

    def __init__(self) -> None:
        self.read: Counter[str] = Counter()
        self._names: dict[int, str] = {}

    @override
    def open(self, path: str | os.PathLike[str], flags: int, mode: int = 0o644) -> int:
        fd = super().open(path, flags, mode)
        if Path(path).parent.name == "wal":
            self._names[fd] = Path(path).name
        return fd

    @override
    def pread(self, fd: int, n: int, offset: int) -> bytes:
        data = super().pread(fd, n, offset)
        if fd in self._names:
            self.read[self._names[fd]] += len(data)
        return data

    @override
    def close(self, fd: int) -> None:
        self._names.pop(fd, None)  # the kernel gives the number to the next file
        super().close(fd)


def _warm_up(store: TimeSeriesStore, ops: CountsReads, check: Check) -> Counter[str]:
    """The bytes read of each segment as `check` comes."""
    ops.read.clear()
    store.subscribe(check)
    assert not store.quarantined
    return +ops.read


def _sizes(data: Path) -> dict[str, int]:
    """Each segment's size, oldest first."""
    return {file.name: file.stat().st_size for file in sorted((data / "wal").iterdir())}


@pytest.fixture(scope="module")
def full(tmp_path_factory: pytest.TempPathFactory) -> Path:
    """A shard that rolled three times, with some samples after the last roll: 1,000 series,
    every tenth of them `up`."""
    data = tmp_path_factory.mktemp("full")
    with (
        DiskMedium(data, base_of) as medium,
        open_test_store(medium, segment_size=SEGMENT, clock=lambda: AT) as store,
    ):
        scrapes = after = 0
        while after < 10:
            store.append_batch(
                [
                    (
                        {"__name__": "other" if n % 10 else "up", "job": "api", "host": str(n)},
                        AT + scrapes * 15_000,
                        1.0,
                    )
                    for n in range(SERIES)
                ]
            )
            scrapes += 1
            after += len(_sizes(data)) == 4
    return data


def test_a_warm_up_reads_the_hot_tail_once_whatever_the_check(full: Path) -> None:
    ops = CountsReads()
    with (
        DiskMedium(full, base_of, ops=ops) as medium,
        open_test_store(medium, segment_size=SEGMENT, clock=lambda: AT) as store,
    ):
        sizes = _sizes(full)
        assert len(sizes) == 4
        hot = dict(list(sizes.items())[-2:])
        [closed, active] = hot
        assert hot[closed] > SEGMENT
        assert hot[active] > 10 * SERIES * 25  # ten scrapes, an entry of 25 bytes a sample
        checks = [
            Check("up", {"__name__": "up"}, 0.5),
            Check("every", {"job": "api"}, 0.5),
            Check("none", {"__name__": "none"}, 0.5),
        ]
        up, every, none = (_warm_up(store, ops, check) for check in checks)
        # A check's state: a COUNT, then as many bytes for each series it follows.
        states = [len(check.snapshot()) - 4 for check in checks]
        assert (states[0] * 10, states[2]) == (states[1], 0)
        assert states[0] > 0
        assert up == every == none
        assert up.keys() == hot.keys()  # nothing of an older segment
        # Room for a segment's snapshot read once more, never for a second pass. A series
        # has 33 bytes in it: its id, its time and a flag, its newest value and that LSN.
        snapshot = SERIES * 33
        assert snapshot < hot[active] / 4
        assert sum(hot.values()) <= up.total() < sum(hot.values()) + snapshot


def test_ten_warm_ups_read_ten_times_as_much(full: Path) -> None:
    ops = CountsReads()
    with (
        DiskMedium(full, base_of, ops=ops) as medium,
        open_test_store(medium, segment_size=SEGMENT, clock=lambda: AT) as store,
    ):
        one = _warm_up(store, ops, Check("up", {"__name__": "up"}, 0.5)).total()
        ten = sum(
            _warm_up(store, ops, Check(f"up{n}", {"__name__": "up"}, 0.5)).total()
            for n in range(10)
        )
    # The greatest record here is a scrape's.
    assert abs(ten - 10 * one) <= RECORD + SERIES * 25


def test_a_warm_up_on_a_shard_with_no_sample_reads_every_definition_before_it(
    tmp_path: Path,
) -> None:
    ops = CountsReads()
    # 145 bytes each: the definition `UP` (tests/check_facts.py), by names as long as its.
    given = [Check(name, {"__name__": "up"}, 0.5) for name in ("u1", "u2", "u3")]
    assert [len(canonical(check)) for check in given] == [145] * 3
    with (
        DiskMedium(tmp_path, base_of, ops=ops) as medium,
        open_test_store(medium, given, clock=lambda: AT) as store,
    ):
        read = _warm_up(store, ops, Check("up", {"__name__": "up"}, 0.5))
    head = SEGMENT_HEADER + (RECORD + EMPTY_SNAPSHOT) + SNAPSHOT_END
    # One start, so one record of the three.
    assert list(read.values()) == [head + RECORD + BUNDLE + 3 * (FACT + 145)] == [649]


# --- the snapshot of many checks --------------------------------------------------------

CHECKS, DEFINITION = 1_000, 250


# What every one of them matches: the pad makes a definition 250 bytes.
MATCHER = {"__name__": "up", "pad": "x" * 93}


def _many() -> list[Check]:
    """`c0000` to `c0999`."""
    return [Check(f"c{n:04}", MATCHER, 0.5) for n in range(CHECKS)]


def test_the_snapshot_of_many_checks_is_their_definitions_and_states() -> None:
    checks = _many()
    definitions = {check.name: canonical(check) for check in checks}
    assert {len(definition) for definition in definitions.values()} == {DEFINITION}
    medium = MemoryMedium()
    with open_test_store(medium, checks, segment_size=1, clock=lambda: AT) as store:
        store.roll_and_retain()
    [_, newest] = segments(medium)
    stream = b"".join(
        payload for _, kind, payload in whole_records(medium, newest) if kind == RecordType.SNAPSHOT
    )
    # NEWEST_END and COUNT, then of each definition its LSN and LENGTH before its stored form.
    section = EMPTY_SECTION + CHECKS * (8 + 4 + DEFINED + DEFINITION)
    assert section == 273_012
    # The last section: read by a reader that takes nothing from gregoreo.
    told = definitions_section.told_by(stream[-section:], segment_start(newest))
    assert told is not None
    assert {name: one[2] for name, one in told.definitions.items()} == definitions
    assert told.newest_end == 0  # nothing was removed
    # Before it, of each check: its identity (`c0000@` and 16 digits) with its LENGTH, and its
    # state with its own, a COUNT of no series. And the one closed segment in the manifest:
    # START, END, CHAIN_HASH, FORM, PHYSICAL_HASH, HAS_NEWEST, NEWEST, SIZE.
    states = CHECKS * ((2 + 6 + 16) + (4 + 4))
    manifest = 8 + 8 + 32 + 1 + 32 + 1 + 8 + 8
    assert len(stream) == EMPTY_SNAPSHOT - EMPTY_SECTION + states + manifest + section == 305_164


def test_every_check_has_as_large_a_state_in_the_snapshot() -> None:
    checks, medium = _many(), MemoryMedium()
    with open_test_store(medium, checks, segment_size=1, clock=lambda: AT) as store:
        store.append(MATCHER, AT, 0.0)  # and rolls
    states = snapshot_of(medium, segments(medium)[-1]).checks
    assert states.keys() == {check.identity for check in checks}
    [size] = {len(state) for state in states.values()}
    assert size > 4  # the series is in it
