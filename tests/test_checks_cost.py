"""What many checks cost a snapshot, and a sample. Each segment begins with every definition in
force and the state of every check. A sample costs what the checks of its own series do, and
nothing for the others. What a check costs as it comes is in tests/test_checks_from_the_log.py
and tests/test_report_bundle.py: no read of the log.

Counts, never times, so they hold on any machine. What is expected is worked out by hand from
the layouts: a record is a header of 17 bytes (CRC u32, LENGTH u32, LSN u64, TYPE u8) and its
payload.
"""

from pathlib import Path
from typing import override

import pytest

from gregoreo.facts.domain.checks import Check, canonical
from gregoreo.facts.infrastructure.event_log import RecordType
from gregoreo.facts.infrastructure.medium import MemoryMedium
from tests import definitions_section
from tests.bundling import accepted, end_of, in_force
from tests.medium_tools import segment_start, segments, snapshot_of
from tests.reported_kinds import define
from tests.shard_starts import Lives, Shard
from tests.stores import open_test_store, whole_records
from tests.test_a_start_in_bundles import Trace

AT = 1_765_000_000_000
RECORD = 17
# VERSION, BODY_LENGTH and BODY_CRC32; then the LSN, the counts of the checks, the times, the
# decided, the closed and the owed, no scrapers' config, the counts of the leaders, the
# problems and the manifest, and the definitions' section: NEWEST_END and a count.
EMPTY_SECTION = 8 + 4
EMPTY_SNAPSHOT = (1 + 8 + 4) + 8 + 5 * 4 + 1 + 3 * 4 + EMPTY_SECTION
# Of a first definition in a snapshot, which cites nothing: SIGNATURE, AT and LENGTH, before
# its bytes.
DEFINED = 1 + 8 + 2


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


# --- a sample beside many checks ---------------------------------------------------------------


class _Written(Trace):
    """The calls, and how many bytes were written in all."""

    def __init__(self) -> None:
        super().__init__()
        self.bytes = 0

    @override
    def write(self, fd: int, data: bytes) -> int:
        self.bytes += len(data)
        return super().write(fd, data)


def _defined(shard: Shard, count: int) -> None:
    """`count` checks that take `up` alone, in as many bundles as they need."""
    names = [f"c{n:05}" for n in range(count)]
    for at in range(0, count, 257):
        accepted(
            shard.store,
            *(
                define(canonical(Check(name, {"__name__": "up"}, 0.5)))
                for name in names[at : at + 257]
            ),
        )
    assert list(in_force(shard.store)) == names


def _cost_of_a_sample(shard: Shard, written: _Written, metric: str) -> tuple[list[object], int]:
    """The calls and the bytes of the second sample of a series: the first defines it."""
    labels = {"__name__": metric, "host": "a"}
    shard.sample(1_000, 0.1, labels)
    written.calls.clear()
    written.bytes = 0
    end = end_of(shard.store)
    shard.sample(2_000, 0.2, labels)
    assert end_of(shard.store) - end == written.bytes
    return list(written.calls), written.bytes


# TYPE u8, the series' id, the time and the value, 8 bytes each.
SAMPLE = RECORD + 1 + 8 + 8 + 8
ONE_WRITE = [("write", "log"), ("sync", "log")]


@pytest.mark.parametrize("count", [1, 100, 10_000])
def test_a_sample_costs_nothing_for_the_checks_of_other_series(tmp_path: Path, count: int) -> None:
    lives, written = Lives(), _Written()
    with Shard(tmp_path) as shard:
        shard.start(None, lives, ops=written)
        _defined(shard, count)
        assert _cost_of_a_sample(shard, written, "other") == (ONE_WRITE, SAMPLE)
        assert len(lives.made) == count
        assert not any(check.told or check.samples for check in lives.made)
        # A series is asked about as it comes, never at a sample of it.
        asked = [check.asked for check in lives.made]
        shard.sample(3_000, 0.9, {"__name__": "other", "host": "a"})
        assert [check.asked for check in lives.made] == asked


@pytest.mark.parametrize("count", [1, 100, 600])
def test_a_sample_is_given_once_to_each_check_of_its_series(tmp_path: Path, count: int) -> None:
    """No more than 682 may open at one sample: their decisions go in its record."""
    lives, written = Lives(), _Written()
    with Shard(tmp_path) as shard:
        shard.start(None, lives, ops=written)
        _defined(shard, count)
        assert _cost_of_a_sample(shard, written, "up") == (ONE_WRITE, SAMPLE)
        assert len(lives.made) == count
        [given] = {tuple(check.samples) for check in lives.made}
        assert len(given) == 2
        # And all of them open at the next, each once.
        fired = shard.sample(3_000, 0.9, {"__name__": "up", "host": "a"})
        assert [one[1:3] for one in shard.owed()] == [("firing", fired)] * count
        assert {tuple(check.samples) for check in lives.made} == {(*given, fired)}
