"""What many checks cost a snapshot: each segment begins with every definition in force and the
state of every check. What a check costs as it comes is in tests/test_checks_from_the_log.py:
no read of the log.

Counts, never times, so they hold on any machine. What is expected is worked out by hand from
the layouts: a record is a header of 17 bytes (CRC u32, LENGTH u32, LSN u64, TYPE u8) and its
payload.
"""

from gregoreo.facts.domain.checks import Check, canonical
from gregoreo.facts.infrastructure.event_log import RecordType
from gregoreo.facts.infrastructure.medium import MemoryMedium
from tests import definitions_section
from tests.medium_tools import segment_start, segments, snapshot_of
from tests.stores import open_test_store, whole_records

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
