"""The definitions in force in a snapshot (docs/adr/0085, docs/adr/0086): the section's bytes, damaged
everywhere under a right CRC, and the logs that start from it.

A start trusts its snapshot instead of the log before it, so what the section says must be
what the log said, or be refused. Here: the rules of the section itself, and the damage. A
sound section that is not its log's is in tests/test_definitions_held_to_the_log.py, with the
one place where it goes unseen. `tests/definitions_section.py` is the layout written a second
time, and the judge of damaged bytes.
"""

import contextlib
import dataclasses
import errno
import shutil
import tempfile
from collections.abc import Callable
from pathlib import Path

import pytest

from gregoreo.facts.domain import DeliveryRestored, Recorded
from gregoreo.facts.domain.checks import check
from gregoreo.facts.domain.checks.definition import CheckDefined
from gregoreo.facts.domain.snapshot import Snapshot
from gregoreo.facts.infrastructure import snapshot_codec
from gregoreo.facts.infrastructure.disk_medium import DiskMedium
from gregoreo.facts.infrastructure.event_log import RecordType
from gregoreo.facts.infrastructure.log_reader import LogReader
from gregoreo.facts.infrastructure.medium import Medium, MemoryMedium
from gregoreo.facts.infrastructure.segments import base_of
from gregoreo.facts.infrastructure.wal import WALCorrupted
from gregoreo.ingest.infrastructure.log_writer import LogWriter, empty_snapshot
from gregoreo.verify import verify_log
from tests.bundle_bytes import bits_flipped, bytes_inserted, cuts, record_of, stored_of
from tests.check_facts import (
    AT,
    CPU_80,
    CPU_80_IDENTITY,
    CPU_90,
    ESCAPED,
    OTHER_SEMANTICS,
    UP,
    UP_07,
    UP_07_IDENTITY,
    UP_07_REPLACING,
    UP_DEFINED,
    UP_IDENTITY,
)
from tests.definition_reference import is_stored
from tests.definitions_in_force import (
    Definitions,
    Fact,
    Gone,
    InForce,
    append_fact,
    defined,
    snapshot_at,
    state_of,
)
from tests.definitions_section import LSN, body, item, sealed, section, told_by
from tests.deliver_runs import tree
from tests.disk_faults import ALLOCATING, CachingOps, for_each_syscall_failure
from tests.drawn_definitions import STRUCTURE, up_of_size, up_with
from tests.faults import for_each_failure
from tests.log_tools import compact, delete_first, recovered, segment_file, verify_refuses
from tests.medium_tools import append_record, files, segment_start, segments
from tests.stores import append_reported, copied, whole_records
from tests.test_check_facts_stored import SPOILT

UP_SECTION = section(item(100, UP_DEFINED))
REPLACING_SECTION = section(item(900, UP_07_REPLACING), newest_end=1200)
# In the order of their names, which is not that of their identities: "up@" comes after
# "up2@", as "2" is 0x32 and "@" is 0x40.
SEVERAL = {
    "cpu_high": CPU_90,
    "up": UP,
    "up-b": up_with(name=b'"up-b"'),
    "up2": up_with(name=b'"up2"'),
    "\u00e9\U0001f600": ESCAPED,
}


def _snapshot(*entries: Recorded[CheckDefined], lsn: int = LSN, newest_end: int = 0) -> Snapshot:
    """At `lsn`, with these definitions, each under its name."""
    return snapshot_at(lsn, {entry.event.check: entry for entry in entries}, newest_end)


def _held(data: bytes, lsn: int = LSN) -> bool:
    """Whether a snapshot with this section is read, held to the judge: exactly what it says,
    or refused as corruption, by no other error."""
    payloads = sealed(body(data, lsn))
    told = told_by(data, lsn)
    if told is None:
        with pytest.raises(WALCorrupted):
            snapshot_codec.decode(payloads)
        return False
    snapshot = snapshot_codec.decode(payloads)
    assert snapshot.newest_end == told.newest_end
    assert {
        name: (entry.lsn, entry.event.at, entry.event.definition, entry.context)
        for name, entry in snapshot.definitions.items()
    } == told.definitions
    assert list(snapshot.definitions) == list(told.definitions)
    assert all(entry.event.check == name for name, entry in snapshot.definitions.items())
    assert snapshot_codec.encode(snapshot) == payloads
    return True


# --- the bytes -------------------------------------------------------------------------


def test_the_section_begins_with_the_newest_end() -> None:
    snapshot = _snapshot(Recorded(300, defined()), newest_end=1200)
    [payload] = snapshot_codec.encode(snapshot)
    literal = bytes.fromhex("b004000000000000 01000000 2c01000000000000 9c000000") + UP_DEFINED
    assert len(literal) == 180
    assert payload[-180:] == literal == section(item(300, UP_DEFINED), newest_end=1200)
    assert payload[0] == 10  # the snapshot's version
    assert [payload] == sealed(body(literal))
    assert snapshot_codec.decode([payload]) == snapshot


def test_the_section_holds_what_a_definition_replaced() -> None:
    snapshot = _snapshot(Recorded(900, defined(UP_07), context=(500,)))
    [payload] = snapshot_codec.encode(snapshot)
    literal = bytes(8) + bytes.fromhex("01000000 8403000000000000 a4000000") + UP_07_REPLACING
    assert payload[-188:] == literal
    assert [payload] == sealed(body(literal))
    assert snapshot_codec.decode([payload]) == snapshot


@pytest.mark.parametrize("newest_end", [0, 1, 299, 301, LSN - 1])
def test_a_newest_end_anywhere_before_the_snapshot_is_held(newest_end: int) -> None:
    # 0 is none: a log's first record is its segment's header, so nothing ended there. The
    # definition at LSN 300 may be older or newer.
    snapshot = _snapshot(Recorded(300, defined()), newest_end=newest_end)
    data = section(item(300, UP_DEFINED), newest_end=newest_end)
    assert snapshot_codec.encode(snapshot) == sealed(body(data))
    assert _held(data)
    # And with nothing left in force.
    assert _held(section(newest_end=newest_end))


def test_what_definitions_replaced_is_held_beside_an_end_and_one_in_force() -> None:
    # Each LSN is one away from another that it must not be.
    snapshot = _snapshot(
        Recorded(800, defined(CPU_80), context=(500,)),
        Recorded(502, defined()),
        Recorded(900, defined(SEVERAL["up2"]), context=(501,)),
        newest_end=499,
    )
    data = section(
        item(800, stored_of(CPU_80, AT, 500)),
        item(502, UP_DEFINED),
        item(900, stored_of(SEVERAL["up2"], AT, 501)),
        newest_end=499,
    )
    assert snapshot_codec.encode(snapshot) == sealed(body(data))
    assert _held(data)
    # A newest end of 0 is none, and so no LSN that a definition cites.
    assert _held(section(item(900, stored_of(UP_07, AT, 0))))


def test_a_snapshot_without_definitions_ends_in_a_count_of_zero() -> None:
    snapshot = empty_snapshot(LSN)
    assert (snapshot.definitions, snapshot.newest_end) == ({}, 0)
    [payload] = snapshot_codec.encode(snapshot)
    # Every byte there is, by hand: no config, whose place an earlier version had.
    assert payload[13:] == bytes.fromhex("0010000000000000") + bytes(4 * 5 + 1 + 4 * 3 + 8 + 4)
    assert [payload] == sealed(body(bytes(12)))
    assert snapshot_codec.decode([payload]) == snapshot


def test_definitions_are_written_in_the_order_of_their_names() -> None:
    entries = [Recorded(900 - i, defined(d, AT + i)) for i, d in enumerate(SEVERAL.values())]
    snapshot = _snapshot(*entries)
    assert list(snapshot.definitions) == list(SEVERAL)
    payloads = snapshot_codec.encode(snapshot)
    items = [item(900 - i, stored_of(d, AT + i)) for i, d in enumerate(SEVERAL.values())]
    assert payloads == sealed(body(section(*items)))
    assert snapshot_codec.encode(_snapshot(*reversed(entries))) == payloads
    back = snapshot_codec.decode(payloads)
    assert back == snapshot
    assert list(back.definitions) == list(SEVERAL)


@pytest.mark.parametrize("semantics", [b"1", b"2"])
def test_definitions_of_the_most_bytes_go_over_several_payloads(semantics: bytes) -> None:
    longest = up_of_size(16_384).replace(b'"semantics":1', b'"semantics":' + semantics)
    definitions = [longest.replace(b'"name":"up', b'"name":"' + b"%02d" % i) for i in range(12)]
    snapshot = _snapshot(*(Recorded(i, defined(d)) for i, d in enumerate(definitions)))
    payloads = snapshot_codec.encode(snapshot)
    assert len(payloads) == 4  # 12 x 16,407 bytes
    items = [item(i, stored_of(d)) for i, d in enumerate(definitions)]
    assert payloads == sealed(body(section(*items)))
    assert snapshot_codec.decode(payloads) == snapshot


@pytest.mark.parametrize("lsn", [0, 1, LSN - 1])
def test_a_definition_written_anywhere_before_the_snapshot_is_held(lsn: int) -> None:
    snapshot = _snapshot(Recorded(lsn, defined()))
    assert snapshot_codec.encode(snapshot) == sealed(body(section(item(lsn, UP_DEFINED))))
    assert _held(section(item(lsn, UP_DEFINED)))


def test_a_definition_is_held_whatever_semantics_the_release_implements(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    both = _snapshot(Recorded(0, defined(CPU_90)), Recorded(1, defined(OTHER_SEMANTICS)))
    payloads = snapshot_codec.encode(both)
    monkeypatch.setattr(check, "EVALUATION_SEMANTICS", 3)
    back = snapshot_codec.decode(payloads)
    assert back == both
    assert [entry.event.definition for entry in back.definitions.values()] == [
        CPU_90,
        OTHER_SEMANTICS,
    ]
    assert snapshot_codec.encode(back) == payloads


# --- what no snapshot holds: refused by the encoder, and by the decoder ----------------


@pytest.mark.parametrize(
    ("snapshot", "says"),
    [
        (lambda: snapshot_at(LSN, {"cpu_high": Recorded(1, defined())}), "cpu_high"),
        # An identity is no name.
        (lambda: snapshot_at(LSN, {UP_IDENTITY: Recorded(1, defined())}), UP_IDENTITY),
        (lambda: _snapshot(Recorded(LSN, defined())), str(LSN)),
        (lambda: _snapshot(Recorded(LSN + 1, defined())), str(LSN + 1)),
        (
            lambda: _snapshot(Recorded(100, defined()), Recorded(100, defined(CPU_90))),
            "two definitions at LSN 100",
        ),
        (lambda: _snapshot(Recorded(-1, defined())), "can't be encoded"),
        (lambda: _snapshot(Recorded(1, defined(at=2**63))), "can't be encoded"),
        (lambda: _snapshot(Recorded(9, defined(), context=(9,))), r"can't be encoded|LSN 9\b"),
        (
            lambda: _snapshot(
                Recorded(300, defined(CPU_80)), Recorded(900, defined(), context=(300,))
            ),
            rf"{UP_IDENTITY} replaced a definition at LSN 300\b",
        ),
        (
            lambda: _snapshot(
                Recorded(900, defined(CPU_80), context=(300,)), Recorded(300, defined())
            ),
            rf"{CPU_80_IDENTITY} replaced a definition at LSN 300\b",
        ),
        (
            lambda: _snapshot(Recorded(900, defined(UP_07), context=(500,)), newest_end=500),
            rf"{UP_07_IDENTITY} replaced a definition at LSN 500\b",
        ),
        (
            lambda: _snapshot(
                Recorded(800, defined(CPU_80), context=(500,)),
                Recorded(900, defined(UP_07), context=(500,)),
            ),
            rf"{UP_07_IDENTITY} replaced a definition at LSN 500\b",
        ),
        (lambda: _snapshot(newest_end=LSN), f"newest end.*{LSN}"),
        (lambda: _snapshot(newest_end=LSN + 1), f"newest end.*{LSN + 1}"),
        (lambda: _snapshot(Recorded(300, defined()), newest_end=300), "newest end.*300"),
        (
            lambda: _snapshot(
                Recorded(300, defined()), Recorded(100, defined(CPU_90)), newest_end=100
            ),
            "newest end.*100",
        ),
        (lambda: _snapshot(newest_end=-1), "can't be encoded"),
    ],
    ids=[
        "under another name",
        "under its identity",
        "at the snapshot's own LSN",
        "after the snapshot",
        "two at one LSN",
        "below LSN 0",
        "a time past an i64",
        "a definition that replaces itself",
        "one that replaces another in force, which comes before it",
        "one that replaces another in force, which comes after it",
        "one that replaces what a removal ended",
        "two that replace one",
        "a newest end at the snapshot's own LSN",
        "a newest end after the snapshot",
        "a newest end that is a definition",
        "a newest end that is the first of two definitions",
        "a newest end below LSN 0",
    ],
)
def test_what_a_snapshot_cannot_hold_is_refused_before_a_roll_writes(
    snapshot: Callable[[], Snapshot], says: str
) -> None:
    with pytest.raises(ValueError, match=says) as raised:
        snapshot_codec.encode(snapshot())
    assert not isinstance(raised.value, WALCorrupted)

    m = MemoryMedium()
    log = recovered(m, 1)
    append_reported(log, defined())
    before = files(m)

    def moved(lsn: int) -> Snapshot:
        # The same fault in the snapshot the log asks for, at the LSN it asks for.
        def _at(place: int) -> int:
            return place - LSN + lsn if place >= LSN else place

        wrong = snapshot()
        return snapshot_at(
            lsn,
            {
                key: dataclasses.replace(entry, lsn=_at(entry.lsn))
                for key, entry in wrong.definitions.items()
            },
            _at(wrong.newest_end),
        )

    with pytest.raises(ValueError, match=r"up@|cpu_high|LSN|can't be encoded"):
        log.roll(moved)
    assert files(m) == before
    log.close()


CPU_ITEM, UP_ITEM = item(300, stored_of(CPU_90)), item(100, UP_DEFINED)

# A section, and what the refusal says.
DAMAGED: dict[str, tuple[bytes, str]] = {
    "at the snapshot's own LSN": (section(item(LSN, UP_DEFINED)), "after its snapshot"),
    "after the snapshot": (section(item(LSN + 1, UP_DEFINED)), "after its snapshot"),
    "at the last LSN there is": (section(item(2**64 - 1, UP_DEFINED)), "after its snapshot"),
    "out of order": (section(UP_ITEM, CPU_ITEM), "definitions not sorted or not unique"),
    "in the order of the identities": (
        section(item(50, stored_of(SEVERAL["up2"])), UP_ITEM),
        "definitions not sorted or not unique",
    ),
    "one twice": (section(UP_ITEM, UP_ITEM), "definitions not sorted or not unique"),
    "one twice, at two LSNs and two times": (
        section(UP_ITEM, item(101, stored_of(UP, AT + 1))),
        "definitions not sorted or not unique",
    ),
    # A name has one definition in force, though the two are different checks.
    "two versions of one name": (
        section(CPU_ITEM, item(400, stored_of(CPU_80))),
        "definitions not sorted or not unique",
    ),
    "two versions of one name, by their identities": (
        section(item(400, stored_of(CPU_80)), CPU_ITEM),
        "definitions not sorted or not unique",
    ),
    # Two records cannot begin at one place in the log.
    "two at one LSN": (
        section(item(100, stored_of(CPU_90)), UP_ITEM),
        "two definitions at LSN 100",
    ),
    "a count of one over": (section(CPU_ITEM, UP_ITEM, count=3), "truncated"),
    "a count of one under": (section(CPU_ITEM, UP_ITEM, count=1), "trailing bytes"),
    "a count of none": (section(CPU_ITEM, UP_ITEM, count=0), "trailing bytes"),
    "the greatest count": (section(CPU_ITEM, UP_ITEM, count=2**32 - 1), "truncated"),
    "no section": (b"", "truncated"),
    "a length of one over": (section(item(100, UP_DEFINED, length=157)), "truncated"),
    "a length of one under": (section(item(100, UP_DEFINED, length=155)), "check defined"),
    "a length of none": (section(item(100, UP_DEFINED, length=0)), "check defined"),
    "the greatest length": (section(item(100, UP_DEFINED, length=2**32 - 1)), "truncated"),
    "a length over the next one's head": (
        section(item(300, stored_of(CPU_90), length=len(stored_of(CPU_90)) + 1), UP_ITEM),
        "check defined",
    ),
    "bytes after": (UP_SECTION + b"\0", "trailing bytes"),
    "a newest end and no more": (section()[:8], "truncated"),
    "a newest end at the snapshot's own LSN": (section(UP_ITEM, newest_end=LSN), "newest end"),
    "a newest end after the snapshot": (section(UP_ITEM, newest_end=LSN + 1), "newest end"),
    "a newest end at the last LSN there is": (
        section(UP_ITEM, newest_end=2**64 - 1),
        "newest end",
    ),
    "a newest end that is a definition": (section(UP_ITEM, newest_end=100), "newest end"),
    "a newest end that is the first of two": (
        section(CPU_ITEM, UP_ITEM, newest_end=300),
        "newest end",
    ),
    "a definition that replaces itself": (
        section(item(200, stored_of(UP_07, AT, 200))),
        "earlier",
    ),
    "a definition that replaces a later one": (
        section(item(200, stored_of(UP_07, AT, 201))),
        "earlier",
    ),
    "one that replaces another in force, which comes before it": (
        section(CPU_ITEM, item(340, stored_of(UP_07, AT, 300))),
        rf"{UP_07_IDENTITY} replaced a definition at LSN 300\b",
    ),
    "one that replaces another in force, which comes after it": (
        section(item(340, stored_of(CPU_80, AT, 100)), UP_ITEM),
        rf"{CPU_80_IDENTITY} replaced a definition at LSN 100\b",
    ),
    "one that replaces what a removal ended": (
        section(item(200, stored_of(UP_07, AT, 150)), newest_end=150),
        rf"{UP_07_IDENTITY} replaced a definition at LSN 150\b",
    ),
    "two that replace one": (
        section(item(300, stored_of(CPU_80, AT, 150)), item(200, stored_of(UP_07, AT, 150))),
        rf"{UP_07_IDENTITY} replaced a definition at LSN 150\b",
    ),
}


@pytest.mark.parametrize("case", DAMAGED)
def test_a_damaged_section_is_corruption(case: str) -> None:
    data, says = DAMAGED[case]
    assert not _held(data)
    with pytest.raises(WALCorrupted, match=says):
        snapshot_codec.decode(sealed(body(data)))


@pytest.mark.parametrize("case", SPOILT)
def test_a_definition_no_record_could_hold_is_corruption(case: str) -> None:
    payload, says = SPOILT[case]
    for items in ([item(100, payload)], [CPU_ITEM, item(100, payload)]):
        assert not _held(section(*items))
        with pytest.raises(WALCorrupted, match=rf"(?i){says}"):
            snapshot_codec.decode(sealed(body(section(*items))))


# --- the section, damaged everywhere under a right CRC ----------------------------------


def test_the_section_cut_anywhere_or_with_any_bit_flipped() -> None:
    assert _held(UP_SECTION)
    assert not any([_held(cut) for cut in cuts(UP_SECTION)])

    held = [_held(flipped) for flipped in bits_flipped(UP_SECTION)]
    assert len(held) == 1_440
    # NEWEST_END, 0: any one bit set below 4,096 is an LSN before the snapshot's, and none of
    # them is the definition's 100. COUNT; LSN, 100, still below 4,096 with any of its 12 lowest bits flipped; LENGTH;
    # SIGNATURE; AT, every value of which is a time; the definition's length; and its bytes,
    # any other of which is another check, which nothing but the log can contradict, as long
    # as it is a definition.
    expected = [True] * 12 + [False] * 52
    expected += [False] * 32 + [True] * 12 + [False] * 52 + [False] * 32 + [False] * 8
    expected += [True] * 64 + [False] * 16 + [is_stored(flipped) for flipped in bits_flipped(UP)]
    assert held == expected
    assert 0 < sum(expected[-1_160:]) < 1_160


def test_a_section_with_an_end_and_a_replacement_cut_anywhere_or_with_any_bit_flipped() -> None:
    assert _held(REPLACING_SECTION)
    assert not any([_held(cut) for cut in cuts(REPLACING_SECTION)])
    held = [_held(flipped) for flipped in bits_flipped(REPLACING_SECTION)]
    # NEWEST_END, 1,200, stays below 4,096 with any of its 12 lowest bits flipped, and is never
    # the definition's 900, which two bits part from it at least. COUNT. LSN, 900: without its
    # bit of 512 it is 388, below the 500 it cites; without its bit of 256 it is 644. LENGTH.
    # Then the stored bytes: SIGNATURE, AT, the LSN cited, 500, which must stay below 900.
    expected = [True] * 12 + [False] * 52 + [False] * 32
    expected += [True] * 9 + [False] + [True] * 2 + [False] * 52 + [False] * 32
    expected += [False] * 8 + [True] * 64 + [True] * 9 + [False] * 55 + [False] * 16
    expected += [is_stored(flipped) for flipped in bits_flipped(UP_07)]
    assert held == expected


def test_a_newest_end_with_a_bit_flipped_into_a_definition_s_lsn_is_corruption() -> None:
    # 1,200 and 1,201 are one bit apart, so a single flip can make the two one.
    data = section(item(1201, UP_DEFINED), newest_end=1200)
    held = [_held(flipped) for flipped in bits_flipped(data)]
    assert held[:64] == [False] + [True] * 11 + [False] * 52
    assert held[96:160] == [False] + [True] * 11 + [False] * 52


def test_a_cited_lsn_with_a_bit_flipped_into_one_that_it_may_not_be_is_corruption() -> None:
    # 500 is a bit from 501, 502 and 496: another's LSN, the newest end, and what another cites.
    # With a bit above 2^8 set it is no longer below the 900.
    data = section(
        item(800, stored_of(CPU_80, AT, 496)),
        item(501, UP_DEFINED),
        item(900, stored_of(SEVERAL["up2"], AT, 500)),
        newest_end=502,
    )
    assert _held(data)
    at = 8 * data.index((500).to_bytes(8, "little"))
    held = [_held(flipped) for flipped in bits_flipped(data)][at : at + 64]
    assert held == [False, False, False] + [True] * 6 + [False] * 55


def test_the_section_with_any_byte_inserted_anywhere() -> None:
    # In front of COUNT too: a byte more in NEWEST_END moves COUNT by one, to 256 at least.
    for sound in (UP_SECTION, REPLACING_SECTION):
        assert not any([_held(longer) for longer in bytes_inserted(sound)])


def test_a_definition_with_a_byte_inserted_and_its_lengths_right() -> None:
    # The lengths are true, so the definition's own rule is what is left to refuse it.
    longer = [
        UP[:at] + bytes([byte]) + UP[at:] for at in range(len(UP) + 1) for byte in b"a1" + STRUCTURE
    ]
    held = [_held(section(item(100, stored_of(one)))) for one in longer]
    assert held == [is_stored(one) for one in longer]
    assert any(held)


def test_several_definitions_with_any_bit_flipped_or_cut_anywhere() -> None:
    entries = zip((300, 200, 100), (CPU_90, UP, ESCAPED), strict=True)
    whole = section(*(item(lsn, stored_of(d)) for lsn, d in entries))
    assert _held(whole)
    assert not any([_held(cut) for cut in cuts(whole)])
    # The judge says of each flip what `_held` holds the codec to. Of each of the three it
    # takes 12 bits of the LSN and 64 of the time at least, and a name out of its place not.
    assert sum([_held(flipped) for flipped in bits_flipped(whole)]) > 3 * 76


def test_the_whole_body_with_any_bit_flipped_is_read_exactly_or_refused() -> None:
    read = 0
    for flipped in bits_flipped(body(REPLACING_SECTION)):
        payloads = sealed(flipped)
        try:
            snapshot = snapshot_codec.decode(payloads)
        except WALCorrupted:
            continue
        read += 1
        assert snapshot_codec.encode(snapshot) == payloads
        assert len(snapshot.definitions) == 1
    assert read > 76


# --- the logs that start from it --------------------------------------------------------


# What comes and goes: one alone, a second, the second changed, one gone, back again with a
# later time, one of other semantics in its place, and none at all.
HISTORY: list[Fact] = [
    (UP, AT),
    (CPU_90, AT + 1),
    (CPU_80, AT + 2),
    Gone("up", AT + 3),
    (UP, AT + 4),
    (OTHER_SEMANTICS, AT + 5),
    Gone("cpu_high", AT + 6),
    Gone("up", AT + 7),
    (UP, AT + 8),
]


@pytest.mark.parametrize("rolls", [1, 2, 3, 99], ids=["every", "other", "third", "never"])
def test_a_start_from_a_snapshot_is_one_from_the_whole_log(rolls: int) -> None:
    # A roll may come between any two facts, also between two of one start.
    m = MemoryMedium()
    log = recovered(m, 1)
    live = InForce()
    said: dict[int, tuple[Definitions, int]] = {}
    for number, fact in enumerate(HISTORY, 1):
        append_fact(log, live, fact)
        if number % rolls == 0:
            assert log.roll(live.snapshot)
            said[log.segments()[-1].start] = live.said(), live.newest_end
        assert state_of(copied(m)) == state_of(copied(m), full_read=True) == live.said()
    starts = [s.start for s in log.segments()]
    log.close()
    # Each segment begins with what was in force there, each definition at the LSN of its
    # own record and with what that says it replaced, however many segments ago that was; and
    # with the last removal before it.
    reader = LogReader(m, locked=False, full_read=True)
    _, events = reader.recover()
    facts = {entry.lsn: entry for entry in events}
    for start in starts[1:]:
        snapshot = reader.snapshot_of(start)
        assert (snapshot.definitions, snapshot.newest_end) == said[start]
        assert all(facts[one.lsn] == one for one in snapshot.definitions.values())
    reader.close()
    assert reader.first_snapshot() == empty_snapshot(0)
    assert starts[1:] == list(said)
    before = files(m)
    verify_log(m, None)
    assert files(m) == before


def test_compaction_and_retention_leave_what_is_in_force() -> None:
    # Each closed segment compacted, then the oldest deleted, one after another, until the
    # records of every definition are gone and only the snapshots say what is in force.
    m = MemoryMedium()
    log = recovered(m, 1)
    live = InForce()
    # And more segments of facts that define nothing, so that the hot tail holds no record
    # of a definition.
    for fact in [*HISTORY, *(DeliveryRestored(at) for at in (AT + 9, AT + 10, AT + 11))]:
        append_fact(log, live, fact)
        assert log.roll(live.snapshot)
    [held] = live.said().values()
    assert held.event == defined(UP, AT + 8)

    def asked() -> None:
        assert state_of(copied(m)) == state_of(copied(m), full_read=True) == live.said()

    asked()
    while (start := log.compactable()) is not None:
        compact(log, m, start)
        asked()
    assert any(s.compacted for s in log.segments())
    while len(log.segments()) > 2:
        delete_first(log, log.segments()[0].start)
        asked()
    assert log.segments()[0].start > held.lsn > live.newest_end > 0
    log.close()
    assert not any(rtype == 31 for name in segments(m) for _, rtype, _ in whole_records(m, name))
    # And a start that writes: it finds the same, and rolls on from it.
    log = LogWriter(m, 1)
    newest, events = log.recover()
    list(events)
    log.finish_recovery()
    assert newest.definitions == {"up": held}
    assert log.first_snapshot().definitions == {"up": held}
    assert newest.newest_end == log.first_snapshot().newest_end == live.newest_end
    append_fact(log, live, DeliveryRestored(AT + 12))
    assert log.roll(live.snapshot)
    log.close()
    assert state_of(m) == {"up": held}


# --- a damaged one in a log: refused, and nothing changes -------------------------------


def _rolled_on_disk(directory: Path) -> int:
    """A log of a closed segment and an active one that is its head alone, with `UP` in
    force; the active one's start."""
    directory.mkdir()
    with (
        DiskMedium(directory, base_of) as medium,
        contextlib.closing(recovered(medium, 1)) as log,
    ):
        live = InForce()
        append_fact(log, live, (UP, AT))
        assert log.roll(live.snapshot)
        return log.segments()[-1].start


def _reseal(path: Path, start: int, change: Callable[[bytes], list[bytes]]) -> None:
    """The snapshot of the segment in `path` is written again as the payloads `change` makes
    of its body, each in a record of its own with its CRC right, as is all after it."""
    medium = DiskMedium(path.parent.parent, base_of, read_only=True)
    file = medium.open(segment_file(start), start)
    records = list(file.recover(strict=True))
    file.close()
    medium.close()
    header, *payloads, end = records
    stream = b"".join(payload for _, _, payload in payloads)
    written, lsn = b"", start
    for rtype, payload in [
        header[1:],
        *((RecordType.SNAPSHOT, payload) for payload in change(stream[13:])),
        end[1:],
    ]:
        written += record_of(lsn, payload, rtype)
        lsn = start + len(written)
    path.write_bytes(written)


def _started(directory: Path) -> Definitions:
    with (
        DiskMedium(directory, base_of) as medium,
        contextlib.closing(LogWriter(medium)) as log,
    ):
        _, events = log.recover()
        in_force = InForce(log.first_snapshot())
        for entry in events:
            in_force.met(entry)
        log.finish_recovery()
    return in_force.said()


def test_a_snapshot_with_a_definition_is_what_a_disk_holds(tmp_path: Path) -> None:
    start = _rolled_on_disk(tmp_path / "log")
    active = tmp_path / "log" / segment_file(start)
    sound = active.read_bytes()
    _reseal(active, start, sealed)
    assert active.read_bytes() == sound
    before = tree(tmp_path / "log")
    [entry] = _started(tmp_path / "log").values()
    assert entry.event == defined()
    assert entry.lsn < start
    assert tree(tmp_path / "log") == before


@pytest.mark.parametrize("case", DAMAGED)
def test_a_damaged_section_under_right_crcs_refuses_the_start(tmp_path: Path, case: str) -> None:
    # Every CRC is right, of the record and of the snapshot: nothing but the section's own
    # rules is left to refuse it. Never taken for a roll cut short, which a start deletes.
    start = _rolled_on_disk(tmp_path / "log")
    data, says = DAMAGED[case]
    # The case's LSNs are said of a snapshot at 4,096; this one is elsewhere.
    data = data.replace(LSN.to_bytes(8, "little"), start.to_bytes(8, "little"))
    data = data.replace((LSN + 1).to_bytes(8, "little"), (start + 1).to_bytes(8, "little"))
    _reseal(
        tmp_path / "log" / segment_file(start),
        start,
        lambda _: sealed(body(data, start)),
    )
    _refuses_untouched(tmp_path / "log", says)


@pytest.mark.parametrize("case", SPOILT)
def test_a_spoilt_definition_in_a_snapshot_refuses_the_start(tmp_path: Path, case: str) -> None:
    start = _rolled_on_disk(tmp_path / "log")
    payload, says = SPOILT[case]
    _reseal(
        tmp_path / "log" / segment_file(start),
        start,
        lambda _: sealed(body(section(item(1, payload)), start)),
    )
    _refuses_untouched(tmp_path / "log", rf"(?i){says}")


# The config that lists `up`, as the versions before this one had it after the LSN: that it is
# there, its SHA's length, the time, a count, and the identity with its length.
CONFIG = (
    b"\1\0\0"
    + AT.to_bytes(8, "little")
    + b"\1\0\0\0"
    + len(UP_IDENTITY).to_bytes(2, "little")
    + UP_IDENTITY.encode()
)


@pytest.mark.parametrize("version", [7, 8, 9, 11])
def test_a_log_of_another_snapshot_version_is_refused_by_its_number(
    tmp_path: Path, version: int
) -> None:
    start = _rolled_on_disk(tmp_path / "log")

    def as_it_was(whole: bytes) -> list[bytes]:
        if version == 11:
            return sealed(whole, version)
        # No version before had a newest end: 9 had the section from its COUNT on, 8 the config
        # beside it, and 7 no definitions at all.
        head, count_on = whole[: -len(UP_SECTION)], whole[-len(UP_SECTION) + 8 :]
        if version == 9:
            return sealed(head + count_on, version)
        return sealed(head[:8] + CONFIG + head[8:] + (count_on if version == 8 else b""), version)

    _reseal(tmp_path / "log" / segment_file(start), start, as_it_was)
    _refuses_untouched(tmp_path / "log", f"unknown snapshot version {version}")


def _refuses_untouched(directory: Path, says: str) -> None:
    before = tree(directory)
    with pytest.raises(WALCorrupted, match=says):
        _started(directory)
    assert tree(directory) == before
    with (
        DiskMedium(directory, base_of, read_only=True) as medium,
        pytest.raises(WALCorrupted, match=says),
    ):
        verify_log(medium, None)
    assert tree(directory) == before


def _three_segments() -> tuple[MemoryMedium, list[int]]:
    """Segments whose snapshots each hold `UP`, the last two the hot tail; their starts."""
    m = MemoryMedium()
    log = recovered(m, 1)
    live = InForce()
    for fact in ((UP, AT), DeliveryRestored(AT + 1), DeliveryRestored(AT + 2)):
        append_fact(log, live, fact)
        assert log.roll(live.snapshot)
    log.close()
    return m, [segment_start(name) for name in segments(m)][1:]


@pytest.mark.parametrize("which", [0, 1, 2], ids=["older", "closed and hot", "active"])
@pytest.mark.parametrize(
    "byte",
    [0, 12, 19, 24, 28, 48],
    ids=["newest end", "lsn", "lsn's top", "signature", "at", "json"],
)
def test_one_bit_of_a_definition_flipped_in_any_segment_s_snapshot_is_found(
    which: int, byte: int
) -> None:
    # Its record's CRC and the snapshot's are right. In a segment a start reads, the section
    # refuses it, or the log before it does, where the damage is another sound section; or the
    # chain, for the first segment a start reads. In an older one, which a start holds to the
    # manifest unread, `verify` does.
    m, starts = _three_segments()
    name = segment_file(starts[which])
    records = whole_records(m, name)
    lsn, rtype, payload = records[1]
    assert rtype == RecordType.SNAPSHOT
    whole = bytearray(payload[13:])
    whole[byte - 180] ^= 1
    [resealed] = sealed(bytes(whole))
    records[1] = (lsn, rtype, resealed)
    m.replace(name, records, base_of(name))
    before = files(m)
    if which == 0:
        recovered(copied(m)).close()
        verify_refuses(
            m,
            "after its snapshot|check defined|snapshot disagree|does not follow the one before it",
        )
    else:
        with pytest.raises(WALCorrupted):
            recovered(m)
    assert files(m) == before


# --- a crash at every operation while such a snapshot is written ------------------------

# Five definitions of the most bytes: the snapshot is two records, so a crash comes between.
LONG = [up_of_size(16_384).replace(b'"name":"up', b'"name":"' + b"%02d" % i) for i in range(5)]
# A roll after the last definition, and after the removals of all but one.
WRITTEN: list[Fact] = [
    (UP, AT),
    *((long, AT) for long in LONG),
    (CPU_90, AT + 1),
    *(Gone(defined(long).check, AT + 1) for long in LONG),
    Gone("up", AT + 1),
]
ROLLS = (len(LONG) + 1, len(WRITTEN))


class Journal:
    """What a run was told is written, in order; and what it was writing."""

    def __init__(self) -> None:
        self.acked = 0

    def run(self, medium: Medium) -> None:
        """Every fact of `WRITTEN`, and the rolls."""
        self.acked = 0
        log = LogWriter(medium, 1)
        try:
            first, events = log.recover()
            assert [*events] == []
            log.finish_recovery()
            live = InForce(first)
            for fact in WRITTEN:
                append_fact(log, live, fact)
                self.acked += 1
                if self.acked in ROLLS:
                    assert log.roll(live.snapshot)
        finally:
            log.close()

    def check(self, medium: Medium) -> None:
        """A start finds a leading part of the facts, all that were acknowledged in it, and
        in force what those say; and it writes on and rolls from there."""
        log = LogWriter(medium, 1)
        _, events = log.recover()
        found = InForce(log.first_snapshot())
        for entry in events:
            found.met(entry)
        log.finish_recovery()
        possible = [_said_after(count) for count in range(self.acked, len(WRITTEN) + 1)][:2]
        assert _plain(found.said()) in possible, self.acked
        append_fact(log, found, (CPU_80, AT + 9))
        assert log.roll(found.snapshot)
        log.close()
        assert state_of(medium) == state_of(medium, full_read=True) == found.said()
        assert _plain(found.said())["cpu_high"] == AT + 9


def _plain(said: Definitions) -> dict[str, int]:
    """Without the LSNs, which a roll repeated after a crash moves."""
    return {name: entry.event.at for name, entry in said.items()}


def _said_after(count: int) -> dict[str, int]:
    """What the first `count` facts of `WRITTEN` say, from the facts alone."""
    held: dict[str, int] = {}
    for fact in WRITTEN[:count]:
        if isinstance(fact, Gone):
            del held[fact.check]
        elif isinstance(fact, tuple):
            held[defined(fact[0]).check] = fact[1]
    return held


def test_a_crash_at_any_write_of_a_log_with_definitions_recovers() -> None:
    journal = Journal()
    probe = MemoryMedium()
    journal.run(probe)
    snapshots = [
        sum(rtype == RecordType.SNAPSHOT for _, rtype, _ in whole_records(probe, name))
        for name in segments(probe)
    ]
    assert snapshots == [1, 2, 1]
    writes = for_each_failure(journal.run, journal.check)
    assert writes == sum(len(probe.content(name)) for name in probe.names())


def test_a_power_cut_at_any_call_of_a_log_with_definitions_recovers() -> None:
    journal = Journal()

    def run(ops: CachingOps) -> None:
        with DiskMedium(ops.root, base_of, ops=ops) as medium:
            journal.run(medium)

    def check(root: Path) -> None:
        with DiskMedium(root, base_of) as medium:
            journal.check(medium)

    assert for_each_syscall_failure(run, check) > 50


@pytest.mark.parametrize("partly", [False, True], ids=["refused", "short"])
def test_a_full_disk_at_any_call_of_a_log_with_definitions_recovers(*, partly: bool) -> None:
    # The process lives on: the write raises, the log is closed, and the next start finds
    # what a crash would have left, from the cache as it stands and from what is durable.
    journal = Journal()

    def run(ops: CachingOps) -> None:
        with DiskMedium(ops.root, base_of, ops=ops) as medium:
            journal.run(medium)

    with tempfile.TemporaryDirectory(prefix="gregoreo-full-") as scratch:
        probe = CachingOps(Path(scratch) / "probe")
        run(probe)
        allocating = [n for n, call in enumerate(probe.calls, 1) if call in ALLOCATING]
        assert {probe.calls[n - 1] for n in allocating} == ALLOCATING
        for n in allocating:
            for writeback in (False, True):
                ops = CachingOps(Path(scratch) / "log")
                ops.fail_after(n, torn=partly, dies=False)
                with pytest.raises(OSError, match=r"injected at|short write") as raised:
                    run(ops)
                assert not ops.failure_pending
                if not (partly and probe.calls[n - 1] == "write"):
                    assert raised.value.errno == errno.ENOSPC
                root = ops.crash(writeback=writeback)
                with DiskMedium(root, base_of) as medium:
                    journal.check(medium)
                shutil.rmtree(root)


def test_an_unfinished_snapshot_with_a_wrong_section_is_deleted_unread() -> None:
    # A roll cut short: no SNAPSHOT_END, so the segment holds no fact and the one before it
    # is the active one again, whatever the section says.
    m, starts = _three_segments()
    name = segment_file(starts[-1])
    header = whole_records(m, name)[0]
    m.replace(name, [header], base_of(name))
    spoilt = sealed(body(section(count=9), starts[-1]))
    for payload in spoilt:
        append_record(m, name, RecordType.SNAPSHOT, payload)
    log = recovered(m)
    assert name not in segments(m)
    assert log.segments()[-1].start == starts[-2]
    log.close()
    assert list(state_of(m)) == ["up"]
