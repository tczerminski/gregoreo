"""A snapshot in which a check has a section and nothing defines it: refused where it is
written and where it is read (docs/adr/0085, docs/adr/0086).

A start trusts a snapshot, and the oldest one retained is the one place that nothing in the
log contradicts. A section holds alerts that are open. With the definition lost, the start
would find nothing in force under that name: no removal, so nobody would ever close them.
"""

import dataclasses
import struct
import zlib

import pytest

from gregoreo.facts.domain import Recorded
from gregoreo.facts.domain.checks.definition import CheckDefined
from gregoreo.facts.domain.open_alerts import OpenAlertsState
from gregoreo.facts.domain.snapshot import Snapshot
from gregoreo.facts.infrastructure import snapshot_codec
from gregoreo.facts.infrastructure.medium import MemoryMedium
from gregoreo.facts.infrastructure.wal import WALCorrupted
from tests.check_facts import AT, CPU_80_IDENTITY, CPU_90, CPU_90_IDENTITY, UP, UP_IDENTITY
from tests.definitions_kept import cpu, up
from tests.medium_tools import files
from tests.stores import forge_snapshots, open_test_store, writer_of

DEFINED = {
    "cpu_high": Recorded(100, CheckDefined.of(CPU_90, AT)),
    "up": Recorded(284, CheckDefined.of(UP, AT)),
}
# VERSION, BODY_LENGTH and BODY_CRC32, then the body (gregoreo/facts/docs/formats.md).
HEAD = struct.Struct("<BQI")
# A definition in the section: its LSN, its length, and the payload of its record.
UP_BYTES = 8 + 4 + 11 + 145


def _snapshot(*defined: str, sections: tuple[str, ...]) -> Snapshot:
    return Snapshot(
        4_096,
        {identity: b"state" for identity in sections},
        (),
        OpenAlertsState((), ()),
        {},
        definitions={name: DEFINED[name] for name in defined},
    )


NAMES = ("cpu_high", "up")
BOTH = (CPU_90_IDENTITY, UP_IDENTITY)
ACCEPTED = {
    "both defined": _snapshot(*NAMES, sections=BOTH),
    # A check that is quarantined has no section, and its definition stays.
    "one without a section": _snapshot(*NAMES, sections=(UP_IDENTITY,)),
    "no section": _snapshot(*NAMES, sections=()),
    "nothing": _snapshot(sections=()),
}


@pytest.mark.parametrize("snapshot", ACCEPTED.values(), ids=ACCEPTED.keys())
def test_a_definition_is_asked_of_a_check_with_a_section_alone(snapshot: Snapshot) -> None:
    assert snapshot_codec.decode(snapshot_codec.encode(snapshot)) == snapshot


@pytest.mark.parametrize(
    ("defined", "sections", "missing"),
    [
        ((), BOTH, CPU_90_IDENTITY),
        (("up",), BOTH, CPU_90_IDENTITY),
        (("cpu_high",), BOTH, UP_IDENTITY),
        # A version that is not in force: its alerts closed when another took its place.
        (NAMES, (CPU_80_IDENTITY, UP_IDENTITY), CPU_80_IDENTITY),
        (NAMES, (CPU_80_IDENTITY, *BOTH), CPU_80_IDENTITY),
    ],
    ids=["none", "the first missing", "the last missing", "another version", "a version too many"],
)
def test_a_section_without_its_definition_is_refused_by_the_encoder(
    defined: tuple[str, ...], sections: tuple[str, ...], missing: str
) -> None:
    with pytest.raises(ValueError, match=missing):
        snapshot_codec.encode(_snapshot(*defined, sections=sections))


def test_a_section_without_its_definition_is_corruption() -> None:
    # The bytes no writer gives: the last definition cut out of a sound section, the count
    # one less, and the head right again.
    [stream] = snapshot_codec.encode(ACCEPTED["both defined"])
    body = bytearray(stream[HEAD.size :])
    section = len(body) - (4 + UP_BYTES + 8 + 4 + 11 + 156)
    assert body[section : section + 4] == struct.pack("<I", 2)
    body[section : section + 4] = struct.pack("<I", 1)
    del body[-UP_BYTES:]
    head = HEAD.pack(stream[0], len(body), zlib.crc32(body))
    with pytest.raises(WALCorrupted, match=UP_IDENTITY):
        snapshot_codec.decode([head + bytes(body)])


def test_a_roll_without_a_definition_is_refused_before_it_writes() -> None:
    medium = MemoryMedium()
    with open_test_store(medium, [up(), cpu(90.0)], None, lambda: AT, segment_size=1) as store:

        def without(snapshot: Snapshot) -> Snapshot:
            left = {k: v for k, v in snapshot.definitions.items() if k != "up"}
            return dataclasses.replace(snapshot, definitions=left)

        forge_snapshots(writer_of(store), without)
        before = files(medium)
        with pytest.raises(ValueError, match=UP_IDENTITY):
            store.roll_and_retain()
        assert files(medium) == before


def test_every_roll_of_a_store_passes_the_rule() -> None:
    # The store's own snapshots, whatever was added to it: a check subscribed at run time has
    # no definition, so it has no section either, and warms up again after a restart.
    medium = MemoryMedium()
    with open_test_store(medium, [up()], None, lambda: AT, segment_size=1) as store:
        store.subscribe(cpu(90.0))
        store.append({"__name__": "up"}, 1, 0.1)
        store.append({"__name__": "up"}, 2, 0.1)
        snapshot = store.snapshot(1 << 40)
        store.roll_and_retain()  # refused, were a section without its definition
    assert set(snapshot.checks) == {UP_IDENTITY}
    assert list(snapshot.definitions) == ["up"]
