"""A snapshot in which the config lists a check, the check has a section, and nothing
defines it: refused where it is written and where it is read (docs/adr/0085).

A start trusts a snapshot, and the oldest one retained is the one place that nothing in the
log contradicts. A deciding projection that is no `Check` has no section, and is let through.
"""

import dataclasses
import struct
import zlib

import pytest

from gregoreo.facts.domain import ConfigApplied, Recorded
from gregoreo.facts.domain.checks.definition import CheckDefined
from gregoreo.facts.domain.open_alerts import OpenAlertsState
from gregoreo.facts.domain.snapshot import Snapshot
from gregoreo.facts.infrastructure import snapshot_codec
from gregoreo.facts.infrastructure.medium import MemoryMedium
from gregoreo.facts.infrastructure.wal import WALCorrupted
from tests.check_facts import AT, CPU_90, CPU_90_IDENTITY, UP, UP_IDENTITY
from tests.definitions_kept import cpu, up
from tests.medium_tools import files
from tests.stores import forge_snapshots, open_test_store, writer_of

DEFINED = {
    CPU_90_IDENTITY: Recorded(100, CheckDefined.of(CPU_90, AT)),
    UP_IDENTITY: Recorded(284, CheckDefined.of(UP, AT)),
}
# VERSION, BODY_LENGTH and BODY_CRC32, then the body (gregoreo/facts/docs/formats.md).
HEAD = struct.Struct("<BQI")
# A definition in the section: its LSN, its length, and the payload of its record.
UP_BYTES = 8 + 4 + 11 + 145


def _snapshot(*defined: str, listed: tuple[str, ...], sections: tuple[str, ...]) -> Snapshot:
    return Snapshot(
        4_096,
        {identity: b"state" for identity in sections},
        (),
        OpenAlertsState((), ()),
        {},
        ConfigApplied("", listed, AT),
        definitions={identity: DEFINED[identity] for identity in defined},
    )


BOTH = (CPU_90_IDENTITY, UP_IDENTITY)
ACCEPTED = {
    "both defined": _snapshot(*BOTH, listed=BOTH, sections=BOTH),
    # A check that is quarantined has no section, and its definition stays.
    "one without a section": _snapshot(*BOTH, listed=BOTH, sections=(UP_IDENTITY,)),
    # A deciding projection that is no `Check`.
    "one with neither": _snapshot(UP_IDENTITY, listed=BOTH, sections=(UP_IDENTITY,)),
    # A check added to the running store: it has a section and the config does not list it.
    "a section nobody lists": _snapshot(UP_IDENTITY, listed=(UP_IDENTITY,), sections=BOTH),
}


@pytest.mark.parametrize("snapshot", ACCEPTED.values(), ids=ACCEPTED.keys())
def test_a_definition_is_asked_of_a_listed_check_with_a_section_alone(snapshot: Snapshot) -> None:
    assert snapshot_codec.decode(snapshot_codec.encode(snapshot)) == snapshot


@pytest.mark.parametrize(
    ("defined", "missing"),
    [((), BOTH), ((UP_IDENTITY,), (CPU_90_IDENTITY,)), ((CPU_90_IDENTITY,), (UP_IDENTITY,))],
    ids=["none", "the first missing", "the last missing"],
)
def test_a_listed_check_without_a_definition_is_refused_by_the_encoder(
    defined: tuple[str, ...], missing: tuple[str, ...]
) -> None:
    with pytest.raises(ValueError, match=missing[0]):
        snapshot_codec.encode(_snapshot(*defined, listed=BOTH, sections=BOTH))


def test_a_listed_check_without_a_definition_is_corruption() -> None:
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
            left = {k: v for k, v in snapshot.definitions.items() if k != UP_IDENTITY}
            return dataclasses.replace(snapshot, definitions=left)

        forge_snapshots(writer_of(store), without)
        before = files(medium)
        with pytest.raises(ValueError, match=UP_IDENTITY):
            store.roll_and_retain()
        assert files(medium) == before


def test_every_roll_of_a_store_passes_the_rule() -> None:
    # The store's own snapshots, whatever was added to it: a check subscribed at run time has
    # a section, is in no config, and has no definition.
    medium = MemoryMedium()
    with open_test_store(medium, [up()], None, lambda: AT, segment_size=1) as store:
        store.subscribe(cpu(90.0))
        store.append({"__name__": "up"}, 1, 0.1)
        store.append({"__name__": "up"}, 2, 0.1)
        snapshot = store.snapshot(1 << 40)
    assert set(snapshot.checks) == set(BOTH)
    assert list(snapshot.definitions) == [UP_IDENTITY]
