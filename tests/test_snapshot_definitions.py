"""The definitions in force in a snapshot (docs/adr/0085): the section's bytes, damaged
everywhere under a right CRC, and the logs that start from it.

A start trusts its snapshot instead of the log before it, so what the section says must be
what the log said, or be refused. `tests/definitions_section.py` is the layout written a
second time, and the judge of damaged bytes.
"""

import contextlib
import errno
import shutil
import tempfile
from collections.abc import Callable
from pathlib import Path
from typing import Any

import pytest

from gregoreo.facts.domain import ConfigApplied, DomainEvent, Recorded
from gregoreo.facts.domain.audit import Audited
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
from tests.check_defined_bytes import bits_flipped, bytes_inserted, cuts, payload_of, record_of
from tests.check_facts import (
    AT,
    CPU_80,
    CPU_90,
    CPU_90_IDENTITY,
    ESCAPED,
    EVERY_KEY,
    OTHER_SEMANTICS,
    OTHER_SEMANTICS_IDENTITY,
    UP,
    UP_DEFINED,
    UP_IDENTITY,
)
from tests.definition_reference import is_stored
from tests.definitions_section import LSN, body, identity_of, item, sealed, section, told_by
from tests.deliver_runs import tree
from tests.disk_faults import ALLOCATING, CachingOps, for_each_syscall_failure
from tests.drawn_definitions import STRUCTURE, up_of_size, up_with
from tests.faults import for_each_failure
from tests.log_tools import compact, delete_first, recovered, segment_file, verify_refuses
from tests.medium_tools import append_record, files, segment_start, segments
from tests.stores import copied, whole_records
from tests.test_check_defined_record import SPOILT

type Definitions = dict[str, Recorded[CheckDefined]]

UP_SECTION = section(item(100, UP_DEFINED))
# In the order of their identities, which is not that of their names: "up2@" comes before
# "up@", as "2" is 0x32 and "@" is 0x40.
UP2 = up_with(name=b'"up2"')
SEVERAL = sorted([UP, UP2, CPU_90, CPU_80, EVERY_KEY, ESCAPED, OTHER_SEMANTICS], key=identity_of)


def defined(definition: bytes = UP, at: int = AT) -> CheckDefined:
    return CheckDefined.of(definition, at)


def _by_identity(*entries: Recorded[CheckDefined]) -> Definitions:
    return {entry.event.identity: entry for entry in entries}


def _snapshot(
    definitions: Definitions, listed: tuple[str, ...] | None = None, lsn: int = LSN
) -> Snapshot:
    """At `lsn`, with these definitions and a config that lists them, or `listed`."""
    config = ConfigApplied("", tuple(sorted(definitions)) if listed is None else listed, AT)
    return Snapshot(
        lsn, {}, (), empty_snapshot(lsn).open_alerts, {}, config, definitions=definitions
    )


def _held(data: bytes, listed: tuple[str, ...], lsn: int = LSN) -> bool:
    """Whether a snapshot with this section is read, held to the judge: exactly what it says,
    or refused as corruption, by no other error."""
    payloads = sealed(body(listed, data, lsn))
    told = told_by(data, listed, lsn)
    if told is None:
        with pytest.raises(WALCorrupted):
            snapshot_codec.decode(payloads)
        return False
    snapshot = snapshot_codec.decode(payloads)
    assert {
        identity: (entry.lsn, entry.event.at, entry.event.definition)
        for identity, entry in snapshot.definitions.items()
    } == told
    assert list(snapshot.definitions) == list(told)
    assert all(entry.event.identity == key for key, entry in snapshot.definitions.items())
    assert snapshot_codec.encode(snapshot) == payloads
    return True


# --- the bytes -------------------------------------------------------------------------


def test_the_section_is_a_count_and_each_fact_as_its_record() -> None:
    snapshot = _snapshot({UP_IDENTITY: Recorded(100, defined())})
    [payload] = snapshot_codec.encode(snapshot)
    literal = bytes.fromhex("01000000 6400000000000000 9c000000") + UP_DEFINED
    assert payload[-172:] == literal == UP_SECTION
    assert payload[0] == 8  # the snapshot's version
    assert [payload] == sealed(body([UP_IDENTITY], literal))
    assert snapshot_codec.decode([payload]) == snapshot


def test_a_snapshot_without_definitions_ends_in_a_count_of_zero() -> None:
    for snapshot in (empty_snapshot(LSN), _snapshot({}, (UP_IDENTITY,))):
        assert snapshot.definitions == {}
        [payload] = snapshot_codec.encode(snapshot)
        assert snapshot_codec.decode([payload]) == snapshot
        listed = None if snapshot.config is None else snapshot.config.identities
        assert [payload] == sealed(body(listed, bytes(4)))


def test_definitions_are_written_in_the_order_of_their_identities() -> None:
    entries = [Recorded(900 - i, defined(d, AT + i)) for i, d in enumerate(SEVERAL)]
    snapshot = _snapshot(_by_identity(*entries))
    names = ["cpu_high"] * 3 + ["up2", "up", "up", "\u00e9\U0001f600"]
    assert [entry.event.check for entry in snapshot.definitions.values()] == names
    payloads = snapshot_codec.encode(snapshot)
    items = [item(900 - i, payload_of(d, AT + i)) for i, d in enumerate(SEVERAL)]
    assert payloads == sealed(body(list(snapshot.definitions), section(*items)))
    assert snapshot_codec.encode(_snapshot(_by_identity(*reversed(entries)))) == payloads
    back = snapshot_codec.decode(payloads)
    assert back == snapshot
    assert list(back.definitions) == [identity_of(d) for d in SEVERAL]


@pytest.mark.parametrize("semantics", [b"1", b"2"])
def test_definitions_of_the_most_bytes_go_over_several_payloads(semantics: bytes) -> None:
    longest = up_of_size(16_384).replace(b'"semantics":1', b'"semantics":' + semantics)
    definitions = [longest.replace(b'"name":"up', b'"name":"' + b"%02d" % i) for i in range(12)]
    snapshot = _snapshot(
        _by_identity(*(Recorded(i, defined(d)) for i, d in enumerate(definitions)))
    )
    payloads = snapshot_codec.encode(snapshot)
    assert len(payloads) == 4  # 12 x 16,407 bytes and the config
    items = sorted((identity_of(d), item(i, payload_of(d))) for i, d in enumerate(definitions))
    assert payloads == sealed(body([i for i, _ in items], section(*(one for _, one in items))))
    assert snapshot_codec.decode(payloads) == snapshot


@pytest.mark.parametrize("lsn", [0, 1, LSN - 1])
def test_a_definition_written_anywhere_before_the_snapshot_is_held(lsn: int) -> None:
    snapshot = _snapshot({UP_IDENTITY: Recorded(lsn, defined())})
    assert snapshot_codec.encode(snapshot) == sealed(
        body([UP_IDENTITY], section(item(lsn, UP_DEFINED)))
    )
    assert _held(section(item(lsn, UP_DEFINED)), (UP_IDENTITY,))


def test_an_identity_the_config_lists_may_have_no_definition() -> None:
    # A projection that decides and is no check is listed, and has nothing to define it.
    listed = (CPU_90_IDENTITY, "plain@v", UP_IDENTITY)
    snapshot = _snapshot({UP_IDENTITY: Recorded(100, defined())}, listed)
    assert snapshot_codec.decode(snapshot_codec.encode(snapshot)) == snapshot
    assert _held(UP_SECTION, listed)


def test_a_definition_is_held_whatever_semantics_the_release_implements(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    both = sorted([UP, OTHER_SEMANTICS], key=identity_of)
    snapshot = _snapshot(_by_identity(*(Recorded(i, defined(d)) for i, d in enumerate(both))))
    payloads = snapshot_codec.encode(snapshot)
    monkeypatch.setattr(check, "EVALUATION_SEMANTICS", 3)
    back = snapshot_codec.decode(payloads)
    assert back == snapshot
    assert set(back.definitions) == {UP_IDENTITY, OTHER_SEMANTICS_IDENTITY}
    assert snapshot_codec.encode(back) == payloads


# --- what no snapshot holds: refused by the encoder, and by the decoder ----------------


@pytest.mark.parametrize(
    ("snapshot", "says"),
    [
        (lambda: _snapshot({UP_IDENTITY: Recorded(1, defined())}, ()), UP_IDENTITY),
        (
            lambda: _snapshot({UP_IDENTITY: Recorded(1, defined())}, (CPU_90_IDENTITY,)),
            UP_IDENTITY,
        ),
        (
            lambda: Snapshot(
                LSN,
                {},
                (),
                empty_snapshot(LSN).open_alerts,
                {},
                None,
                definitions={UP_IDENTITY: Recorded(1, defined())},
            ),
            UP_IDENTITY,
        ),
        (
            lambda: _snapshot(
                {CPU_90_IDENTITY: Recorded(1, defined())}, (CPU_90_IDENTITY, UP_IDENTITY)
            ),
            CPU_90_IDENTITY,
        ),
        (lambda: _snapshot({UP_IDENTITY: Recorded(LSN, defined())}), str(LSN)),
        (lambda: _snapshot({UP_IDENTITY: Recorded(LSN + 1, defined())}), str(LSN + 1)),
        (lambda: _snapshot({UP_IDENTITY: Recorded(-1, defined())}), "can't be encoded"),
        (lambda: _snapshot({UP_IDENTITY: Recorded(1, defined(at=2**63))}), "can't be encoded"),
    ],
    ids=[
        "an identity an empty config does not list",
        "an identity the config does not list",
        "without a config",
        "under another identity",
        "at the snapshot's own LSN",
        "after the snapshot",
        "below LSN 0",
        "a time past an i64",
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
    fact = defined()
    log.append(fact)
    before = files(m)

    def moved(lsn: int) -> Snapshot:
        # The same fault in the snapshot the log asks for, at the LSN it asks for.
        spoilt = snapshot()
        entries = {
            key: Recorded(entry.lsn - LSN + lsn if entry.lsn >= LSN else entry.lsn, entry.event)
            for key, entry in spoilt.definitions.items()
        }
        return Snapshot(
            lsn, {}, (), empty_snapshot(lsn).open_alerts, {}, spoilt.config, definitions=entries
        )

    with pytest.raises(ValueError, match=r"up@|cpu_high@|LSN|can't be encoded"):
        log.roll(moved)
    assert files(m) == before
    log.close()


BOTH = (CPU_90_IDENTITY, UP_IDENTITY)
CPU_ITEM, UP_ITEM = item(300, payload_of(CPU_90)), item(100, UP_DEFINED)

# A section, what the config lists, and what the refusal says.
DAMAGED: dict[str, tuple[bytes, tuple[str, ...], str]] = {
    "an identity the config does not list": (UP_SECTION, (CPU_90_IDENTITY,), UP_IDENTITY),
    "an identity an empty config does not list": (UP_SECTION, (), UP_IDENTITY),
    "at the snapshot's own LSN": (section(item(LSN, UP_DEFINED)), BOTH, "after its snapshot"),
    "after the snapshot": (section(item(LSN + 1, UP_DEFINED)), BOTH, "after its snapshot"),
    "at the last LSN there is": (
        section(item(2**64 - 1, UP_DEFINED)),
        BOTH,
        "after its snapshot",
    ),
    "out of order": (section(UP_ITEM, CPU_ITEM), BOTH, "definitions not sorted or not unique"),
    "one twice": (section(UP_ITEM, UP_ITEM), BOTH, "definitions not sorted or not unique"),
    "one twice, at two LSNs and two times": (
        section(UP_ITEM, item(101, payload_of(UP, AT + 1))),
        BOTH,
        "definitions not sorted or not unique",
    ),
    "a count of one over": (section(CPU_ITEM, UP_ITEM, count=3), BOTH, "truncated"),
    "a count of one under": (section(CPU_ITEM, UP_ITEM, count=1), BOTH, "trailing bytes"),
    "a count of none": (section(CPU_ITEM, UP_ITEM, count=0), BOTH, "trailing bytes"),
    "the greatest count": (section(CPU_ITEM, UP_ITEM, count=2**32 - 1), BOTH, "truncated"),
    "no section": (b"", BOTH, "truncated"),
    "a length of one over": (section(item(100, UP_DEFINED, length=157)), BOTH, "truncated"),
    "a length of one under": (
        section(item(100, UP_DEFINED, length=155)),
        BOTH,
        "check defined",
    ),
    "a length of none": (section(item(100, UP_DEFINED, length=0)), BOTH, "check defined"),
    "the greatest length": (section(item(100, UP_DEFINED, length=2**32 - 1)), BOTH, "truncated"),
    "a length over the next one's head": (
        section(item(300, payload_of(CPU_90), length=len(payload_of(CPU_90)) + 1), UP_ITEM),
        BOTH,
        "check defined",
    ),
    "bytes after": (UP_SECTION + b"\0", BOTH, "trailing bytes"),
}


@pytest.mark.parametrize("case", DAMAGED)
def test_a_damaged_section_is_corruption(case: str) -> None:
    data, listed, says = DAMAGED[case]
    assert not _held(data, listed)
    with pytest.raises(WALCorrupted, match=says):
        snapshot_codec.decode(sealed(body(listed, data)))


def test_definitions_without_a_config_are_corruption() -> None:
    with pytest.raises(WALCorrupted, match=UP_IDENTITY):
        snapshot_codec.decode(sealed(body(None, UP_SECTION)))
    assert snapshot_codec.decode(sealed(body(None, section()))) == empty_snapshot(LSN)


@pytest.mark.parametrize("case", SPOILT)
def test_a_definition_no_record_could_hold_is_corruption(case: str) -> None:
    payload, says = SPOILT[case]
    for items in ([item(100, payload)], [CPU_ITEM, item(100, payload)]):
        assert not _held(section(*items), BOTH)
        with pytest.raises(WALCorrupted, match=rf"(?i){says}"):
            snapshot_codec.decode(sealed(body(BOTH, section(*items))))


# --- the section, damaged everywhere under a right CRC ----------------------------------


def test_the_section_cut_anywhere_or_with_any_bit_flipped() -> None:
    listed = (UP_IDENTITY,)
    assert _held(UP_SECTION, listed)
    assert not any([_held(cut, listed) for cut in cuts(UP_SECTION)])

    held = [_held(flipped, listed) for flipped in bits_flipped(UP_SECTION)]
    assert len(held) == 1_376
    # COUNT; LSN, 100, still below 4,096 with any of its 12 lowest bits flipped; LENGTH;
    # SIGNATURE; AT, every value of which is a time; the definition's length and its bytes,
    # any other of which is another identity, that the config does not list.
    expected = [False] * 32 + [True] * 12 + [False] * 52 + [False] * 32 + [False] * 8
    expected += [True] * 64 + [False] * 16 + [False] * 1_160
    assert held == expected


def test_the_section_with_any_byte_inserted_anywhere() -> None:
    assert not any([_held(longer, (UP_IDENTITY,)) for longer in bytes_inserted(UP_SECTION)])


def test_a_definition_damaged_and_listed_as_what_it_became() -> None:
    # The identity is listed, so the definition's own rule is what is left to refuse it.
    def held(definition: bytes) -> bool:
        listed = (identity_of(definition),) if is_stored(definition) else (UP_IDENTITY,)
        return _held(section(item(100, payload_of(definition))), listed)

    flips = [held(flipped) for flipped in bits_flipped(UP)]
    assert flips == [is_stored(flipped) for flipped in bits_flipped(UP)]
    longer = [
        UP[:at] + bytes([byte]) + UP[at:] for at in range(len(UP) + 1) for byte in b"a1" + STRUCTURE
    ]
    assert [held(one) for one in longer] == [is_stored(one) for one in longer]
    assert any(flips)


def test_several_definitions_with_any_bit_flipped_or_cut_anywhere() -> None:
    listed = tuple(identity_of(d) for d in (CPU_90, OTHER_SEMANTICS, UP))
    entries = zip(
        (300, 200, 100), sorted([CPU_90, OTHER_SEMANTICS, UP], key=identity_of), strict=True
    )
    whole = section(*(item(lsn, payload_of(d)) for lsn, d in entries))
    assert _held(whole, listed)
    assert not any([_held(cut, listed) for cut in cuts(whole)])
    # Of each of the three: 12 bits of the LSN and 64 of the time.
    assert sum([_held(flipped, listed) for flipped in bits_flipped(whole)]) == 3 * 76


def test_the_whole_body_with_any_bit_flipped_is_read_exactly_or_refused() -> None:
    whole = body([UP_IDENTITY], UP_SECTION)
    names = range(whole.index(b"up@"), whole.index(b"up@") + len(UP_IDENTITY))
    for at, flipped in enumerate(bits_flipped(whole)):
        payloads = sealed(flipped)
        try:
            snapshot = snapshot_codec.decode(payloads)
        except WALCorrupted:
            continue
        # The config lists another identity, or none: the definition would be nobody's.
        assert at // 8 not in names
        assert snapshot_codec.encode(snapshot) == payloads
        assert set(snapshot.definitions) == {UP_IDENTITY}


# --- the logs that start from it --------------------------------------------------------


class InForce:
    """A reference of what a log says is in force: folded from its facts, nothing else.

    A definition is held from its record until a config leaves its identity out, and is in
    force while the last config lists it."""

    def __init__(self, start: Snapshot | None = None) -> None:
        self.config = None if start is None else start.config
        self.held: Definitions = {} if start is None else dict(start.definitions)

    def met(self, entry: Recorded[Any]) -> None:
        event: DomainEvent = entry.event
        if isinstance(event, ConfigApplied):
            self.config = event
            self.held = {i: held for i, held in self.held.items() if i in event.identities}
        elif isinstance(event, CheckDefined):
            self.held[event.identity] = Recorded(entry.lsn, event)

    def said(self) -> tuple[ConfigApplied | None, Definitions]:
        listed = () if self.config is None else self.config.identities
        return self.config, {i: held for i, held in sorted(self.held.items()) if i in listed}

    def snapshot(self, lsn: int) -> Snapshot:
        config, definitions = self.said()
        return Snapshot(
            lsn, {}, (), empty_snapshot(lsn).open_alerts, {}, config, definitions=definitions
        )


def _config(*definitions: bytes, at: int = AT) -> ConfigApplied:
    return ConfigApplied("", tuple(sorted(identity_of(d) for d in definitions)), at)


type Fact = tuple[bytes, int] | ConfigApplied

# What comes and goes: one alone, a second, the second changed, one gone, back again with a
# later time, one of other semantics, and none at all.
HISTORY: list[Fact] = [
    (UP, AT),
    _config(UP),
    (CPU_90, AT + 1),
    _config(CPU_90, UP),
    (CPU_80, AT + 2),
    _config(CPU_80, UP),
    _config(CPU_80),
    (UP, AT + 3),
    (OTHER_SEMANTICS, AT + 4),
    _config(CPU_80, UP, OTHER_SEMANTICS),
    _config(),
    (UP, AT + 5),
    _config(UP),
]


def _append(log: LogWriter, fact: Fact) -> list[Recorded[Any]]:
    """Append the fact, and audit it, as `ingest` does: retention deletes no segment before."""
    written: list[Recorded[Any]] = []
    if isinstance(fact, ConfigApplied):
        written += log.append(fact)
    else:
        written += log.append(defined(*fact))
    log.audit([Audited(entry.lsn, entry.event) for entry in written])
    return written


def _state(medium: Medium, *, full_read: bool = False) -> tuple[ConfigApplied | None, Definitions]:
    """What a reader of the log finds in force: the first snapshot it replays, then the facts
    from there on."""
    reader = LogReader(medium, locked=False, full_read=full_read)
    _, events = reader.recover()
    in_force = InForce(reader.first_snapshot())
    for entry in events:
        in_force.met(entry)
    reader.close()
    return in_force.said()


@pytest.mark.parametrize("rolls", ["every config", "every other config", "never"])
def test_a_start_from_a_snapshot_is_one_from_the_whole_log(rolls: str) -> None:
    m = MemoryMedium()
    log = recovered(m, 1)
    live = InForce()
    said: dict[int, tuple[ConfigApplied | None, Definitions]] = {}
    configs = 0
    for fact in HISTORY:
        for entry in _append(log, fact):
            live.met(entry)
        # Never between a definition and the config that lists it: a snapshot holds what a
        # config lists, so the definition would be in no snapshot.
        configs += isinstance(fact, ConfigApplied)
        due = (
            isinstance(fact, ConfigApplied)
            and {
                "every config": True,
                "every other config": configs % 2 == 0,
                "never": False,
            }[rolls]
        )
        if due:
            assert log.roll(live.snapshot)
            said[log.segments()[-1].start] = live.said()
        assert _state(copied(m)) == _state(copied(m), full_read=True) == live.said()
    starts = [s.start for s in log.segments()]
    log.close()
    # Each segment begins with what was in force there, each definition at the LSN of its
    # own record, however many segments ago that was.
    reader = LogReader(m, locked=False, full_read=True)
    _, events = reader.recover()
    facts = {entry.lsn: entry for entry in events}
    for start in starts[1:]:
        snapshot = reader.snapshot_of(start)
        assert (snapshot.config, snapshot.definitions) == said[start]
        assert all(facts[entry.lsn] == entry for entry in snapshot.definitions.values())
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
    for fact in HISTORY:
        for entry in _append(log, fact):
            live.met(entry)
        if isinstance(fact, ConfigApplied):
            assert log.roll(live.snapshot)
    # More segments of facts that define nothing, so that the hot tail holds no record
    # of a definition.
    for at in (AT + 6, AT + 7, AT + 8):
        for entry in _append(log, _config(UP, at=at)):
            live.met(entry)
        assert log.roll(live.snapshot)
    [held] = live.said()[1].values()
    assert held.event == defined(UP, AT + 5)

    def asked() -> None:
        assert _state(copied(m)) == _state(copied(m), full_read=True) == live.said()

    asked()
    while (start := log.compactable()) is not None:
        compact(log, m, start)
        asked()
    assert any(s.compacted for s in log.segments())
    while len(log.segments()) > 2:
        delete_first(log, log.segments()[0].start)
        asked()
    assert log.segments()[0].start > held.lsn
    log.close()
    assert not any(rtype == 29 for name in segments(m) for _, rtype, _ in whole_records(m, name))
    # And a start that writes: it finds the same, and rolls on from it.
    log = LogWriter(m, 1)
    newest, events = log.recover()
    list(events)
    log.finish_recovery()
    assert newest.definitions == {UP_IDENTITY: held}
    assert log.first_snapshot().definitions == {UP_IDENTITY: held}
    log.append(_config(UP, at=AT + 9))
    assert log.roll(live.snapshot)
    log.close()
    assert _state(m)[1] == {UP_IDENTITY: held}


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
        for fact in ((UP, AT), _config(UP)):
            for entry in _append(log, fact):
                live.met(entry)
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


def _started(directory: Path) -> tuple[ConfigApplied | None, Definitions]:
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
    config, definitions = _started(tmp_path / "log")
    assert config == _config(UP)
    [entry] = definitions.values()
    assert entry.event == defined()
    assert entry.lsn < start
    assert tree(tmp_path / "log") == before


@pytest.mark.parametrize("case", DAMAGED)
def test_a_damaged_section_under_right_crcs_refuses_the_start(tmp_path: Path, case: str) -> None:
    # Every CRC is right, of the record and of the snapshot: nothing but the section's own
    # rules is left to refuse it. Never taken for a roll cut short, which a start deletes.
    start = _rolled_on_disk(tmp_path / "log")
    data, listed, says = DAMAGED[case]
    # The case's LSNs are said of a snapshot at 4,096; this one is elsewhere.
    data = data.replace(LSN.to_bytes(8, "little"), start.to_bytes(8, "little"))
    data = data.replace((LSN + 1).to_bytes(8, "little"), (start + 1).to_bytes(8, "little"))
    _reseal(
        tmp_path / "log" / segment_file(start),
        start,
        lambda _: sealed(body(listed, data, start)),
    )
    _refuses_untouched(tmp_path / "log", says)


@pytest.mark.parametrize("case", SPOILT)
def test_a_spoilt_definition_in_a_snapshot_refuses_the_start(tmp_path: Path, case: str) -> None:
    start = _rolled_on_disk(tmp_path / "log")
    payload, says = SPOILT[case]
    _reseal(
        tmp_path / "log" / segment_file(start),
        start,
        lambda _: sealed(body((UP_IDENTITY,), section(item(1, payload)), start)),
    )
    _refuses_untouched(tmp_path / "log", rf"(?i){says}")


def test_a_log_of_the_snapshot_before_definitions_is_refused_by_its_number(tmp_path: Path) -> None:
    start = _rolled_on_disk(tmp_path / "log")
    # Version 7 as it was: this body without the section.
    _reseal(
        tmp_path / "log" / segment_file(start),
        start,
        lambda whole: sealed(whole[: -len(UP_SECTION)], version=7),
    )
    _refuses_untouched(tmp_path / "log", "unknown snapshot version 7")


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
    for fact in ((UP, AT), _config(UP), _config(UP, at=AT + 1), _config(UP, at=AT + 2)):
        for entry in _append(log, fact):
            live.met(entry)
        log.roll(live.snapshot)
    log.close()
    return m, [segment_start(name) for name in segments(m)][2:]


@pytest.mark.parametrize("which", [0, 1, 2], ids=["older", "closed and hot", "active"])
@pytest.mark.parametrize(
    "byte", [4, 11, 16, 20, 40], ids=["lsn", "lsn's top", "signature", "at", "json"]
)
def test_one_bit_of_a_definition_flipped_in_any_segment_s_snapshot_is_found(
    which: int, byte: int
) -> None:
    # Its record's CRC and the snapshot's are right. In a segment a start reads, the section
    # refuses it, or the chain does, where the damage is another sound section; in an older
    # one, which a start holds to the manifest unread, `verify` does. In the active segment
    # nothing chains the snapshot yet: a sound section that is not the log's passes there,
    # as every other section of a snapshot does.
    m, starts = _three_segments()
    name = segment_file(starts[which])
    records = whole_records(m, name)
    lsn, rtype, payload = records[1]
    assert rtype == RecordType.SNAPSHOT
    whole = bytearray(payload[13:])
    whole[byte - 172] ^= 1
    [resealed] = sealed(bytes(whole))
    records[1] = (lsn, rtype, resealed)
    m.replace(name, records, base_of(name))
    sound = byte in (4, 20)
    before = files(m)
    if which == 0:
        recovered(copied(m)).close()
        verify_refuses(m, "after its snapshot|check defined|does not follow the one before it")
    elif which == 2 and sound:
        recovered(copied(m)).close()
    else:
        with pytest.raises(WALCorrupted):
            recovered(m)
    assert files(m) == before


# --- a crash at every operation while such a snapshot is written ------------------------

# Five definitions of the most bytes: the snapshot is two records, so a crash comes between.
LONG = [up_of_size(16_384).replace(b'"name":"up', b'"name":"' + b"%02d" % i) for i in range(5)]
WRITTEN: list[Fact] = [
    (UP, AT),
    *((long, AT) for long in LONG),
    _config(UP, *LONG),
    (CPU_90, AT + 1),
    _config(CPU_90),
]


class Journal:
    """What a run was told is written, in order; and what it was writing."""

    def __init__(self) -> None:
        self.acked = 0

    def run(self, medium: Medium) -> None:
        """Every fact of `WRITTEN`, a roll after each config."""
        self.acked = 0
        log = LogWriter(medium, 1)
        try:
            first, events = log.recover()
            assert [*events] == []
            log.finish_recovery()
            live = InForce(first)
            for fact in WRITTEN:
                for entry in _append(log, fact):
                    live.met(entry)
                self.acked += 1
                if isinstance(fact, ConfigApplied):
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
        for fact in ((UP, AT + 9), _config(UP, at=AT + 9)):
            for entry in _append(log, fact):
                found.met(entry)
        assert log.roll(found.snapshot)
        log.close()
        assert _state(medium) == _state(medium, full_read=True) == found.said()
        assert _plain(found.said()) == (_config(UP, at=AT + 9), {UP_IDENTITY: AT + 9})


def _plain(
    said: tuple[ConfigApplied | None, Definitions],
) -> tuple[ConfigApplied | None, dict[str, int]]:
    """Without the LSNs, which a roll repeated after a crash moves."""
    config, definitions = said
    return config, {identity: entry.event.at for identity, entry in definitions.items()}


def _said_after(count: int) -> tuple[ConfigApplied | None, dict[str, int]]:
    """What the first `count` facts of `WRITTEN` say, from the facts alone."""
    config: ConfigApplied | None = None
    held: dict[str, int] = {}
    for fact in WRITTEN[:count]:
        if isinstance(fact, ConfigApplied):
            config = fact
            held = {i: at for i, at in held.items() if i in fact.identities}
        else:
            held[identity_of(fact[0])] = fact[1]
    listed = () if config is None else config.identities
    return config, {i: at for i, at in sorted(held.items()) if i in listed}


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
    spoilt = sealed(body((UP_IDENTITY,), section(count=9), starts[-1]))
    for payload in spoilt:
        append_record(m, name, RecordType.SNAPSHOT, payload)
    log = recovered(m)
    assert name not in segments(m)
    assert log.segments()[-1].start == starts[-2]
    log.close()
    assert list(_state(m)[1]) == [UP_IDENTITY]
