"""The BUNDLE record: the facts of a bundle, a check's definition and its removal, as one
record of the log (docs/adr/0087).

A bundle is whole after a crash because it is one record, and each fact in it has an LSN of
its own. A definition that takes the place of another cites it, as a removal cites the
definition it ends, by a distance back from the fact and not from its record (docs/adr/0067).
So the bytes are pinned by hand (tests/check_facts.py, tests/bundle_bytes.py) and the damage
is swept, not drawn. A payload is read back exactly or refused with WALCorrupted, and which
of the two is told by a judge that shares no code with the decoder (`told_by`).

A record has at most one fact about a check, by its name: it is one decision, and two facts
would be two, whose order nobody reads.

A wrong cause is refused at three levels: in the payload alone (a distance of 0, into the
fact's own record or past the log's first byte, a signature nobody knows, a role too few or
too many), before the write (a cause that lies in no earlier record), and in the log (an LSN where no such definition begins). Whether
the definition cited was the one in force is asked by the start that replays it.

What a reading has not read it cannot look up. There a cause is no error: a start reads the
newest segments alone, and `verify`, which reads every one retained, says that a definition
is beyond retention (tests/test_verify.py).
"""

import contextlib
import itertools
import string
import sys
from collections.abc import Callable, Iterator
from dataclasses import FrozenInstanceError
from functools import partial
from pathlib import Path
from typing import Any, NamedTuple, override

import pytest

from bench.memlog import MemoryEventLog
from gregoreo.facts.domain import (
    Delivered,
    DeliveryRestored,
    DomainEvent,
    Recorded,
    TooLargeForTheLog,
)
from gregoreo.facts.domain.bundle import BUNDLE_FACTS, Bundle
from gregoreo.facts.domain.checks import Check, definition
from gregoreo.facts.domain.checks.definition import CheckDefined, CheckRemoved
from gregoreo.facts.infrastructure.disk_medium import DiskMedium
from gregoreo.facts.infrastructure.event_log import RecordType, decode_record
from gregoreo.facts.infrastructure.medium import MemoryMedium
from gregoreo.facts.infrastructure.segments import base_of
from gregoreo.facts.infrastructure.wal import WALCorrupted, encode_record, parse_records
from gregoreo.ingest.infrastructure.log_writer import LogWriter
from tests import audit_entries as ae
from tests.bundle_bytes import (
    BUNDLE,
    FIRST,
    UP_VERSION,
    bits_flipped,
    bytes_inserted,
    cuts,
    definition_of,
    payload_of,
    record_of,
    removal_of,
    told_by,
)
from tests.check_facts import (
    AT,
    CPU_90,
    CPU_90_IDENTITY,
    ESCAPED,
    EVERY_KEY,
    HOT_60,
    HOT_60_IDENTITY,
    HOT_65,
    HOT_70,
    NEW_IDENTITY,
    OTHER_SEMANTICS,
    THREE_FACTS,
    UP,
    UP_07,
    UP_07_IDENTITY,
    UP_BUNDLE,
    UP_IDENTITY,
)
from tests.definition_faults import LATER, NO_DEFINITIONS, NO_NUMBERS
from tests.definitions_in_force import defined
from tests.definitions_kept import cpu
from tests.deliver_runs import tree
from tests.drawn_definitions import KEYS, TOKENS, up_of_size, up_with
from tests.log_tools import recovered, refused_as_found, segment_file, verify_refuses
from tests.medium_tools import append_record, files
from tests.stores import append_reported, locked_reader, open_test_store
from tests.uncollected import steps_of

type Cited = tuple[int, ...]

LSN = 1000
UP_SIZE = 149  # `UP` in a record, its first of 12 + 149 bytes, the record of 17 more
UP_RECORD = 178


def removed(check: str = "up", version: str = UP_VERSION, at: int = AT) -> CheckRemoved:
    return CheckRemoved(check, version, at)


def removal_of_new() -> CheckRemoved:
    check, version = NEW_IDENTITY.split("@")
    return removed(check, version)


def encoded(*facts: tuple[Bundle.Fact, Cited], lsn: int = LSN, at: int = AT) -> bytes:
    from gregoreo.facts.infrastructure.bundle_codec import encode_bundle

    return encode_bundle(lsn, at, facts)


def decoded(payload: bytes, lsn: int = LSN) -> list[Recorded[Bundle.Fact]]:
    from gregoreo.facts.infrastructure.bundle_codec import decode_bundle

    return decode_bundle(lsn, payload)


# --- the kinds of fact -----------------------------------------------------------------


def test_the_kinds_of_fact_a_bundle_holds_have_a_row_each() -> None:
    # Stored numbers: another one would change what a log already written means.
    assert {kind.name: kind.value for kind in Bundle.FactKind} == {
        "CHECK_DEFINED": 1,
        "CHECK_REMOVED": 2,
    }
    assert dict(BUNDLE_FACTS) == {
        Bundle.FactKind.CHECK_DEFINED: Bundle.FactTraits(
            Bundle.FactKind.CHECK_DEFINED, "check", ends=False, greatest=16_384
        ),
        Bundle.FactKind.CHECK_REMOVED: Bundle.FactTraits(
            Bundle.FactKind.CHECK_REMOVED, "check", ends=True, greatest=255
        ),
    }
    rows: Any = BUNDLE_FACTS
    with pytest.raises(TypeError):
        del rows[Bundle.FactKind.CHECK_REMOVED]
    with pytest.raises(FrozenInstanceError):
        rows[Bundle.FactKind.CHECK_REMOVED].ends = False


def test_the_numbers_of_the_record_and_of_the_signatures() -> None:
    from gregoreo.facts.infrastructure.bundle_codec import REPLACING, REPORTED

    assert (RecordType(31), BUNDLE) == (RecordType.BUNDLE, 31)
    assert (REPORTED, REPLACING) == (0, 1)
    replaced = definition.REPLACED
    assert (replaced.name, replaced.kind) == ("replaced", CheckDefined)
    signatures = (
        definition.CHECK_DEFINED_SIGNATURE,
        definition.CHECK_DEFINED_REPLACING,
        definition.CHECK_REMOVED_SIGNATURE,
    )
    assert [(each.tag, each.role_names) for each in signatures] == [
        ("reported", ()),
        ("replacing", ("replaced",)),
        ("reported", ("defined",)),
    ]


# --- the bytes -------------------------------------------------------------------------


def test_a_record_of_one_definition_is_its_bytes() -> None:
    assert len(UP_BUNDLE) == 161
    assert encoded((defined(UP), ())) == UP_BUNDLE
    assert decoded(UP_BUNDLE) == [Recorded(1029, defined(UP))]
    assert list(decode_record(LSN, 31, UP_BUNDLE)) == [Recorded(1029, defined(UP))]
    assert payload_of(definition_of(UP)) == UP_BUNDLE  # and so does the writer of the other tests


def test_a_record_of_three_facts_gives_each_its_own_lsn() -> None:
    facts: list[tuple[Bundle.Fact, Cited]] = [
        (defined(UP), ()),
        (defined(HOT_65), (500,)),
        (removal_of_new(), (700,)),
    ]
    assert len(THREE_FACTS) == 355
    assert encoded(*facts) == THREE_FACTS
    # The cause of each is context: no fact in this record caused another.
    whole = [
        Recorded(1029, defined(UP)),
        Recorded(1178, defined(HOT_65), context=(500,)),
        Recorded(1339, removal_of_new(), context=(700,)),
    ]
    assert decoded(THREE_FACTS) == whole
    assert list(decode_record(LSN, 31, THREE_FACTS)) == whole
    new, version = NEW_IDENTITY.split("@")
    removal = removal_of(639, check=new, version=version)
    assert payload_of(definition_of(UP), definition_of(HOT_65, 678), removal) == THREE_FACTS


def test_the_whole_record_is_its_bytes() -> None:
    # The CRC, 0x28c97ad2, was worked out with `crc32` over LSN, TYPE and the payload.
    header = bytes.fromhex("d27ac928 63010000 e803000000000000 1f")
    record = encode_record(LSN, RecordType.BUNDLE, THREE_FACTS)
    assert record == header + THREE_FACTS
    assert len(record) == 372
    assert record_of(LSN, THREE_FACTS) == record


def test_the_order_of_the_facts_is_kept() -> None:
    a, b = (defined(UP), ()), (defined(HOT_65), (500,))
    assert [entry.event for entry in decoded(encoded(a, b))] == [a[0], b[0]]
    assert [entry.event for entry in decoded(encoded(b, a))] == [b[0], a[0]]


@pytest.mark.parametrize("at", [-(2**63), -1, 0, 1, 2**32, 2**63 - 1])
def test_every_time_an_i64_holds_is_kept_once_for_the_record(at: int) -> None:
    payload = payload_of(definition_of(UP), removal_of(300, check="hot"), at=at)
    own = LSN + FIRST + UP_SIZE
    assert encoded((defined(UP, at), ()), (removed("hot", at=at), (own - 300,)), at=at) == payload
    assert [entry.event.at for entry in decoded(payload)] == [at, at]
    assert _held(payload)


@pytest.mark.parametrize("back", [30, 255, 256, 2**32 - 1, 2**32, 2**63, 2**64 - 1])
def test_every_distance_a_u64_holds_is_kept(back: int) -> None:
    # Past 4 GiB too: a check lives longer than that much of the log.
    lsn = 2**64
    own = lsn + FIRST
    assert encoded((defined(UP), (own - back,)), lsn=lsn) == payload_of(definition_of(UP, back))
    assert encoded((removed(), (own - back,)), lsn=lsn) == payload_of(removal_of(back))
    for payload in (payload_of(definition_of(UP, back)), payload_of(removal_of(back))):
        assert _held(payload, lsn)


def test_a_distance_reaches_the_record_before_and_no_nearer() -> None:
    """Every cause lies before the effect's own record (docs/adr/0067). Whoever reports a fact
    learns its LSN from the answer to its bundle, so nobody could cite one of the same."""
    # The nearest byte before the record, and the one fact of a record of `UP` before it.
    for back in (30, 29 + UP_SIZE):
        for fact in (definition_of(UP_07, back), removal_of(back)):
            [entry] = decoded(payload_of(fact))
            assert entry.context == (OWN - back,)
            assert encoded((entry.event, entry.context)) == payload_of(fact)
    # The second fact of a record is no nearer to it, however far its own LSN is.
    for own, first in ((OWN, ()), (OWN + 153, (definition_of(HOT_60),))):
        event_of: list[tuple[Callable[[int], bytes], Bundle.Fact, str]] = [
            (lambda back: definition_of(UP_07, back), defined(UP_07), "replaced"),
            (removal_of, removed(), "defined"),
        ]
        for write, event, role in event_of:
            before: list[tuple[Bundle.Fact, Cited]] = [(defined(HOT_60), ())] if first else []
            for cited in {LSN, LSN + 1, OWN - 1, OWN, own - 1}:
                payload = payload_of(*first, write(own - cited))
                assert not _held(payload)
                with pytest.raises(WALCorrupted, match=rf"\b{own - cited}\b.*\b{role}\b"):
                    decoded(payload)
                with pytest.raises(ValueError, match="can't be encoded") as raised:
                    encoded(*before, (event, (cited,)))
                assert str(cited) in str(raised.value)
            assert _held(payload_of(*first, write(own - LSN + 1)))


def test_a_distance_reaches_the_log_s_first_byte_and_no_further() -> None:
    # No log holds an LSN below 0, so this is damage, whatever retention deleted: called
    # beyond retention, it would pass `verify`.
    for fact in (definition_of(UP, 300 + FIRST), removal_of(300 + FIRST)):
        [entry] = decoded(payload_of(fact), 300)
        assert entry.context == (0,)
        for lsn in (299, 0):
            with pytest.raises(WALCorrupted, match="distance"):
                decoded(payload_of(fact), lsn)


@pytest.mark.parametrize(
    "definition",
    [
        CPU_90,
        EVERY_KEY,
        ESCAPED,
        OTHER_SEMANTICS,
        up_of_size(255),
        up_of_size(256),
        up_of_size(16_384),
        up_of_size(16_384).replace(b'"semantics":1', b'"semantics":2'),
        *LATER.values(),
    ],
)
def test_a_definition_of_any_size_and_semantics_is_kept(definition: bytes) -> None:
    # 255 and 256 are on either side of LENGTH's second byte, 16,384 is the most there is.
    first, replacing = definition_of(definition), definition_of(definition, OWN - 500)
    for fact, cited in ((first, ()), (replacing, (500,))):
        assert encoded((defined(definition), cited)) == payload_of(fact)
        assert _held(payload_of(fact))


def test_a_name_and_a_version_of_any_length_are_kept_whole() -> None:
    # 255 and 256 are on either side of a LENGTH's second byte; a name may have 255 bytes
    # and a version as many in a check that no `Check` made.
    for check in ("a", "\u00e9" * 127, "n" * 255, "n" * 256):
        for version in ("v", UP_VERSION, "0" * 64, "v" * 256):
            payload = payload_of(removal_of(300, check=check, version=version))
            assert encoded((removed(check, version), (LSN + FIRST - 300,))) == payload
            assert _held(payload)


# --- what the encoder refuses ----------------------------------------------------------

OWN = LSN + FIRST

REFUSED: dict[str, Callable[[], list[tuple[Bundle.Fact, Cited]]]] = {
    "no fact": list,
    "a definition of two causes": lambda: [(defined(UP), (500, 700))],
    "a removal of none": lambda: [(removed(), ())],
    "a removal of two": lambda: [(removed(), (500, 500))],
    # A cause is of an earlier record: no fact of its own, none that comes after, not itself.
    "a definition of its own record": lambda: [(defined(UP), (LSN,))],
    "a removal of its own record": lambda: [(removed(), (LSN,))],
    "a definition of the fact before it": lambda: [(defined(HOT_60), ()), (defined(UP), (OWN,))],
    "a removal of the fact before it": lambda: [(defined(HOT_60), ()), (removed(), (OWN,))],
    "a definition of itself": lambda: [(defined(UP), (OWN,))],
    "a removal of itself": lambda: [(removed(), (OWN,))],
    "a definition of a later fact": lambda: [(defined(UP), (OWN + 1,))],
    "a removal of a later fact": lambda: [(removed(), (OWN + 1,))],
    "a definition of what no log holds": lambda: [(defined(UP), (-1,))],
    "a removal of what no log holds": lambda: [(removed(), (-1,))],
    # The record has one time, so another one would be lost without a word.
    "a definition of another time": lambda: [(defined(UP, AT + 1), ())],
    "a removal of another time": lambda: [(removed(at=AT - 1), (500,))],
    "a name no length can say": lambda: [(removed("n" * 65_536), (500,))],
    "a version no length can say": lambda: [(removed(version="v" * 65_536), (500,))],
}


@pytest.mark.parametrize("case", REFUSED)
def test_the_encoder_refuses_what_no_record_can_say(case: str) -> None:
    facts = REFUSED[case]()
    with pytest.raises(ValueError, match=r"can't be encoded|too long|\bfact 1\b") as raised:
        encoded(*facts)
    assert not isinstance(raised.value, WALCorrupted)


@pytest.mark.parametrize("at", [-(2**63) - 1, 2**63])
def test_the_encoder_refuses_a_time_past_an_i64(at: int) -> None:
    fact = defined(UP, at)
    with pytest.raises(ValueError, match="can't be encoded"):
        encoded((fact, ()), at=at)


def test_the_encoder_refuses_a_distance_past_a_u64() -> None:
    for fact in (defined(UP), removed()):
        assert encoded((fact, (1,)), lsn=2**64 - FIRST)  # a distance of 2^64 - 1
        with pytest.raises(ValueError, match="can't be encoded"):
            encoded((fact, (0,)), lsn=2**64 - FIRST)


# --- one fact about a check --------------------------------------------------------------


def _forged(lsn: int, facts: list[tuple[Bundle.Fact, Cited]]) -> bytes:
    """The payload of the record at `lsn` with these facts, whatever they are, by hand."""
    own, written = lsn + FIRST, []
    for event, cited in facts:
        back = [own - one for one in cited]
        written.append(
            definition_of(event.definition, *back)
            if isinstance(event, CheckDefined)
            else removal_of(*back, check=event.check, version=event.version)
        )
        own += len(written[-1])
    return payload_of(*written)


TWICE: dict[str, Callable[[int], list[tuple[Bundle.Fact, Cited]]]] = {
    "a removal, then a definition": lambda up: [(removed(), (up,)), (defined(UP_07), ())],
    "a definition, then a removal": lambda up: [(defined(UP_07), (up,)), (removed(), (up,))],
    "a definition, then its removal": lambda up: [
        (defined(UP_07), (up,)),
        (removed("up", "9ade02251a2fff72"), (up,)),
    ],
    "two definitions": lambda up: [(defined(UP_07), (up,)), (defined(OTHER_SEMANTICS), (up,))],
    "a definition twice": lambda up: [(defined(UP_07), (up,))] * 2,
    "a removal twice": lambda up: [(removed(), (up,))] * 2,
    "the first and the last of many": lambda up: [
        (removed(), (up,)),
        *_many(200, 250),
        (defined(UP_07), ()),
    ],
    "two in the middle of many": lambda up: [
        *_many(100, 250),
        (removed(), (up,)),
        (defined(UP_07), ()),
        *_many(100, 250, first=100),
    ],
}
"""Two facts about `up`, which is in force since the LSN given.

A removal and then a definition would be a redefinition that says it replaced nothing, and moves
the newest end, which a redefinition does not. The rest the replay refused, but one order of the
two is no better than the other: a record is one decision about each of its checks."""


# The kind of entity and its name, and no version: the two facts may be of two.
_NOT_ENCODED = "^a bundle can't be encoded: two facts about check up$"
_TWICE_READ = r"bundle record with two facts about check up(?!\S)"


@pytest.mark.parametrize("case", TWICE)
def test_two_facts_about_one_check_are_not_written(case: str) -> None:
    m, at = _log()
    log = recovered(m)
    before = files(m)
    facts = TWICE[case](at.up)
    with pytest.raises(ValueError, match=_NOT_ENCODED) as raised:
        encoded(*facts, lsn=at.end)
    assert not isinstance(raised.value, TooLargeForTheLog)
    with pytest.raises(ValueError, match=_NOT_ENCODED):
        log.append_bundle(facts, AT)
    assert files(m) == before
    # Refused, not broken: one of the two is written where they would have been.
    [recorded] = log.append_bundle([(defined(UP_07), (at.up,))], AT)
    assert recorded.lsn == at.end + FIRST
    log.close()


@pytest.mark.parametrize("case", TWICE)
def test_two_facts_about_one_check_in_a_record_are_damage(case: str) -> None:
    m, at = _log()
    payload = _forged(at.end, TWICE[case](at.up))
    assert told_by(at.end, payload) is None  # and so says the judge
    for read in (
        lambda: decoded(payload, at.end),
        lambda: list(decode_record(at.end, 31, payload)),
    ):
        with pytest.raises(WALCorrupted, match=_TWICE_READ):
            read()
    assert append_record(m, segment_file(0), BUNDLE, payload) == at.end
    refused_as_found(m, _TWICE_READ)
    refused_as_found(m, _TWICE_READ, full_read=True)
    verify_refuses(m, _TWICE_READ)
    before = files(m)
    for checks in ([], [Check("up", {"__name__": "up"}, 0.7)]):
        with pytest.raises(WALCorrupted, match=_TWICE_READ):
            open_test_store(m, checks)
        assert files(m) == before


def test_of_two_flaws_the_encoder_names_what_is_wrong_with_the_fact_alone() -> None:
    # A caller answers TooLargeForTheLog with a smaller bundle, so it comes before all else.
    up = (removed(), (500,))
    with pytest.raises(TooLargeForTheLog, match="fact 6 of a bundle"):
        encoded(up, up, *_many(4, 16_384))
    # A second fact about `up` that cites what it can't: what it cites is said, not its name.
    with pytest.raises(ValueError, match=r"^up@.* can't be encoded at LSN .* citing \(1000,\)$"):
        encoded(up, (defined(UP_07), (LSN,)))
    with pytest.raises(ValueError, match=rf"in a record of {AT}: written at {AT + 1}, citing"):
        encoded(up, (removed(at=AT + 1), (500,)))


def test_of_two_damages_the_decoder_names_the_first() -> None:
    twice = [removal_of(300), removal_of(300)]
    for payload in (payload_of(*twice, removal_of(0, check="hot")), payload_of(*twice) + b"\0"):
        with pytest.raises(WALCorrupted, match=_TWICE_READ):
            decoded(payload)
    with pytest.raises(WALCorrupted, match="has a distance of 0"):
        decoded(payload_of(removal_of(0, check="hot"), *twice))


def test_facts_about_checks_of_other_names_share_a_record() -> None:
    # A name that begins as another does, one of other case, and one that is an identity.
    names = ["up", "u", "up ", "Up", UP_IDENTITY]
    facts: list[tuple[Bundle.Fact, Cited]] = [(removed(name), (500,)) for name in names]
    payload = _forged(LSN, facts)
    assert encoded(*facts) == payload
    assert _held(payload)


def test_facts_about_one_check_are_a_record_each() -> None:
    # What the record above would have said, said right: the name ends, and begins anew.
    m, at = _log()
    log = recovered(m)
    [removal] = log.append_bundle([(removed(), (at.up,))], AT)
    [definition] = log.append_bundle([(defined(UP_07), ())], AT)
    log.close()
    for full_read in (False, True):
        assert _read(m, full_read=full_read)[-2:] == [removal, definition]
    with open_test_store(m, [cpu(90.0), Check("up", {"__name__": "up"}, 0.7)]) as store:
        found = store.snapshot(1 << 40)
    assert found.definitions["up"] == definition
    assert found.newest_end == removal.lsn


class _Compared(str):
    """A name that counts how often it is compared with another."""

    __slots__ = ()
    comparisons = 0

    @override
    def __eq__(self, other: object) -> bool:
        _Compared.comparisons += 1
        return str.__eq__(self, other)

    @override
    def __hash__(self) -> int:
        return str.__hash__(self)


def test_a_full_record_costs_steps_by_its_facts_and_not_by_their_pairs() -> None:
    """2,113 definitions of 27 bytes, the most there are of names of two letters: 12 + 31 each.
    To hold each against those before it would be 2.2 million steps."""
    most = (65_536 - 12) // 31
    names = ["".join(pair) for pair in itertools.product(string.ascii_letters, repeat=2)]
    facts: list[tuple[Bundle.Fact, Cited]] = [
        (defined(b'{"name":"%s","semantics":2}' % name.encode()), ()) for name in names[:most]
    ]
    assert (most, len(encoded(*facts))) == (2_113, 65_515)

    def _steps(work: Callable[[], object]) -> int:
        events = sys.monitoring.events
        return steps_of(work, events.JUMP, events.PY_START, events.PY_RESUME)

    half = facts[: most // 2]
    for write in (True, False):
        few, many = (
            _steps(partial(encoded, *some) if write else partial(decoded, encoded(*some)))
            for some in (half, facts)
        )
        assert many < 2.1 * few
    # What a step does not show: a search of a list is one call in C.
    _Compared.comparisons = 0
    removals = [(removed(_Compared(name)), (500,)) for name in names[:2_000]]
    encoded(*removals)
    assert _Compared.comparisons <= 2_000


# --- what fits -------------------------------------------------------------------------


def _many(count: int, size: int, *cited: int, first: int = 0) -> list[tuple[Bundle.Fact, Cited]]:
    """Definitions of one size, each of a check of its own: `n000`, `n001`, ..."""
    return [
        (defined(up_of_size(size - 2).replace(b'"name":"up"', b'"name":"n%03d"' % n)), cited)
        for n in range(first, first + count)
    ]


FITTING: dict[str, tuple[Callable[[], list[tuple[Bundle.Fact, Cited]]], int]] = {
    # 12 + n x (d + 4) is at most 65,536.
    "257 of 250 bytes": (lambda: _many(257, 250), 65_290),
    "3 of the greatest": (lambda: _many(3, 16_384), 49_176),
    "439 of 145": (lambda: _many(439, 145), 65_423),
    "to the last byte": (lambda: [*_many(3, 16_384), *_many(1, 16_356, first=3)], 65_536),
    "to the last byte, a cause among it": (
        lambda: [*_many(3, 16_384), *_many(1, 16_348, 500, first=3)],
        65_536,
    ),
    "to the last byte, a removal": (
        lambda: [*_many(3, 16_384), (removed("n" * 255, "v" * 16_091), (500,))],
        65_536,
    ),
}
TOO_LARGE: dict[str, tuple[Callable[[], list[tuple[Bundle.Fact, Cited]]], int]] = {
    "258 of 250 bytes": (lambda: _many(258, 250), 258),
    "4 of the greatest": (lambda: _many(4, 16_384), 4),
    "440 of 145": (lambda: _many(440, 145), 440),
    "a byte over": (lambda: [*_many(3, 16_384), *_many(1, 16_357, first=3)], 4),
    "a byte over, a cause among it": (
        lambda: [*_many(3, 16_384), *_many(1, 16_349, 500, first=3)],
        4,
    ),
    "a byte over, a removal": (
        lambda: [*_many(3, 16_384), (removed("n" * 255, "v" * 16_092), (500,))],
        4,
    ),
    "the first that does not, of several": (lambda: _many(300, 250), 258),
    "one alone": (lambda: [(removed("n" * 65_500), (500,))], 1),
}


@pytest.mark.parametrize("case", FITTING)
def test_what_fits_a_record(case: str) -> None:
    from gregoreo.facts.infrastructure.bundle_codec import fits

    facts, size = FITTING[case][0](), FITTING[case][1]
    assert fits(facts) is LogWriter.fits(facts) is None
    payload = encoded(*facts)
    assert len(payload) == size
    assert [(entry.event, entry.context) for entry in decoded(payload)] == facts


@pytest.mark.parametrize("case", TOO_LARGE)
def test_what_does_not_fit_is_refused_by_the_first_fact_that_does_not(case: str) -> None:
    from gregoreo.facts.infrastructure.bundle_codec import fits

    facts, place = TOO_LARGE[case][0](), TOO_LARGE[case][1]
    assert fits(facts) == LogWriter.fits(facts) == place - 1
    with pytest.raises(TooLargeForTheLog, match=rf"\bfact {place}\b"):
        encoded(*facts)


# --- the payload, damaged --------------------------------------------------------------


def _held(payload: bytes, lsn: int = LSN) -> bool:
    """Whether the payload is read, which has to be what the judge says; WALCorrupted is
    the only refusal, and what is read encodes back to these bytes. Through the codec and
    as a record of the log."""

    def _in_the_log() -> list[Recorded[Any]]:
        return list(decode_record(lsn, BUNDLE, payload))

    ways: list[Callable[[], list[Recorded[Any]]]] = [lambda: decoded(payload, lsn), _in_the_log]
    told = told_by(lsn, payload)
    for read in ways:
        try:
            found = read()
        except WALCorrupted:
            assert told is None, payload
            continue
        assert told is not None, payload
        at, facts = told
        assert found == [
            Recorded(
                fact.lsn,
                defined(fact.content, at)
                if isinstance(fact.content, bytes)
                else removed(*fact.content, at=at),
                context=fact.cited,
            )
            for fact in facts
        ]
        assert (
            encoded(*((entry.event, entry.context) for entry in found), lsn=lsn, at=at) == payload
        )
    return told is not None


def test_the_record_cut_anywhere_or_with_any_bit_flipped() -> None:
    assert _held(THREE_FACTS)
    assert not any([_held(cut) for cut in cuts(THREE_FACTS)])

    held = [_held(flipped) for flipped in bits_flipped(THREE_FACTS)]
    assert len(held) == 2_840

    def at(byte: int, size: int) -> list[bool]:
        return held[8 * byte : 8 * (byte + size)]

    assert all(at(0, 8))  # AT: every number is a time
    assert not any(at(8, 4))  # COUNT
    for fact in (12, 161, 322):
        assert not any(at(fact, 2))  # KIND and SIGNATURE
    # The distances, 678 and 639 of facts at 1178 and 1339: one of 2^11 or more reaches past
    # the log's first byte, and without its bit of 512 each cites its own record.
    assert at(163, 8) == [178 < 678 ^ 1 << bit <= 1178 for bit in range(64)]
    assert at(324, 8) == [339 < 639 ^ 1 << bit <= 1339 for bit in range(64)]
    assert not at(163, 8)[9] | at(324, 8)[9]
    assert not any(at(14, 2) + at(171, 2))  # the definitions' LENGTH
    # In a definition a flip is mostly no JSON; the rest is another one, of another identity.
    for start, size in ((16, 145), (173, 149)):
        assert any(at(start, size))
        assert not all(at(start, size))
    # In a string a flip is another name, and no UTF-8 where it sets the highest bit. That it
    # is not the name of what was defined is for the log to say.
    in_a_byte = [True] * 7 + [False]
    assert not any(at(332, 2) + at(337, 2))  # CHECK's LENGTH and VERSION's
    assert at(334, 3) == in_a_byte * 3
    assert at(339, 16) == in_a_byte * 16


def test_a_distance_of_one_bit_flipped_to_none_is_refused() -> None:
    for fact in (definition_of(UP, 32), removal_of(32)):
        held = [_held(flipped) for flipped in bits_flipped(payload_of(fact))][8 * 14 : 8 * 22]
        # 32 less its one bit; above, what reaches past the first byte of the log.
        assert held == [bit != 5 and 32 ^ 1 << bit <= OWN for bit in range(64)]


def test_the_record_with_any_byte_inserted_anywhere() -> None:
    # Short facts of both kinds, so that each place of a record is tried with each byte.
    payload = payload_of(
        definition_of(LATER["the least there is"]),
        definition_of(LATER["the least there is"].replace(b"up", b"hi"), 300),
        removal_of(300, check="no"),
    )
    assert _held(payload)
    held = [_held(longer) for longer in bytes_inserted(payload)]
    assert len(held) == (len(payload) + 1) * 256
    assert not any(held[-256:])  # after the end


def test_any_token_at_any_key_is_read_or_refused_as_the_judge_says() -> None:
    held = [
        _held(payload_of(definition_of(up_with(**{"semantics": semantics, key: token}), 300)))
        for semantics in (b"1", b"2")
        for key in KEYS
        for token in TOKENS
    ]
    assert len(KEYS) < held.count(True) < len(held)


SPOILT: dict[str, tuple[bytes, str]] = {
    "no fact": (payload_of(), ""),
    "a COUNT of 0 and a fact": (payload_of(definition_of(UP), count=0), ""),
    "a COUNT one over": (payload_of(definition_of(UP), count=2), ""),
    "a COUNT one under": (payload_of(definition_of(UP), removal_of(300), count=1), ""),
    "the greatest COUNT": (payload_of(definition_of(UP), count=2**32 - 1), ""),
    # Below 0 as an i32: a loop of that many facts makes none, and nothing is left over.
    "a COUNT of 2^31 and no fact": (payload_of(count=2**31), "truncated"),
    "the greatest COUNT and no fact": (payload_of(count=2**32 - 1), "truncated"),
    # The kinds, and the signatures of each, are closed lists.
    "kind 0": (payload_of(b"\0" + definition_of(UP)[1:]), "kind"),
    "kind 3": (payload_of(b"\3" + definition_of(UP)[1:]), "kind"),
    "kind 255 behind a sound fact": (
        payload_of(definition_of(UP), b"\xff" + removal_of(300)[1:]),
        r"kind of fact 255\b",
    ),
    "a definition of signature 2": (payload_of(definition_of(UP, signature=2)), "signature"),
    "a definition of signature 255": (
        payload_of(definition_of(UP, 300, signature=255)),
        r"signature 255\b",
    ),
    "a removal of signature 1": (payload_of(removal_of(300, signature=1)), "signature"),
    "a removal of signature 255": (
        payload_of(removal_of(300, signature=255)),
        r"signature 255\b",
    ),
    # The signature fixes how many roles there are, with no count to disagree: a role less
    # or more moves every field after it.
    "a replacing definition with no distance": (payload_of(definition_of(UP, signature=1)), ""),
    "a reported definition with one": (payload_of(definition_of(UP, 300, signature=0)), ""),
    "a replacing definition with two": (payload_of(definition_of(UP, 300, 300, signature=1)), ""),
    "a removal with no distance": (payload_of(removal_of()), ""),
    "a removal with two": (payload_of(removal_of(300, 300)), ""),
    **{
        f"{what} with a distance {how}": (payload_of(write(back)), "distance")
        for what, write in (
            ("a definition", lambda back: definition_of(UP, back)),
            ("a removal", removal_of),
        )
        for how, back in (
            ("of 0", 0),
            ("of 1", 1),
            ("to its record's first byte", FIRST),
            ("a byte past the log's start", OWN + 1),
            ("of 2^63", 2**63),
            ("of 2^64 - 1", 2**64 - 1),
        )
    },
    "a definition with a distance to the fact before it": (
        payload_of(definition_of(UP), definition_of(UP_07, UP_SIZE)),
        "distance",
    ),
    "a removal with a distance to the fact before it": (
        payload_of(definition_of(UP), removal_of(UP_SIZE)),
        "distance",
    ),
    # From the record's own LSN this one would be past the start; from the fact's it is not.
    "the second fact a byte past the log's start": (
        payload_of(definition_of(UP), removal_of(OWN + UP_SIZE + 1)),
        "distance",
    ),
    "a length of 65,535 and 3 bytes": (payload_of(b"\1\0\xff\xff" + UP[:3]), ""),
    # As an i16 it is -17: from the definition's place, a byte before the record's end.
    "a length of 65,519, a byte and a fact more": (
        payload_of(definition_of(UP, length=65_519) + b"\0", count=2),
        "",
    ),
    "a length one over": (payload_of(definition_of(UP, length=146)), ""),
    "a length one under": (payload_of(definition_of(UP, length=144)), ""),
    "a name longer than the record": (payload_of(removal_of(300)[:10] + b"\xff\xffabc"), ""),
    "a name of no UTF-8": (payload_of(removal_of(300, check=b"\xff\xfe")), ""),
    "a lone surrogate": (payload_of(removal_of(300, check=b"\xed\xa0\x80")), ""),
    "a version of no UTF-8": (payload_of(removal_of(300, version=b"\xff" * 16)), ""),
    "a byte after": (UP_BUNDLE + b"\0", ""),
    "a record twice": (UP_BUNDLE + UP_BUNDLE, ""),
    "empty": (b"", ""),
    "a header alone": (UP_BUNDLE[:12], ""),
    "less than one": (UP_BUNDLE[:11], ""),
    **{
        f"no definition: {case}": (payload_of(definition_of(UP), definition_of(bad)), says)
        for case, (bad, says) in NO_DEFINITIONS.items()
    },
}
"""Payloads that are no BUNDLE record's at LSN 1000, and what the refusal says."""


@pytest.mark.parametrize("case", SPOILT)
def test_a_spoilt_payload_is_refused_by_what_is_wrong(case: str) -> None:
    payload, says = SPOILT[case]
    assert not _held(payload)
    with pytest.raises(WALCorrupted, match=rf"(?i){says}"):
        decoded(payload)


@pytest.mark.parametrize("case", NO_DEFINITIONS)
def test_a_replacing_definition_that_is_none_is_refused(case: str) -> None:
    bad, says = NO_DEFINITIONS[case]
    payload = payload_of(definition_of(bad, 300))
    assert not _held(payload)
    with pytest.raises(WALCorrupted, match=rf"(?i){says}"):
        decoded(payload)


def test_a_distance_is_counted_from_the_fact_and_not_from_its_record() -> None:
    payload = payload_of(definition_of(UP), removal_of(OWN + UP_SIZE, check="hot"))
    assert _held(payload)  # to the log's first byte, further than the record is from it
    assert decoded(payload)[1].context == (0,)


# --- the whole record, damaged ---------------------------------------------------------


@pytest.mark.parametrize("next_one", [b"", record_of(LSN + 372, UP_BUNDLE)])
def test_a_whole_record_with_any_damage_is_refused(next_one: bytes) -> None:
    # Alone, and with a record after it: what a file closed for writing holds. There the
    # CRC and the LSN leave no damage that is read as a fact, not even one in AT.
    record = record_of(LSN, THREE_FACTS)
    whole = parse_records(record + next_one, LSN)
    assert whole[0] == (LSN, 31, THREE_FACTS)
    assert len(whole) == 1 + bool(next_one)

    def _damaged() -> Iterator[bytes]:
        yield from (cut for cut in cuts(record) if cut + next_one)
        yield from bits_flipped(record)

    count = 0
    for damaged in _damaged():
        with pytest.raises(WALCorrupted):
            parse_records(damaged + next_one, LSN)
        count += 1
    assert count == 371 + bool(next_one) + 2_976


def test_a_whole_record_with_any_byte_inserted_anywhere_is_refused() -> None:
    record = record_of(LSN, payload_of(removal_of(300)))
    for next_one in (b"", record_of(LSN + len(record), UP_BUNDLE)):
        assert parse_records(record + next_one, LSN)[0] == (LSN, 31, record[17:])
        for damaged in bytes_inserted(record):
            with pytest.raises(WALCorrupted):
                parse_records(damaged + next_one, LSN)


# --- the log: written ------------------------------------------------------------------


class Facts(NamedTuple):
    """The LSNs of the facts in `_log`, and where it ends."""

    cpu: int
    delivered: int
    up: int
    restored: int
    end: int


def _log() -> tuple[MemoryMedium, Facts]:
    """A log of one segment: two definitions with a delivery between them, and a fact that is
    no check's."""
    m = MemoryMedium()
    log = recovered(m)
    cpu = append_reported(log, defined(CPU_90))
    [delivered] = log.append(Delivered((ae.delivery(1),)))
    up = append_reported(log, defined(UP))
    [restored] = log.append(DeliveryRestored(AT))
    end = m.size(segment_file(0))
    log.close()
    return m, Facts(cpu.lsn, delivered.lsn, up.lsn, restored.lsn, end)


def _read(m: MemoryMedium, *, full_read: bool = False) -> list[Recorded[Any]]:
    log = LogWriter(m, new_reader=locked_reader(full_read=full_read))
    try:
        return list(log.recover()[1])
    finally:
        log.close()


def test_each_fact_is_written_with_the_distance_to_what_it_cites() -> None:
    m, at = _log()
    log = recovered(m)
    first, second = at.end + FIRST, at.end + FIRST + 157
    written = log.append_bundle([(defined(UP_07), (at.up,)), (_cpu_removed(), (at.cpu,))], AT)
    log.close()
    assert written == [
        Recorded(first, defined(UP_07), context=(at.up,)),
        Recorded(second, _cpu_removed(), context=(at.cpu,)),
    ]
    name, version = CPU_90_IDENTITY.split("@")
    assert m.content(segment_file(0))[-1] == (
        at.end,
        31,
        payload_of(
            definition_of(UP_07, first - at.up),
            removal_of(second - at.cpu, check=name, version=version),
        ),
    )
    for full_read in (False, True):
        assert _read(m, full_read=full_read)[-2:] == written


def test_the_lsn_after_a_name_counts_its_bytes_and_not_its_letters() -> None:
    from gregoreo.facts.infrastructure.bundle_codec import fact_lsns

    # KIND, SIGNATURE, the distance, 4 letters in 7 bytes, and the version, each with a LENGTH.
    size = 2 + 8 + 2 + 7 + 2 + 16
    first = LSN + FIRST
    assert list(fact_lsns(LSN, [(removed("żółw", "f28eb6c4bca665e9"), (300,))])) == [
        first,
        first + size,
    ]


def test_the_log_that_keeps_nothing_answers_for_a_bundle_too() -> None:
    # The store's log in a benchmark, whose LSNs count the facts.
    log = MemoryEventLog()
    assert log.end() == 0
    log.append_bundle([(defined(UP), ())], AT)
    assert log.append_bundle([(defined(UP_07), (0,)), (defined(HOT_60), ())], AT) == [
        Recorded(1, defined(UP_07), context=(0,)),
        Recorded(2, defined(HOT_60)),
    ]
    assert log.end() == 3
    # It has no records, so nothing is too much for one.
    assert log.fits(_many(4, 16_384)) is None


def _cpu_removed() -> CheckRemoved:
    check, version = CPU_90_IDENTITY.split("@")
    return removed(check, version)


WRONG_CAUSES: dict[str, Callable[[Facts], Cited]] = {
    "none": lambda _: (),
    "two": lambda at: (at.up, at.up),
    "a definition and a fact that is no check's": lambda at: (at.up, at.restored),
    "itself": lambda at: (at.end + FIRST,),
    "a later fact": lambda at: (at.end + FIRST + 1,),
    "its own record": lambda at: (at.end,),
    "the byte before the fact": lambda at: (at.end + FIRST - 1,),
    "before the log": lambda _: (-1,),
}


@pytest.mark.parametrize(
    ("kind", "case"),
    # A definition that cites nothing is a first one.
    [("definition", case) for case in WRONG_CAUSES if case != "none"]
    + [("removal", case) for case in WRONG_CAUSES],
)
def test_a_fact_whose_cause_no_record_can_say_is_not_written(kind: str, case: str) -> None:
    m, at = _log()
    log = recovered(m)
    before = files(m)
    fact: Bundle.Fact = defined(UP_07) if kind == "definition" else removed()
    with pytest.raises(ValueError, match="can't be encoded"):
        log.append_bundle([(fact, WRONG_CAUSES[case](at))], AT)
    assert files(m) == before
    # Refused, not broken: the next fact is written where this one would have been.
    [recorded] = log.append_bundle([(fact, (at.up,))], AT)
    assert recorded.lsn == at.end + FIRST
    log.close()


@pytest.mark.parametrize("of", ["the fact before it", "its own record"])
def test_a_fact_that_cites_one_of_its_own_bundle_is_not_written(of: str) -> None:
    m, at = _log()
    log = recovered(m)
    before = files(m)
    name, version = HOT_60_IDENTITY.split("@")
    first: tuple[Bundle.Fact, Cited] = (defined(HOT_60), ())
    cited = at.end + (FIRST if of == "the fact before it" else 0)
    for fact in (defined(HOT_65), removed(name, version)):
        with pytest.raises(ValueError, match="can't be encoded"):
            log.append_bundle([first, (fact, (cited,))], AT)
        assert files(m) == before
    # A bundle later it is a fact of the record before, the last of it, and cited like any.
    [hot] = log.append_bundle([first], AT)
    assert hot.lsn == at.end + FIRST
    [replacing] = log.append_bundle([(defined(HOT_65), (hot.lsn,))], AT)
    log.close()
    for full_read in (False, True):
        assert _read(m, full_read=full_read)[-2:] == [hot, replacing]


def test_one_fact_that_cannot_be_written_refuses_the_whole_bundle() -> None:
    m, at = _log()
    log = recovered(m)
    before = files(m)
    sound: tuple[Bundle.Fact, Cited] = (defined(HOT_60), ())
    for bad, kind in (
        ([sound, (removed(), ())], ValueError),
        ([(removed(), ()), sound], ValueError),
        ([sound, (removed(at=AT + 1), (at.up,))], ValueError),
        ([(removed(at=AT + 1), (at.up,))], ValueError),  # alone, of another time than AT
        ([], ValueError),
        ([sound, *_many(4, 16_384)], TooLargeForTheLog),
    ):
        with pytest.raises(kind):
            log.append_bundle(bad, AT)
        assert files(m) == before
    late = 2**63
    with pytest.raises(ValueError, match="can't be encoded"):
        log.append_bundle([(defined(HOT_60, late), ())], late)
    assert files(m) == before
    [recorded] = log.append_bundle([sound], AT)
    assert recorded == Recorded(at.end + FIRST, defined(HOT_60))
    log.close()


# --- the log: a cause that lands on anything else --------------------------------------

ELSEWHERE: dict[str, Callable[[Facts], int]] = {
    "a byte into the definition": lambda at: at.up + 1,
    "the definition's content": lambda at: at.up + 4,
    "the last byte of the definition": lambda at: at.up + UP_SIZE - 1,
    "a byte before the definition": lambda at: at.up - 1,
    "the record the definition is in": lambda at: at.up - FIRST,
    "a delivery": lambda at: at.delivered,
    "a fact that is no check's": lambda at: at.restored,
    "another check's definition": lambda at: at.cpu,
    "the segment's header": lambda _: 0,
    "the last byte before its record": lambda at: at.end - 1,
}
CITING: dict[str, tuple[Callable[[int], bytes], str]] = {
    "replaced": (lambda back: definition_of(UP_07, back), f"{UP_07_IDENTITY} defined"),
    "defined": (removal_of, f"{UP_IDENTITY} removed"),
}
"""A fact by its role: its bytes, given the distance, and what a refusal says of it."""


@pytest.mark.parametrize("case", ELSEWHERE)
@pytest.mark.parametrize("role", CITING)
def test_a_fact_that_cites_anything_but_the_definition_refuses_the_log(
    role: str, case: str
) -> None:
    m, at = _log()
    write, said = CITING[role]
    cited = ELSEWHERE[case](at)
    payload = payload_of(write(at.end + FIRST - cited))
    assert append_record(m, segment_file(0), BUNDLE, payload) == at.end
    says = rf"{said}.*\b{cited}\b"
    refused_as_found(m, says)
    refused_as_found(m, says, full_read=True)
    verify_refuses(m, says)


@pytest.mark.parametrize("cited", ["the fact before it", "its record", "the byte before it"])
@pytest.mark.parametrize("role", CITING)
def test_a_fact_that_cites_its_own_record_refuses_the_log(role: str, cited: str) -> None:
    # Under a right CRC, and the fact before it is the very definition it could end.
    m, at = _log()
    write, _ = CITING[role]
    back = {"the fact before it": UP_SIZE, "its record": UP_SIZE + FIRST, "the byte before it": 1}
    payload = payload_of(definition_of(UP), write(back[cited]))
    assert append_record(m, segment_file(0), BUNDLE, payload) == at.end
    says = rf"distance.*\b{back[cited]}\b.*\b{role}\b"
    refused_as_found(m, says)
    refused_as_found(m, says, full_read=True)
    verify_refuses(m, says)


@pytest.mark.parametrize("role", CITING)
def test_a_fact_that_cites_a_removal_refuses_the_log(role: str) -> None:
    # Of the same check, and a fact that begins at the LSN cited: only its kind is wrong.
    m, at = _log()
    write, said = CITING[role]
    log = recovered(m)
    removal = append_reported(log, removed(), at.up).lsn
    log.close()
    second = m.size(segment_file(0))
    payload = payload_of(write(second + FIRST - removal))
    assert append_record(m, segment_file(0), BUNDLE, payload) == second
    says = rf"{said}.*\b{removal}\b"
    refused_as_found(m, says)
    refused_as_found(m, says, full_read=True)
    verify_refuses(m, says)


@pytest.mark.parametrize(
    ("check", "version"),
    [
        ("cpu_high", "090f20e6dd22216f"),  # the name's other version
        ("up", "f28eb6c4bca665e9"),  # the version of the definition cited, another name
        ("cpu_high", "f28eb6c4bca665e8"),
        ("cpu_high@f28eb6c4bca665e9", ""),
    ],
)
def test_a_removal_of_another_identity_than_it_cites_refuses_the_log(
    check: str, version: str
) -> None:
    m, at = _log()
    back = at.end + FIRST - at.cpu
    payload = payload_of(removal_of(back, check=check, version=version))
    append_record(m, segment_file(0), BUNDLE, payload)
    refused_as_found(m, rf"\b{at.cpu}\b")
    verify_refuses(m, rf"\b{at.cpu}\b")


def test_a_wrong_cause_behind_a_sound_fact_of_the_record_refuses_the_log() -> None:
    m, at = _log()
    second = at.end + FIRST + 153  # behind `HOT_60`
    payload = payload_of(definition_of(HOT_60), definition_of(UP_07, second - at.cpu))
    append_record(m, segment_file(0), BUNDLE, payload)
    refused_as_found(m, rf"{UP_07_IDENTITY}.*\b{second}\b.*\b{at.cpu}\b")
    verify_refuses(m, rf"{UP_07_IDENTITY}.*\b{second}\b.*\b{at.cpu}\b")


def test_facts_that_cite_what_they_should_are_read() -> None:
    # What the refusals above are held against: the same hand, and the right LSNs.
    m, at = _log()
    name, version = CPU_90_IDENTITY.split("@")
    first, second = at.end + FIRST, at.end + FIRST + 157
    payload = payload_of(
        definition_of(UP_07, first - at.up),
        removal_of(second - at.cpu, check=name, version=version),
    )
    append_record(m, segment_file(0), BUNDLE, payload)
    for full_read in (False, True):
        assert _read(m, full_read=full_read)[-2:] == [
            Recorded(first, defined(UP_07), context=(at.up,)),
            Recorded(second, _cpu_removed(), context=(at.cpu,)),
        ]


def test_a_definition_that_cites_its_own_version_is_read_and_refused_by_the_start() -> None:
    # The log holds the reference alone, and that is sound: a definition of this name. That a
    # version in force is not defined again is the rule of what is in force.
    m, at = _log()
    payload = payload_of(definition_of(UP, at.end + FIRST - at.up))
    append_record(m, segment_file(0), BUNDLE, payload)
    for full_read in (False, True):
        assert _read(m, full_read=full_read)[-1] == Recorded(
            at.end + FIRST, defined(UP), context=(at.up,)
        )
    verify_refuses(m, rf"{UP_IDENTITY}.*\b{at.end + FIRST}\b")


# --- a start: the definition cited was not the one in force ----------------------------


def _hot_defined_twice() -> tuple[MemoryMedium, int, int, int]:
    """`hot` at 60, then at 65; the LSNs of both, and where the log ends."""
    m = MemoryMedium()
    log = recovered(m, 4_096)
    first = append_reported(log, defined(HOT_60)).lsn
    second = append_reported(log, defined(HOT_65), first).lsn
    log.close()
    return m, first, second, m.size(segment_file(0))


def _start_refuses(m: MemoryMedium, says: str) -> None:
    """A start with the check defined, and one without it."""
    before = files(m)
    for checks in ([], [Check("hot", {"__name__": "temp"}, 70.0)]):
        with pytest.raises(WALCorrupted, match=says):
            open_test_store(m, checks)
        assert files(m) == before
    verify_refuses(m, says)


@pytest.mark.parametrize("cited", ["the definition before the one in force", "nothing"])
def test_a_redefinition_that_does_not_cite_the_one_in_force_refuses_the_start(cited: str) -> None:
    # The first is a definition of that name, so the reference is sound; only a replay knows
    # that another had taken its place.
    m, first, _, end = _hot_defined_twice()
    back = (end + FIRST - first,) if cited != "nothing" else ()
    append_record(m, segment_file(0), BUNDLE, payload_of(definition_of(HOT_70, *back)))
    # The log's own reader takes it: an ended definition may be cited a second time there.
    assert _read(m)[-1].context == tuple(end + FIRST - one for one in back)
    _start_refuses(m, rf"hot@8b45e6bb84fe1ea6.*\b{end + FIRST}\b")


def test_a_first_definition_that_cites_an_ended_one_refuses_the_start() -> None:
    m, _, second, _ = _hot_defined_twice()
    log = recovered(m)
    append_reported(log, removed("hot", "374e3ad5ebd88144"), second)
    log.close()
    end = m.size(segment_file(0))
    append_record(
        m, segment_file(0), BUNDLE, payload_of(definition_of(HOT_70, end + FIRST - second))
    )
    _start_refuses(m, rf"hot@8b45e6bb84fe1ea6.*\b{end + FIRST}\b")


def test_a_redefinition_that_cites_the_one_in_force_starts() -> None:
    m, _, second, end = _hot_defined_twice()
    append_record(
        m, segment_file(0), BUNDLE, payload_of(definition_of(HOT_70, end + FIRST - second))
    )
    with open_test_store(m, [Check("hot", {"__name__": "temp"}, 70.0)]) as store:
        held = store.snapshot(1 << 40).definitions["hot"]
        assert (held.lsn, held.event) == (end + FIRST, defined(HOT_70))
    assert m.size(segment_file(0)) == end + 17 + 12 + 161  # and the start defined nothing


# --- a log on a disk, damaged ----------------------------------------------------------

AFTER = DeliveryRestored(AT)


def _written(directory: Path, *after: DeliveryRestored) -> tuple[int, list[Recorded[Any]]]:
    """A log with `UP` and `CPU_90` defined, then one record that redefines the first,
    removes the second and defines `HOT_60`, then what comes after; where that record
    begins, and every fact."""
    directory.mkdir()
    with (
        DiskMedium(directory, base_of) as medium,
        contextlib.closing(LogWriter(medium)) as log,
    ):
        list(log.recover()[1])
        log.finish_recovery()
        found: list[Recorded[Any]] = [
            append_reported(log, defined(UP)),
            append_reported(log, defined(CPU_90)),
        ]
        up, cpu = (entry.lsn for entry in found)
        found += log.append_bundle(
            [(defined(UP_07), (up,)), (_cpu_removed(), (cpu,)), (defined(HOT_60), ())], AT
        )
        for each in after:
            found += log.append(each)
    return found[2].lsn - FIRST, found


def _recovered(directory: Path) -> list[Recorded[DomainEvent]]:
    """The facts a start finds, its repairs made."""
    with DiskMedium(directory, base_of) as medium:
        log = LogWriter(medium)
        try:
            facts = list(log.recover()[1])
            log.finish_recovery()
        finally:
            log.close()
    return facts


def _active(directory: Path) -> Path:
    return directory / segment_file(0)


# 17 + 12, `UP_07` replacing (157), `cpu_high` removed (2 + 8 + 2 + 8 + 2 + 16), `HOT_60` (153).
BUNDLE_SIZE = 29 + 157 + 38 + 153


def test_a_bundle_on_the_disk_is_its_record(tmp_path: Path) -> None:
    at, facts = _written(tmp_path / "log")
    name, version = CPU_90_IDENTITY.split("@")
    [up, cpu, redefined, removal, _] = facts
    payload = payload_of(
        definition_of(UP_07, redefined.lsn - up.lsn),
        removal_of(removal.lsn - cpu.lsn, check=name, version=version),
        definition_of(HOT_60),
    )
    assert _active(tmp_path / "log").read_bytes()[at:] == record_of(at, payload)
    assert _recovered(tmp_path / "log") == facts


def test_a_bundle_damaged_at_any_byte_with_a_fact_after_it_refuses_the_log(
    tmp_path: Path,
) -> None:
    # No torn tail: a whole record comes after it, so something that was durable is gone.
    at, facts = _written(tmp_path / "log", AFTER)
    assert facts[-1].lsn == at + BUNDLE_SIZE
    assert _recovered(tmp_path / "log") == facts
    active = _active(tmp_path / "log")
    sound = active.read_bytes()
    for place in range(BUNDLE_SIZE):
        damaged = bytearray(sound)
        damaged[at + place] ^= 1 << place % 8
        active.write_bytes(damaged)
        before = tree(tmp_path / "log")
        with pytest.raises(WALCorrupted):
            _recovered(tmp_path / "log")
        assert tree(tmp_path / "log") == before, place


# What is past the log's start at LSN 1000 is not where this log ends.
@pytest.mark.parametrize("case", [case for case in SPOILT if "past the log's start" not in case])
def test_a_spoilt_payload_under_a_right_crc_refuses_the_log(tmp_path: Path, case: str) -> None:
    # The last record of the log, where a wrong CRC would be a torn tail and be cut. This
    # one was written whole, by something that writes another format: never cut, never read.
    at, _ = _written(tmp_path / "log")
    payload, says = SPOILT[case]
    active = _active(tmp_path / "log")
    active.write_bytes(active.read_bytes()[:at] + record_of(at, payload))
    before = tree(tmp_path / "log")
    with pytest.raises(WALCorrupted, match=rf"(?i){says}"):
        _recovered(tmp_path / "log")
    assert tree(tmp_path / "log") == before


def test_a_log_with_a_definition_of_other_semantics_starts(tmp_path: Path) -> None:
    at, facts = _written(tmp_path / "log")
    active = _active(tmp_path / "log")
    payload = payload_of(definition_of(OTHER_SEMANTICS, at + FIRST - facts[0].lsn))
    active.write_bytes(active.read_bytes()[:at] + record_of(at, payload))
    before = tree(tmp_path / "log")
    later = Recorded(at + FIRST, defined(OTHER_SEMANTICS), context=(facts[0].lsn,))
    assert _recovered(tmp_path / "log") == [*facts[:2], later]
    assert tree(tmp_path / "log") == before


def test_what_was_written_under_1_is_read_when_2_is_implemented(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    # A release that raises the number starts on the log of the one before it.
    from gregoreo.facts.domain.checks import check

    _, facts = _written(tmp_path / "log", AFTER)
    monkeypatch.setattr(check, "EVALUATION_SEMANTICS", 2)
    assert _recovered(tmp_path / "log") == facts
    assert decoded(UP_BUNDLE) == [Recorded(OWN, defined(UP))]
    # What is no number is none of either: to Python, `true` is 1.
    for token in NO_NUMBERS:
        with pytest.raises(WALCorrupted, match="semantics"):
            decoded(payload_of(definition_of(up_with(semantics=token))))
