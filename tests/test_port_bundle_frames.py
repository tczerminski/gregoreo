"""BUNDLE, ACCEPTED and REFUSED: every bound of the page, at its limit and one past it.

The shared vectors (tests/vectors/port/, read by tests/test_port_codec.py) hold a case of
each rule. Here are the bounds, what is too large for a vector, and what a caller must never
ask for. The bytes are put together from the page (tests/port_bundles.py), never by the codec
under test. Whether a bundle's content is valid, and what is in force, is not the codec's to
say: `{}` is a definition here.

The exchanges of tests/vectors/port/bundle_exchanges/ (the README beside them) are held to
the page here too; tests/test_port_exchanges.py plays them.
"""

import dataclasses
import json
import struct
from pathlib import Path
from typing import Any

import pytest

from gregoreo.facts.domain import bundle, port
from gregoreo.facts.infrastructure import port_codec
from tests import port_reference
from tests.check_facts import UP
from tests.port_bundles import (
    ACCEPTED,
    BUNDLE,
    LOG_ID,
    REFUSED,
    accepted,
    bundled,
    defined,
    refused,
    removed,
)
from tests.test_port_codec import LIMIT, framed, read

EXCHANGES = Path(__file__).parent / "vectors" / "port" / "bundle_exchanges"
# A text of n bytes, of characters of 1 to 4 bytes: a bound counted in characters passes
# with the first and not with the others.
FILLS = ("x", "é", "€", "😀")


def of_bytes(size: int, fill: str) -> str:
    whole, rest = divmod(size, len(fill.encode()))
    return fill * whole + "x" * rest


def ends_with(code: port.EndCode, kind: int, body: bytes, reason: str = "") -> None:
    """A frame of `body` ends the stream with `code`, and says why."""
    with pytest.raises(port.BadFrame, match=reason or ".") as bad:
        read(framed(kind, body), from_ingest=kind >= 128)
    assert bad.value.code is code


def removal(check: str, replaces: int = 500) -> bundle.Bundle.Report:
    return bundle.Bundle.Report(bundle.Bundle.FactKind.CHECK_REMOVED, replaces, check.encode())


def definition(content: str, replaces: int = 0) -> bundle.Bundle.Report:
    return bundle.Bundle.Report(bundle.Bundle.FactKind.CHECK_DEFINED, replaces, content.encode())


# --- a bundle -------------------------------------------------------------------------------


@pytest.mark.parametrize("fill", FILLS)
@pytest.mark.parametrize("most", [16_384, 255], ids=["definition", "name"])
def test_the_content_of_a_report_has_its_own_bound_in_bytes(most: int, fill: str) -> None:
    of, meant = (defined, definition) if most == 16_384 else (removed, removal)
    longest = of_bytes(most, fill)
    whole = framed(BUNDLE, bundled(of(longest, replaces=7)))
    frame = bundle.Bundle(LOG_ID, 900, (meant(longest, 7),))
    assert read(whole) == frame
    assert port_codec.encode(frame) == whole
    over = of(of_bytes(most + 1, fill))
    ends_with(port.EndCode.BAD_BODY, BUNDLE, bundled(over))
    # Also where it is not the first of its bundle, and stands behind one of the other kind.
    ends_with(port.EndCode.BAD_BODY, BUNDLE, bundled(removed(), defined(UP), over))


def test_a_bundle_has_4096_reports_at_most() -> None:
    assert bundle.MAX_BUNDLE_REPORTS == 4_096
    names = [f"c{number:04}" for number in range(4_097)]
    body = bundled(*(removed(name, replaces=at) for at, name in enumerate(names[:-1], 1)))
    # LOG_ID, READ_UP_TO and COUNT; then FACT_KIND, REPLACES and a name of 5 bytes each.
    assert len(body) == 28 + 4_096 * (1 + 8 + 2 + 5) == 65_564
    full = bundle.Bundle(
        LOG_ID, 900, tuple(removal(name, at) for at, name in enumerate(names[:-1], 1))
    )
    assert read(framed(BUNDLE, body)) == full
    assert port_codec.encode(full) == framed(BUNDLE, body)
    # Each of its reports is there, so the count is the only fault.
    ends_with(port.EndCode.BAD_BODY, BUNDLE, bundled(*map(removed, names)))


def test_a_full_frame_is_taken_and_one_more_byte_is_too_long() -> None:
    # 15 of the greatest definitions, 16,395 bytes each, and one for the rest.
    greatest = [defined("x" * 16_384)] * 15
    rest = LIMIT - 28 - 15 * 16_395 - 11
    assert 0 < rest < 16_384
    frame = framed(BUNDLE, bundled(*greatest, defined("x" * rest)))
    assert len(frame) == 8 + LIMIT
    decoded = read(frame)
    assert port_codec.encode(decoded) == frame
    with pytest.raises(port.BadFrame) as bad:
        port_codec.head(framed(BUNDLE, bundled(*greatest, defined("x" * (rest + 1))))[:8])
    assert bad.value.code is port.EndCode.TOO_LONG


def test_the_reports_of_a_bundle_keep_their_order_and_their_bytes() -> None:
    contents = [("b", 9), ("a", 4), ("b", 7)]
    frame = read(framed(BUNDLE, bundled(defined(b' {"z":1, "a":2}\n'), *_removals(contents))))
    assert isinstance(frame, bundle.Bundle)
    assert [(report.replaces, report.content) for report in frame.reports] == [
        (0, b' {"z":1, "a":2}\n'),
        (9, b"b"),
        (4, b"a"),
        (7, b"b"),
    ]
    assert [report.kind is bundle.Bundle.FactKind.CHECK_REMOVED for report in frame.reports] == [
        False,
        True,
        True,
        True,
    ]


def _removals(contents: list[tuple[str, int]]) -> list[bytes]:
    return [removed(check, replaces=replaces) for check, replaces in contents]


def test_every_kind_of_fact_but_the_two_of_the_page_is_unknown() -> None:
    # Code 2, as for a kind of frame: a client that is newer than `ingest`, and not one that
    # miscounts.
    for kind in {*range(256)} - {1, 2}:
        report = bytes([kind]) + removed()[1:]
        ends_with(port.EndCode.UNKNOWN_KIND, BUNDLE, bundled(report))
        ends_with(port.EndCode.UNKNOWN_KIND, BUNDLE, bundled(removed(), report))


def test_a_bundle_is_judged_as_it_is_read() -> None:
    # Two codes can meet in one bundle, so the order is the page's and every implementation
    # gives one code. Each body has two faults, or ends with the number that is wrong.
    unknown = b"\3"
    for body, code, reason in (
        (bundled(unknown, count=4_097), 4, "^4097 reports, over 4096$"),
        (bundled(unknown), 2, "^a report of kind 3 is unknown$"),
        (bundled(unknown, count=4_096), 2, "^a report of kind 3 is unknown$"),
        (bundled(removed("x" * 256), unknown), 4, "^a string of 256 bytes, over 255$"),
        (bundled(removed(b"\xed\xa0\x80"), unknown), 4, "^a string is not UTF-8$"),
        (bundled(unknown, removed("x" * 256)), 2, "^a report of kind 3 is unknown$"),
        (
            bundled(struct.pack("<BQH", 1, 0, 16_385)),
            4,
            "^a string of 16385 bytes, over 16384$",
        ),
        (bundled(struct.pack("<BQH", 2, 0, 256)), 4, "^a string of 256 bytes, over 255$"),
    ):
        ends_with(port.EndCode(code), BUNDLE, body, reason)


# --- its answers ----------------------------------------------------------------------------


def test_the_answers_to_the_largest_bundle_fit_a_frame() -> None:
    lsns = tuple(range(900, 900 + 4_096))
    body = accepted(4_096, *lsns)
    assert len(body) == 16 + 4_096 * 8 == 32_784
    assert read(framed(ACCEPTED, body), from_ingest=True) == bundle.Accepted(4_096, lsns)
    assert port_codec.encode(bundle.Accepted(4_096, lsns)) == framed(ACCEPTED, body)

    # Every report refused, each with a text: the first 100 texts are sent, 256 bytes each.
    told = [(place, 15, 1_200, "x" * 256) for place in range(1, 4_097)]
    sent = told[:100] + [(place, code, lsn, "") for place, code, lsn, _ in told[100:]]
    body = refused(4_096, *sent)
    assert len(body) == 12 + 100 * 272 + 3_996 * 16 == 91_148
    answer = bundle.Refused(4_096, tuple(bundle.BundleRefusal(*one) for one in told))
    assert port_codec.encode(answer) == framed(REFUSED, body)
    assert read(framed(REFUSED, body), from_ingest=True) == bundle.Refused(
        4_096, tuple(bundle.BundleRefusal(*one) for one in sent)
    )


@pytest.mark.parametrize(
    ("text", "sent"),
    [
        ("x" * 256, "x" * 256),
        ("x" * 257, "x" * 256),
        ("x" * 255 + "é", "x" * 255),
        ("x" * 253 + "😀", "x" * 253),
        ("x" * 252 + "😀", "x" * 252 + "😀"),
    ],
)
def test_the_text_of_a_refusal_is_cut_at_256_bytes_between_characters(text: str, sent: str) -> None:
    data = port_codec.encode(bundle.Refused(1, (bundle.BundleRefusal(1, 16, 0, text),)))
    assert data == framed(REFUSED, refused(1, (1, 16, 0, sent)))


def test_a_text_at_the_101st_refusal_is_a_bad_body() -> None:
    # By its place among the refusals, not in the bundle: these are of places from 1,000 on.
    told = [(1_000 + index, 17, 0, "x" if index < 100 else "") for index in range(101)]
    frame = read(framed(REFUSED, refused(2_000, *told)), from_ingest=True)
    assert frame == bundle.Refused(2_000, tuple(bundle.BundleRefusal(*one) for one in told))
    told[100] = (1_100, 17, 0, "x")
    ends_with(port.EndCode.BAD_BODY, REFUSED, refused(2_000, *told))


def test_a_refusal_keeps_a_code_this_version_does_not_name() -> None:
    # As in ACKNOWLEDGED: a new code does not change VERSION, and the client must still
    # learn that its bundle was refused.
    data = framed(REFUSED, refused(2, (1, 20, 0, ""), (2, 999, 7, "")))
    frame = read(data, from_ingest=True)
    assert isinstance(frame, bundle.Refused)
    known, unknown = frame.refusals
    assert known.code is port.RefusalCode.ANOTHER_LOG
    assert unknown == bundle.BundleRefusal(2, 999, 7, "")
    assert port_codec.encode(frame) == data


def test_the_places_of_refusals_rise_from_1() -> None:
    def told(*places: int) -> bytes:
        return refused(9, *((place, 16, 0, "") for place in places))

    rising: list[tuple[int, ...]] = [(1,), (9,), (1, 2), (3, 7, 9)]
    for places in rising:
        frame = read(framed(REFUSED, told(*places)), from_ingest=True)
        assert isinstance(frame, bundle.Refused)
        assert tuple(refusal.place for refusal in frame.refusals) == places
    for places in ((), (0,), (0, 1), (2, 1), (2, 2), (1, 3, 2), (1, 3, 3), (1, 2, 1)):
        ends_with(port.EndCode.BAD_BODY, REFUSED, told(*places))


def test_the_four_bytes_after_the_count_of_accepted_are_0() -> None:
    good = accepted(1, 900)
    read(framed(ACCEPTED, good), from_ingest=True)
    for at in range(12, 16):
        for value in (1, 0x80):
            damaged = bytearray(good)
            damaged[at] = value
            ends_with(port.EndCode.BAD_BODY, ACCEPTED, bytes(damaged))


# --- what a caller must never ask for ---------------------------------------------------------

_KIND = bundle.Bundle.FactKind


@pytest.mark.parametrize(
    "case",
    [
        "a log id of 15 bytes",
        "a log id of 17 bytes",
        "4,097 reports",
        "a definition of 16,385 bytes",
        "a name of 256 bytes",
        "a name that is not UTF-8",
        "a number below 0",
        "a number over u64",
        "a body over the limit",
        "nothing refused",
    ],
)
def test_a_frame_the_page_does_not_allow_is_never_encoded(case: str) -> None:
    # Sent, it would end the stream that other reports share. The type of the exception is
    # `encode`'s own to say, as for any other frame (tests/test_port_codec.py).
    good = bundle.Bundle(LOG_ID, 900, (removal("up"),))
    assert port_codec.encode(good) == framed(BUNDLE, bundled(removed()))

    def of(*reports: bundle.Bundle.Report) -> bundle.Bundle:
        return dataclasses.replace(good, reports=reports)

    bad: dict[str, port.Frame] = {
        "a log id of 15 bytes": dataclasses.replace(good, log_id=bytes(15)),
        "a log id of 17 bytes": dataclasses.replace(good, log_id=bytes(17)),
        "4,097 reports": of(*[removal("up")] * 4_097),
        "a definition of 16,385 bytes": of(definition("x" * 16_385)),
        "a name of 256 bytes": of(removal("x" * 256)),
        "a name that is not UTF-8": of(bundle.Bundle.Report(_KIND.CHECK_REMOVED, 500, b"\xff")),
        "a number below 0": dataclasses.replace(good, read_up_to=-1),
        "a number over u64": of(removal("up", 2**64)),
        "a body over the limit": of(*[definition("x" * 16_384)] * 16),
        "nothing refused": bundle.Refused(1, ()),
    }
    with pytest.raises((ValueError, struct.error)):
        port_codec.encode(bad[case])


# --- who reads them -----------------------------------------------------------------------------


def test_each_side_takes_only_what_the_other_sends() -> None:
    # `ingest` sends no BUNDLE: a client that decoded one would take it for something told.
    data = framed(BUNDLE, bundled(removed()))
    head = port_codec.head(data[:8], from_ingest=True)
    assert port_codec.decode_told(head, data[8:]) is None
    for kind, body in ((ACCEPTED, accepted(1, 900)), (REFUSED, refused(1, (1, 16, 0, "")))):
        with pytest.raises(port.BadFrame) as bad:
            port_codec.head(framed(kind, body)[:8])
        assert bad.value.code is port.EndCode.UNKNOWN_KIND


# --- the exchanges --------------------------------------------------------------------------------


def _exchanges() -> list[dict[str, Any]]:
    return [
        json.loads(file.read_text(encoding="utf-8")) for file in sorted(EXCHANGES.glob("*.json"))
    ]


def test_the_exchanges_of_bundles_are_all_there() -> None:
    assert {exchange["name"] for exchange in _exchanges()} == {
        "a bundle is accepted and reported again it writes nothing",
        "a bundle is refused whole for one report",
        "a removal and its repeat",
        "a first definition after an end is refused with 19",
        "an unknown fact kind ends the stream",
        "a bundle of another log is refused",
        "a report that is not valid is about no check",
    }


@pytest.mark.parametrize("exchange", _exchanges(), ids=lambda exchange: exchange["name"])
def test_an_exchange_of_bundles_keeps_to_the_page(exchange: dict[str, Any]) -> None:
    """Each bundle has one answer, of as many reports, or ends the stream; OWED comes before the
    first answer, and again before one that ended a check, whose closing is owed then; and what
    is the log's own stands in the bytes."""

    def means(frame: dict[str, str], *, from_ingest: bool) -> port_reference.Means:
        data = bytes.fromhex(frame["bytes"])
        read = port_reference.read(data, from_ingest=from_ingest)
        assert read is not None
        assert (read[0]["kind"], read[1]) == (frame["kind"], len(data))
        return read[0]

    sent = b"".join(
        bytes.fromhex(frame["bytes"])
        for step in exchange["steps"]
        for frame in (*step["client"], *step["ingest"])
    )
    for value in exchange["given"].values():
        assert bytes.fromhex(value) in sent
    up_to = 0
    for number, step in enumerate(exchange["steps"], 1):
        client, ingest = step["client"], step["ingest"]
        if number == 1:
            opening, *client = client
            assert opening == {"kind": "OPENING", "bytes": "47 52 45 47 01 00 00 00"}
            owed, *ingest = ingest
            assert means(owed, from_ingest=True) == {"kind": "OWED", "count": 0, "oldest": 0}
        [frame] = client
        *news, answer = ingest
        told = means(answer, from_ingest=True)
        if told["kind"] == "STREAM_ENDED":
            assert news == []
            assert number == len(exchange["steps"])
            assert told["text"]
            with pytest.raises(port_reference.Ended) as ended:
                means(frame, from_ingest=False)
            assert ended.value.args[0] == told["code"]
            continue
        reports = means(frame, from_ingest=False)["reports"]
        up_to += len(reports)
        assert told["up_to"] == up_to
        if told["kind"] == "ACCEPTED":
            assert len(told["lsns"]) == len(reports)
            # What ended here: each exchange ends one check at most.
            ended_at = [
                lsn
                for lsn, report in zip(told["lsns"], reports, strict=True)
                if report["fact_kind"] == 2 and lsn
            ]
            assert [means(one, from_ingest=True) for one in news] == [
                {"kind": "OWED", "count": 1, "oldest": lsn} for lsn in ended_at
            ]
        else:
            assert news == []
            assert all(1 <= one["place"] <= len(reports) for one in told["refused"])
            assert all(one["text"] for one in told["refused"])
