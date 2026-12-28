"""The frames of the port and their bytes (gregoreo/facts/docs/port.md).

The bytes come from the page, never from gregoreo: the vectors in
`tests/vectors/port/` (its README says how to read one) are shared with every
other implementation, and what they are too small to hold (a full frame, each
bound) is built here by hand, for DELIVERED and DELIVERY_FAILED in
tests/test_port_delivery_frames.py, and for BUNDLE, ACCEPTED and REFUSED in
tests/test_port_bundle_frames.py. The random frames and the damaged ones are in
tests/test_fuzz_decoders.py, and every vector damaged at every place in
tests/test_port_reference.py.

A frame is read as a stream is: `head` of its first 8 bytes, then `decode` of
the rest. `head` reads as `ingest` does; `from_ingest=True` reads as a client.
"""

import dataclasses
import json
import re
import struct
import tracemalloc
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest

from gregoreo.facts.domain import ErrorValue, Labels, QuarantineCause, bundle, port
from gregoreo.facts.domain.owed import Owed
from gregoreo.facts.domain.problems import Problem
from gregoreo.facts.infrastructure import port_codec
from tests import port_bundles, port_deliveries

VECTORS = Path(__file__).parent / "vectors" / "port"

# The page's numbers, written here a second time on purpose.
KINDS = {
    "SAMPLES": 1,
    "DELIVERED": 2,
    "DELIVERY_FAILED": 3,
    "LABELLED_SAMPLES": 4,
    "BUNDLE": 5,
    "ACKNOWLEDGED": 128,
    "STREAM_ENDED": 129,
    "PROBLEM_OPEN": 130,
    "PROBLEM_CLOSED": 131,
    "OWED": 132,
    "ACCEPTED": 133,
    "REFUSED": 134,
}
# The kinds a client sends.
REPORTED = ("SAMPLES", "DELIVERED", "DELIVERY_FAILED", "LABELLED_SAMPLES", "BUNDLE")
LIMIT = 262_144

type Vector = dict[str, Any]


def _vectors() -> dict[str, Vector]:
    return {
        path.stem: json.loads(path.read_text(encoding="utf-8"))
        for path in sorted(VECTORS.glob("*.json"))
    }


ALL = _vectors()
GOOD = {name: v for name, v in ALL.items() if "means" in v and v["means"]["kind"] != "OPENING"}
BAD = {name: v for name, v in ALL.items() if v.get("ends_with", 1) != 1}
OPENINGS = {name: v for name, v in ALL.items() if name not in GOOD | BAD}


def framed(kind: int, body: bytes, zeros: bytes = b"\0\0\0") -> bytes:
    """A frame as the page draws it, whatever its body holds."""
    return struct.pack("<IB", len(body), kind) + zeros + body + bytes(-len(body) % 8)


def read(data: bytes, *, from_ingest: bool = False) -> port.Frame:
    """The one frame `data` is, read as a stream is: 8 bytes, then the rest."""
    head = port_codec.head(data[:8], from_ingest=from_ingest)
    rest = data[8:]
    assert len(rest) == head.length + head.padding
    return port_codec.decode(head, rest)


def bits(value: object) -> object:
    """`value` with each float as its bits, to compare what `==` cannot: a NaN
    differs from itself, and -0.0 equals 0.0. A tuple stays a tuple and a list a
    list, so a column that is not a tuple shows."""
    if isinstance(value, float):
        return struct.pack(">d", value).hex()
    if isinstance(value, tuple):
        return tuple(bits(v) for v in value)
    if dataclasses.is_dataclass(value) and not isinstance(value, type):
        return type(value), {
            f.name: bits(getattr(value, f.name)) for f in dataclasses.fields(value)
        }
    return value


def meant(means: Vector) -> port.Frame:
    """The frame a vector's `means` describes."""

    def number(value: float | str) -> float:
        if isinstance(value, str):
            return float(struct.unpack(">d", bytes.fromhex(value))[0])
        return float(value)

    def pairs(labels: list[list[str]]) -> tuple[tuple[str, str], ...]:
        return tuple((name, value) for name, value in labels)

    match means["kind"]:
        case "SAMPLES":
            return port.Samples(
                tuple(
                    port.Block(
                        b["time"], b["replica"], tuple(map(number, b["values"])), tuple(b["series"])
                    )
                    for b in means["blocks"]
                )
            )
        case "LABELLED_SAMPLES":
            return port.LabelledSamples(
                tuple(
                    port.LabelledSeries(
                        pairs(s["labels"]),
                        tuple((x["time"], number(x["value"])) for x in s["samples"]),
                    )
                    for s in means["series"]
                )
            )
        case "ACKNOWLEDGED":
            return port.Acknowledged(
                means["up_to"],
                tuple((s["id"], s["replica"]) for s in means["series"]),
                tuple(port.Refusal(r["place"], r["code"], r["text"]) for r in means["refused"]),
            )
        case "STREAM_ENDED":
            return port.StreamEnded(means["code"], means["text"])
        case "PROBLEM_OPEN":
            cause = means["cause"]
            return port.ProblemOpen(
                Problem(
                    id=means["fact"],
                    kind="delivery_failed" if means["about"] else "check_quarantined",
                    subject=means["subject"],
                    since_lsn=means["fact"],
                    since_at=means["at"],
                    error=ErrorValue(means["error_type"], means["error_message"]),
                    cause=cause
                    and QuarantineCause(
                        Labels(pairs(cause["series"])),
                        cause["time"],
                        number(cause["value"]),
                        cause["fact"],
                    ),
                ),
                means["open_alerts"],
            )
        case "PROBLEM_CLOSED":
            return port.ProblemClosed(means["fact"])
        case "OWED":
            return Owed.Summary(means["count"], means["oldest"])
        case "DELIVERED" | "DELIVERY_FAILED":
            return port_deliveries.meant(means)
        case "BUNDLE" | "ACCEPTED" | "REFUSED":
            return port_bundles.meant(means)
        case kind:
            raise AssertionError(f"no such kind on the page: {kind}")


def refusals(count: int, text: str = "") -> tuple[port.Refusal, ...]:
    return tuple(port.Refusal(i, port.RefusalCode.OUT_OF_ORDER, text) for i in range(1, count + 1))


# --- the vectors ----------------------------------------------------------------------


@pytest.mark.parametrize("name", GOOD)
def test_a_vector_decodes_to_its_meaning(name: str) -> None:
    vector = GOOD[name]
    frame = read(bytes.fromhex(vector["bytes"]), from_ingest=vector["from"] == "ingest")
    assert bits(frame) == bits(meant(vector["means"]))


@pytest.mark.parametrize("name", GOOD)
def test_a_vector_encodes_to_its_bytes(name: str) -> None:
    vector = GOOD[name]
    assert port_codec.encode(meant(vector["means"])).hex(" ") == vector["bytes"]


@pytest.mark.parametrize("name", BAD)
def test_a_bad_vector_ends_the_stream_with_its_code(name: str) -> None:
    vector = BAD[name]
    with pytest.raises(port.BadFrame) as refused:
        read(bytes.fromhex(vector["bytes"]), from_ingest=vector["from"] == "ingest")
    assert refused.value.code is port.EndCode(vector["ends_with"])
    assert str(refused.value)  # what STREAM_ENDED can tell a person


@pytest.mark.parametrize("name", OPENINGS)
def test_an_opening_is_taken_or_ends_the_stream_with_code_1(name: str) -> None:
    vector = OPENINGS[name]
    data = bytes.fromhex(vector["bytes"])
    if "means" in vector:
        port_codec.check_opening(data)
        assert data == port_codec.OPENING
        return
    with pytest.raises(port.BadFrame) as refused:
        port_codec.check_opening(data)
    assert refused.value.code is port.EndCode.BAD_OPENING
    assert str(refused.value)


def test_the_vectors_cover_the_page() -> None:
    # A vector lost or misspelt would take its rule out of every implementation's
    # tests at once, with all of them green.
    for stem, vector in ALL.items():
        assert stem == re.sub(r"[^a-z0-9]+", "_", vector["name"].lower())
        assert set(vector) - {"means"} == {"name", "from", "bytes"} | (
            set() if "means" in vector else {"ends_with"}
        )
        assert vector["from"] in ("client", "ingest")
    kinds = {v["means"]["kind"] for v in ALL.values() if "means" in v}
    assert kinds == {"OPENING", *KINDS}
    assert {v["ends_with"] for v in ALL.values() if "ends_with" in v} == {1, 2, 3, 4}
    refused_kinds = {bytes.fromhex(v["bytes"])[4] for v in ALL.values() if v.get("ends_with") == 2}
    assert refused_kinds >= {KINDS[k] for k in KINDS if k not in REPORTED}
    # A BUNDLE too, for a kind of fact in it that nobody knows.
    assert refused_kinds & {KINDS[k] for k in REPORTED} == {KINDS["BUNDLE"]}


def test_the_codes_are_the_pages() -> None:
    assert {code.name: code.value for code in port.EndCode} == {
        "BAD_OPENING": 1,
        "UNKNOWN_KIND": 2,
        "TOO_LONG": 3,
        "BAD_BODY": 4,
    }
    assert {code.name: code.value for code in port.RefusalCode} == {
        "NO_METRIC_NAME": 1,
        "DUPLICATE_LABEL_NAME": 2,
        "LABEL_TOO_LONG": 3,
        "TOO_MANY_LABELS": 4,
        "MISSING_CLUSTER_LABEL": 5,
        "MISSING_REPLICA_LABEL": 6,
        "OUT_OF_ORDER": 7,
        "SAMPLE_CONFLICT": 8,
        "TOO_OLD": 9,
        "TOO_FAR_IN_FUTURE": 10,
        "TIME_OUT_OF_RANGE": 11,
        "TOO_LARGE": 12,
        "NOT_OWED": 13,
        "SERIES_DROPPED": 14,
        "ANOTHER_IN_FORCE": 15,
        "INVALID_CONTENT": 16,
        "ENTITY_TWICE": 17,
        "NO_ROOM": 18,
        "ENDED_SINCE_READ": 19,
        "ANOTHER_LOG": 20,
    }


def test_a_bad_frame_is_a_value_error() -> None:
    assert issubclass(port.BadFrame, ValueError)


def test_a_frame_never_changes() -> None:
    # A frame is what was sent. Every value in it is frozen, those inside it too,
    # and has slots: a full frame holds thousands of them.
    def values(value: object) -> Iterator[object]:
        if isinstance(value, tuple):
            for item in value:
                yield from values(item)
        elif dataclasses.is_dataclass(value):
            yield value
            for field in dataclasses.fields(value):
                yield from values(getattr(value, field.name))

    head = port_codec.head(struct.pack("<IB3x", 0, KINDS["SAMPLES"]))
    seen = {type(v): v for v in values((head, *(meant(v["means"]) for v in GOOD.values())))}
    assert set(seen) >= {
        port_codec.Head,
        port.Samples,
        port.Block,
        port.LabelledSamples,
        port.LabelledSeries,
        port.ReportedDelivered,
        port.ReportedDeliveryFailed,
        port.Acknowledged,
        port.Refusal,
        port.StreamEnded,
        port.ProblemOpen,
        port.ProblemClosed,
        Owed.Summary,
        bundle.Bundle,
        bundle.Bundle.Report,
        bundle.Accepted,
        bundle.Refused,
        bundle.BundleRefusal,
    }
    for value in seen.values():
        assert not hasattr(value, "__dict__")
        assert dataclasses.is_dataclass(value)
        for field in dataclasses.fields(value):
            with pytest.raises(dataclasses.FrozenInstanceError):
                setattr(value, field.name, getattr(value, field.name))


# --- a frame's head -------------------------------------------------------------------


@pytest.mark.parametrize("length", [0, 1, 7, 8, 9, LIMIT - 1, LIMIT])
def test_a_head_says_how_much_to_read(length: int) -> None:
    head = port_codec.head(struct.pack("<IB3x", length, KINDS["SAMPLES"]))
    assert (head.kind, head.length, head.padding) == (KINDS["SAMPLES"], length, -length % 8)


@pytest.mark.parametrize(
    ("first", "code"),
    [
        (struct.pack("<IB3s", LIMIT + 1, 1, b"\0\0\0"), port.EndCode.TOO_LONG),
        (struct.pack("<IB3s", LIMIT + 1, 99, b"\1\0\0"), port.EndCode.TOO_LONG),
        (struct.pack("<IB3s", LIMIT, 99, b"\1\0\0"), port.EndCode.UNKNOWN_KIND),
        (struct.pack("<IB3s", LIMIT, 6, b"\1\0\0"), port.EndCode.UNKNOWN_KIND),
        (struct.pack("<IB3s", LIMIT, 128, b"\1\0\0"), port.EndCode.UNKNOWN_KIND),
        (struct.pack("<IB3s", LIMIT, 1, b"\0\0\1"), port.EndCode.BAD_BODY),
        (struct.pack("<IB3s", LIMIT + 1, 2, b"\1\0\0"), port.EndCode.TOO_LONG),
        (struct.pack("<IB3s", LIMIT, 2, b"\1\0\0"), port.EndCode.BAD_BODY),
        (struct.pack("<IB3s", LIMIT, 3, b"\0\1\0"), port.EndCode.BAD_BODY),
        (struct.pack("<IB3s", LIMIT + 1, 5, b"\1\0\0"), port.EndCode.TOO_LONG),
        (struct.pack("<IB3s", LIMIT, 5, b"\1\0\0"), port.EndCode.BAD_BODY),
    ],
)
def test_a_head_is_refused_before_its_body_is_read(first: bytes, code: port.EndCode) -> None:
    # In the page's order: LENGTH, KIND, the three bytes. With 8 bytes in hand
    # `ingest` need not wait for 262,144 more from a client that will not be served.
    with pytest.raises(port.BadFrame) as refused:
        port_codec.head(first)
    assert refused.value.code is code


@pytest.mark.parametrize("kind", [KINDS["SAMPLES"], KINDS["OWED"], 200])
def test_a_client_too_refuses_a_length_over_the_limit_and_bytes_that_are_not_0(kind: int) -> None:
    with pytest.raises(port.BadFrame) as refused:
        port_codec.head(struct.pack("<IB3x", LIMIT + 1, kind), from_ingest=True)
    assert refused.value.code is port.EndCode.TOO_LONG
    with pytest.raises(port.BadFrame) as refused:
        port_codec.head(struct.pack("<IB3s", 16, kind, b"\0\1\0"), from_ingest=True)
    assert refused.value.code is port.EndCode.BAD_BODY


def test_a_client_can_skip_a_kind_it_does_not_know() -> None:
    # The page, "Changing the protocol": a new kind does not change VERSION, and a
    # client skips one it does not know. To skip it, it must learn how long it is.
    head = port_codec.head(struct.pack("<IB3x", 13, 200), from_ingest=True)
    assert (head.kind, head.length, head.padding) == (200, 13, 3)
    with pytest.raises(port.BadFrame) as refused:
        port_codec.decode(head, bytes(16))
    assert refused.value.code is port.EndCode.UNKNOWN_KIND


# --- the size and the place of the columns ----------------------------------------------


@pytest.mark.parametrize("n", [2, 4, 100, 21_844])
def test_a_known_series_costs_twelve_bytes(n: int) -> None:
    block = port.Block(1000, 0, (1.0,) * n, tuple(range(1, n + 1)))
    assert len(port_codec.encode(port.Samples((block,)))) == 8 + 16 + 12 * n


def test_a_full_frame_of_samples_is_the_limit_and_one_more_is_not_encoded() -> None:
    # 16 + 12 * 21,844 is 262,144 exactly.
    def of(n: int) -> port.Samples:
        return port.Samples((port.Block(1000, 0, (1.0,) * n, tuple(range(1, n + 1))),))

    data = port_codec.encode(of(21_844))
    assert struct.unpack_from("<I", data) == (LIMIT,)
    assert read(data) == of(21_844)
    with pytest.raises((ValueError, struct.error)):
        port_codec.encode(of(21_845))


@pytest.mark.parametrize("counts", [(1,), (2,), (3, 1, 2), (2, 2, 5, 4, 1)])
def test_columns_are_aligned(counts: tuple[int, ...]) -> None:
    # Values and ids that name their place, so a column found where the page puts
    # it is that column and no other bytes.
    blocks = tuple(
        port.Block(
            1000 + b, b, tuple(b * 10 + i + 0.5 for i in range(n)), tuple(range(b * 10, b * 10 + n))
        )
        for b, n in enumerate(counts)
    )
    data = port_codec.encode(port.Samples(blocks))
    at = 8
    for block, n in zip(blocks, counts, strict=True):
        values, series = at + 16, at + 16 + 8 * n
        assert values % 8 == 0
        assert series % 4 == 0
        assert struct.unpack_from(f"<{n}d", data, values) == block.values
        assert struct.unpack_from(f"<{n}I", data, series) == block.series
        at = series + 4 * (n + n % 2)
    assert at == len(data)


@pytest.mark.parametrize("name", GOOD)
def test_a_frame_ends_at_a_multiple_of_8(name: str) -> None:
    # So the next one's BODY starts at one too, wherever it stands in the stream.
    assert len(port_codec.encode(meant(GOOD[name]["means"]))) % 8 == 0


# --- zeros ----------------------------------------------------------------------------


@pytest.mark.parametrize("length", range(9, 16))  # 7 bytes of padding, down to 1
def test_padding_must_be_zero(length: int) -> None:
    data = framed(129, struct.pack("<HH", 4, length - 4) + b"x" * (length - 4))
    assert read(data, from_ingest=True) == port.StreamEnded(4, "x" * (length - 4))
    for at in range(8 + length, len(data)):
        for value in (1, 0x80):
            damaged = bytearray(data)
            damaged[at] = value
            with pytest.raises(port.BadFrame) as refused:
                read(bytes(damaged), from_ingest=True)
            assert refused.value.code is port.EndCode.BAD_BODY


# --- an acknowledgement always fits -----------------------------------------------------


@pytest.mark.parametrize(
    ("series", "refused"),
    [
        (0, 21_844),  # every sample of a full SAMPLES frame
        (10_922, 10_922),  # the most series a LABELLED_SAMPLES frame holds, 24 bytes each
    ],
)
def test_a_full_frame_of_refusals_fits(series: int, refused: int) -> None:
    ids = tuple((i, 1) for i in range(1, series + 1))
    data = port_codec.encode(port.Acknowledged(refused, ids, refusals(refused, "x" * 256)))
    [length] = struct.unpack_from("<I", data)
    assert length == 16 + 8 * series + 8 * refused + 100 * 256 == 200_368
    assert length <= LIMIT
    decoded = read(data, from_ingest=True)
    # The caller gives every refusal its text; which of them are sent is the
    # codec's to keep, like the cut, so no caller can make a frame too long.
    assert decoded == port.Acknowledged(
        refused, ids, refusals(refused, "x" * 256)[:100] + refusals(refused)[100:]
    )


@pytest.mark.parametrize(
    ("text", "sent"),
    [
        ("x" * 256, "x" * 256),
        ("x" * 257, "x" * 256),
        ("x" * 255 + "é", "x" * 255),  # the 256th byte is the first of two
        ("x" * 254 + "é", "x" * 254 + "é"),
        ("x" * 254 + "€", "x" * 254),  # three bytes, two would fit
        ("x" * 253 + "€", "x" * 253 + "€"),
        ("x" * 253 + "😀", "x" * 253),  # four bytes, three would fit
        ("x" * 252 + "😀", "x" * 252 + "😀"),
        ("€" * 200, "€" * 85),
    ],
)
def test_a_text_is_cut_at_256_bytes_between_characters(text: str, sent: str) -> None:
    def acknowledged(text: str) -> port.Acknowledged:
        return port.Acknowledged(1, (), (port.Refusal(1, port.RefusalCode.TOO_OLD, text),))

    data = port_codec.encode(acknowledged(text))
    assert read(data, from_ingest=True) == acknowledged(sent)


def test_the_101st_refusal_has_no_text() -> None:
    # By its place in the list, not in the frame: the first refused report may be
    # the frame's thousandth.
    late = tuple(port.Refusal(1000 + i, port.RefusalCode.TOO_OLD, "late") for i in range(101))
    decoded = read(port_codec.encode(port.Acknowledged(1101, (), late)), from_ingest=True)
    assert isinstance(decoded, port.Acknowledged)
    assert [r.text for r in decoded.refused] == ["late"] * 100 + [""]
    assert [r.place for r in decoded.refused] == [r.place for r in late]


def test_the_places_of_refused_samples_rise_from_1() -> None:
    """A place given twice, or one of no report, leaves a client to guess which of its samples
    are not in the log."""

    def told(*places: int) -> bytes:
        refused = b"".join(struct.pack("<IHH", place, 7, 0) for place in places)
        # With a series learnt, whose number is no place.
        return framed(128, struct.pack("<QIIII", 9, 1, len(places), 5, 0) + refused)

    rising: list[tuple[int, ...]] = [(), (1,), (9,), (1, 2), (3, 7, 9), (1, 2**32 - 1)]
    for places in rising:
        frame = read(told(*places), from_ingest=True)
        assert isinstance(frame, port.Acknowledged)
        assert tuple(refusal.place for refusal in frame.refused) == places
    for places in ((0,), (0, 1), (2, 1), (2, 2), (1, 3, 2), (1, 3, 3), (1, 2, 1)):
        with pytest.raises(port.BadFrame) as refused:
            read(told(*places), from_ingest=True)
        assert refused.value.code is port.EndCode.BAD_BODY


def test_a_text_on_the_101st_refusal_is_a_bad_body() -> None:
    def body(texts: int) -> bytes:
        return struct.pack("<QII", 101, 0, 101) + b"".join(
            struct.pack("<IHH", i, 7, i <= texts) + b"x" * (i <= texts) for i in range(1, 102)
        )

    decoded = read(framed(128, body(100)), from_ingest=True)
    assert decoded == port.Acknowledged(101, (), refusals(101, "x")[:100] + refusals(101)[100:])
    with pytest.raises(port.BadFrame) as refused:
        read(framed(128, body(101)), from_ingest=True)
    assert refused.value.code is port.EndCode.BAD_BODY


def test_a_refusal_keeps_a_code_this_version_does_not_name() -> None:
    # A new code does not change VERSION, and a refusal with one is permanent all
    # the same: the client must be able to read it.
    decoded = read(framed(128, struct.pack("<QIIIHH", 1, 0, 1, 1, 999, 0)), from_ingest=True)
    assert isinstance(decoded, port.Acknowledged)
    [refusal] = decoded.refused
    assert refusal.code == 999
    known = read(framed(128, struct.pack("<QIIIHH", 1, 0, 1, 1, 7, 0)), from_ingest=True)
    assert isinstance(known, port.Acknowledged)
    assert known.refused[0].code is port.RefusalCode.OUT_OF_ORDER


# --- strings --------------------------------------------------------------------------


def test_a_string_of_65535_bytes_is_carried() -> None:
    long = "é" * 32_767 + "x"
    frame = port.LabelledSamples((port.LabelledSeries(((long, long),), ((1, 1.0),)),))
    assert read(port_codec.encode(frame)) == frame
    ended = port.StreamEnded(4, long)  # the bound of 256 bytes is a refusal's text's only
    assert read(port_codec.encode(ended), from_ingest=True) == ended


# --- a count is not trusted -------------------------------------------------------------

_CLOSING = port_deliveries.notification(about=port_deliveries.REMOVED)
_GROUPLESS = b"\0" + _CLOSING[1:]  # an alert, up to its GROUP


@pytest.mark.parametrize("count", [2**20, 2**32 - 1])
@pytest.mark.parametrize(
    ("kind", "before", "after"),
    [
        (1, struct.pack("<q", 1000), struct.pack("<IdI4x", 0, 1.0, 1)),
        (4, b"", struct.pack("<HHIqd", 0, 0, 1, 1000, 1.0)),
        (4, struct.pack("<I", 0), struct.pack("<qd", 1000, 1.0)),
        (128, struct.pack("<Q", 1), struct.pack("<III", 0, 1, 0)),
        (128, struct.pack("<QI", 1, 0), struct.pack("<IHH", 1, 7, 0)),
        (2, b"", port_deliveries.delivered(_CLOSING)),
        (2, b"\1\0\0\0" + _GROUPLESS, port_deliveries.text("a") * 2 + bytes(12)),
        (2, b"\1\0\0\0" + _CLOSING + bytes(8), port_deliveries.text("a") * 4),
        (3, b"", port_deliveries.failed(_CLOSING)),
        (3, b"\1\0\0\0" + _GROUPLESS, port_deliveries.text("a") * 2 + bytes(12)),
    ],
    ids=[
        "samples",
        "labels",
        "labelled samples",
        "series",
        "refusals",
        "deliveries",
        "labels of a delivery's group",
        "receipts",
        "failures",
        "labels of a failure's group",
    ],
)
def test_a_count_reserves_nothing(kind: int, before: bytes, after: bytes, count: int) -> None:
    # 2**20 first: a decoder that reserves by the count shows there as megabytes,
    # and not as a machine out of memory. With a count of 1 each body is good.
    good = framed(kind, before + struct.pack("<I", 1) + after)
    read(good, from_ingest=kind >= 128)
    data = framed(kind, before + struct.pack("<I", count) + after)
    tracemalloc.start()
    try:
        with pytest.raises(port.BadFrame) as refused:
            read(data, from_ingest=kind >= 128)
        _, peak = tracemalloc.get_traced_memory()
    finally:
        tracemalloc.stop()
    assert refused.value.code is port.EndCode.BAD_BODY
    assert peak < 2**20


# --- the state of `ingest` --------------------------------------------------------------


@pytest.mark.parametrize("about", [2, 7, 255])  # 2 is the first with no meaning
def test_a_problem_about_something_unknown_is_still_an_open_problem(about: int) -> None:
    # The page, PROBLEM_OPEN: "An ABOUT the client does not know is still an open
    # problem", so an older client does not answer that all is well.
    data = bytearray.fromhex(GOOD["problem_open_a_check_quarantined_at_a_sample"]["bytes"])
    known = read(bytes(data), from_ingest=True)
    data[16] = about  # ABOUT, after the head and FACT
    unknown = read(bytes(data), from_ingest=True)
    assert isinstance(known, port.ProblemOpen)
    assert isinstance(unknown, port.ProblemOpen)
    assert known.problem.kind == "check_quarantined"
    assert unknown.problem.kind == "unknown"
    assert dataclasses.replace(unknown.problem, kind="check_quarantined") == known.problem
    assert unknown.open_alerts == 2
    # Its number is not kept, so there is nothing true to write in its place. Only
    # `ingest` writes these, and it knows what its problems are about.
    with pytest.raises((ValueError, struct.error)):
        port_codec.encode(unknown)


# --- what a caller must never ask for -----------------------------------------------------

_SERIES = port.LabelledSeries((("__name__", "up"),), ((1, 1.0),))


@pytest.mark.parametrize(
    "frame",
    [
        port.Samples((port.Block(1, 0, (), ()),)),
        port.Samples((port.Block(1, 0, (1.0, 2.0), (1,)),)),
        port.Samples((port.Block(1, 0, (1.0,), (1, 2)),)),
        port.Samples((port.Block(1, 0, (1.0,), (2**32,)),)),
        port.Samples((port.Block(2**63, 0, (1.0,), (1,)),)),
        port.LabelledSamples((dataclasses.replace(_SERIES, samples=()),)),
        port.LabelledSamples((dataclasses.replace(_SERIES, labels=(("a", "x" * 65_536),)),)),
        port.LabelledSamples((dataclasses.replace(_SERIES, labels=(("a", "\ud800"),)),)),
        port.LabelledSamples((_SERIES,) * 8_000),
        port.Acknowledged(2**64, (), ()),
        Owed.Summary(-1, 0),
    ],
    ids=[
        "a block of no samples",
        "more values than ids",
        "more ids than values",
        "an id over u32",
        "a time over i64",
        "a series of no samples",
        "a string over 65,535 bytes",
        "a string that is not Unicode text",
        "a body over the limit",
        "a number over u64",
        "a negative count",
    ],
)
def test_a_frame_the_page_does_not_allow_is_never_encoded(frame: port.Frame) -> None:
    # A caller's bug, so the type of the exception is not pinned beyond what
    # `struct` and `str.encode` raise by themselves. What matters is that no bytes
    # come back: sent, they would end the stream every other request shares.
    with pytest.raises((ValueError, struct.error)):
        port_codec.encode(frame)


# --- a frame of a client, as `ingest` reads one -------------------------------------------


@pytest.mark.parametrize("name", [n for n, v in GOOD.items() if v["from"] == "client"])
def test_a_reported_frame_is_read_as_any_other(name: str) -> None:
    data = bytes.fromhex(GOOD[name]["bytes"])
    head = port_codec.head(data[:8])
    frame = port_codec.decode_reported(head, data[8:])
    assert bits(frame) == bits(port_codec.decode(head, data[8:]))
    assert bits(frame) == bits(meant(GOOD[name]["means"]))


@pytest.mark.parametrize(
    "name", [n for n, v in BAD.items() if v["from"] == "client" and v["ends_with"] == 4]
)
def test_a_bad_reported_frame_keeps_its_code(name: str) -> None:
    data = bytes.fromhex(BAD[name]["bytes"])
    with pytest.raises(port.BadFrame) as bad:
        port_codec.decode_reported(port_codec.head(data[:8]), data[8:])
    assert bad.value.code == port.EndCode.BAD_BODY


@pytest.mark.parametrize("name", [n for n, v in GOOD.items() if v["from"] == "ingest"])
def test_a_frame_of_ingest_is_no_reported_one(name: str) -> None:
    data = bytes.fromhex(GOOD[name]["bytes"])
    with pytest.raises(port.BadFrame) as bad:
        port_codec.decode_reported(port_codec.head(data[:8], from_ingest=True), data[8:])
    assert bad.value.code == port.EndCode.UNKNOWN_KIND


def test_any_kind_but_the_five_a_client_sends_is_unknown_whatever_its_body() -> None:
    for kind in set(range(256)) - {KINDS[name] for name in REPORTED}:
        for body in (bytes(16), b"\xff" * 16):
            with pytest.raises(port.BadFrame) as bad:
                port_codec.decode_reported(port_codec.Head(kind, 16), body)
            assert bad.value.code == port.EndCode.UNKNOWN_KIND, kind


# --- a frame of `ingest`, as a client reads one -------------------------------------------


@pytest.mark.parametrize("name", [n for n, v in GOOD.items() if v["from"] == "ingest"])
def test_a_told_frame_is_read_as_any_other(name: str) -> None:
    data = bytes.fromhex(GOOD[name]["bytes"])
    told = port_codec.decode_told(port_codec.head(data[:8], from_ingest=True), data[8:])
    assert told is not None
    assert bits(told) == bits(meant(GOOD[name]["means"]))


@pytest.mark.parametrize(
    "kind", ["ACKNOWLEDGED", "STREAM_ENDED", "PROBLEM_OPEN", "OWED", "ACCEPTED", "REFUSED"]
)
def test_a_bad_told_frame_is_not_skipped(kind: str) -> None:
    with pytest.raises(port.BadFrame) as bad:
        port_codec.decode_told(port_codec.Head(KINDS[kind], 1), bytes(8))
    assert bad.value.code == port.EndCode.BAD_BODY


def test_a_client_skips_its_own_kinds_and_the_unknown_whatever_their_body() -> None:
    for kind in set(range(256)) - {KINDS[name] for name in KINDS.keys() - set(REPORTED)}:
        for body in (b"", bytes(16), b"\xff" * 16):
            assert port_codec.decode_told(port_codec.Head(kind, len(body)), body) is None, kind
