"""The port's frames read and written a second time, from the page alone
(gregoreo/facts/docs/port.md), to compare the codec with. It imports nothing of gregoreo.

It is made for reading and not for speed: each kind is a table of its fields, in the page's
order. A frame is what a vector's `means` says of it (tests/vectors/port/README.md), but for
an `f64`: `read` gives the 16 hex digits of its bits, always, and `write` takes a number too.
"""

import io
import struct
from collections.abc import Callable
from typing import Any, NamedTuple

type Means = dict[str, Any]


class Ended(Exception):
    """The bytes do not follow the page. `args`: the code the stream ends with, and why."""


class Layout(NamedTuple):
    """How a field, or several that belong together, is read and written."""

    read: Callable[[io.BytesIO], Any]
    write: Callable[[Any], bytes]


def must(follows: bool, why: str, code: int = 4) -> None:  # noqa: FBT001 (reads as a sentence)
    if not follows:
        raise Ended(code, why)


def take(body: io.BytesIO, size: int) -> bytes:
    must(len(taken := body.read(size)) == size, "the body ends within a field")
    return taken


def number(form: str) -> Layout:
    one = struct.Struct("<" + form)
    return Layout(lambda body: one.unpack(take(body, one.size))[0], one.pack)


U8, U16, U32, U64, I64 = map(number, "BHIQq")
F64 = Layout(
    lambda body: take(body, 8)[::-1].hex(),
    lambda v: bytes.fromhex(v)[::-1] if isinstance(v, str) else struct.pack("<d", v),
)
LOG_ID = Layout(lambda body: take(body, 16).hex(" "), bytes.fromhex)


def string(most: int = 0xFFFF, *, characters: int = 0xFFFF) -> Layout:
    def read(body: io.BytesIO) -> str:
        length = U16.read(body)
        must(length <= most, "a string over its bound")
        try:
            text = take(body, length).decode("utf-8")
        except UnicodeDecodeError:
            raise Ended(4, "a string that is not UTF-8") from None
        must(len(text) <= characters, "a string of too many characters")
        return text

    return Layout(read, lambda text: U16.write(len(raw := text.encode("utf-8"))) + raw)


def items(one: Layout) -> Callable[[Any], bytes]:
    return lambda values: b"".join(map(one.write, values))


def counted(
    one: Layout, *, least: int = 0, most: int = 2**32, count: Layout = U32, gap: int = 0
) -> Layout:
    """COUNT, `gap` zeros, then that many of `one`."""

    def read(body: io.BytesIO) -> list[Any]:
        said = count.read(body)
        must(least <= said <= most, "a count out of its bounds")
        must(not any(take(body, gap)), "the bytes after a count are not 0")
        return [one.read(body) for _ in range(said)]

    return Layout(read, lambda values: count.write(len(values)) + bytes(gap) + items(one)(values))


def to_the_end(one: Layout) -> Layout:
    return Layout(
        lambda body: [one.read(body) for _ in iter(lambda: len(body.getbuffer()) - body.tell(), 0)],
        items(one),
    )


def fields(**layouts: Layout) -> Layout:
    return Layout(
        lambda body: {name: layout.read(body) for name, layout in layouts.items()},
        lambda means: b"".join(layout.write(means[name]) for name, layout in layouts.items()),
    )


def then(first: Layout, rest: Callable[[Means], Layout]) -> Layout:
    """The fields of `first`, and after them those of `rest`, which they decide."""

    def read(body: io.BytesIO) -> Means:
        means = first.read(body)
        return {**means, **rest(means).read(body)}

    return Layout(read, lambda means: first.write(means) + rest(means).write(means))


def judged(layout: Layout, follows: Callable[[Any], bool], why: str, code: int = 4) -> Layout:
    def read(body: io.BytesIO) -> Any:
        must(follows(value := layout.read(body)), why, code)
        return value

    return Layout(read, layout.write)


def rising(values: list[Any]) -> bool:
    return values == sorted(set(values))


STR = string()
LABELS = counted(Layout(lambda body: [STR.read(body), STR.read(body)], items(STR)))
ORDERED_LABELS = judged(
    LABELS, lambda pairs: rising([name.encode() for name, _ in pairs]), "labels out of order"
)


def _read_block(body: io.BytesIO) -> Means:
    time, count, replica = I64.read(body), U32.read(body), U32.read(body)
    must(count > 0, "a block of no samples")
    values = [F64.read(body) for _ in range(count)]
    series = [U32.read(body) for _ in range(count)]
    must(not any(take(body, count % 2 * 4)), "the bytes after an odd block are not 0")
    return {"time": time, "replica": replica, "values": values, "series": series}


BLOCK = Layout(
    _read_block,
    lambda m: (
        struct.pack("<qII", m["time"], n := len(m["values"]), m["replica"])
        + items(F64)(m["values"])
        + items(U32)(m["series"])
        + bytes(n % 2 * 4)
    ),
)
ABOUT = judged(U8, lambda about: about < 2, "a notification about nothing known")
NOTIFICATION = then(
    fields(about=ABOUT, fact=U64, check=string(255), check_version=string(255)),
    lambda means: fields() if means["about"] else fields(group=ORDERED_LABELS),
)
FIELD = string(1_024)
RECEIPT = fields(recipient=FIELD, channel=FIELD, target=FIELD, reference=FIELD)
ERROR = {"error_type": string(characters=128), "error_message": string(characters=512)}

FACT_KIND = judged(U8, lambda kind: kind in (1, 2), "an unknown kind of fact", code=2)
CHECK_DEFINED, CHECK_REMOVED = fields(definition=string(16_384)), fields(check=string(255))
BUNDLE_REPORT = then(
    fields(fact_kind=FACT_KIND, replaces=U64),
    lambda means: CHECK_DEFINED if means["fact_kind"] == 1 else CHECK_REMOVED,
)


def _as_sent(refused: list[Means]) -> bool:
    """By rising place from 1, and with texts of the sizes that are sent."""
    if not rising([0, *(refusal["place"] for refusal in refused)]):
        return False
    sizes = [len(refusal["text"].encode()) for refusal in refused]
    return max(sizes[:100], default=0) <= 256 and not any(sizes[100:])


SERIES = fields(id=U32, replica=U32)
REFUSAL = fields(place=U32, code=U16, text=STR)
BUNDLE_REFUSAL = fields(place=U32, code=U16, lsn=U64, text=STR)


def _read_acknowledged(body: io.BytesIO) -> Means:
    up_to, series, refused = U64.read(body), U32.read(body), U32.read(body)
    learnt = [SERIES.read(body) for _ in range(series)]
    refusals = [REFUSAL.read(body) for _ in range(refused)]
    must(_as_sent(refusals), "a text too long, or places that do not rise from 1")
    return {"up_to": up_to, "series": learnt, "refused": refusals}


ACKNOWLEDGED = Layout(
    _read_acknowledged,
    lambda m: (
        struct.pack("<QII", m["up_to"], len(m["series"]), len(m["refused"]))
        + items(SERIES)(m["series"])
        + items(REFUSAL)(m["refused"])
    ),
)
REFUSED = judged(
    fields(up_to=U64, refused=counted(BUNDLE_REFUSAL, least=1)),
    lambda m: _as_sent(m["refused"]),
    "a text too long, or places that do not rise from 1",
)
CAUSES = counted(fields(fact=U64, time=I64, value=F64, series=ORDERED_LABELS), most=1, count=U8)
CAUSE = Layout(
    lambda body: next(iter(CAUSES.read(body)), None),
    lambda cause: CAUSES.write([] if cause is None else [cause]),
)
PROBLEM_OPEN = fields(
    fact=U64, about=U8, at=I64, subject=STR, **ERROR, open_alerts=U32, cause=CAUSE
)
SERIES_SAMPLES = fields(labels=LABELS, samples=counted(fields(time=I64, value=F64), least=1))
DELIVERY = fields(notification=NOTIFICATION, at=I64, receipts=counted(RECEIPT, most=16))
FAILURE = fields(notification=NOTIFICATION, at=I64, **ERROR)

KINDS = {
    1: ("SAMPLES", fields(blocks=to_the_end(BLOCK))),
    2: ("DELIVERED", fields(reports=counted(DELIVERY))),
    3: ("DELIVERY_FAILED", fields(reports=counted(FAILURE))),
    4: ("LABELLED_SAMPLES", fields(series=to_the_end(SERIES_SAMPLES))),
    5: (
        "BUNDLE",
        fields(log_id=LOG_ID, read_up_to=U64, reports=counted(BUNDLE_REPORT, most=4_096)),
    ),
    128: ("ACKNOWLEDGED", ACKNOWLEDGED),
    129: ("STREAM_ENDED", fields(code=U16, text=STR)),
    130: ("PROBLEM_OPEN", PROBLEM_OPEN),
    131: ("PROBLEM_CLOSED", fields(fact=U64)),
    132: ("OWED", fields(count=U64, oldest=U64)),
    133: ("ACCEPTED", fields(up_to=U64, lsns=counted(U64, gap=4))),
    134: ("REFUSED", REFUSED),
}


def read(stream: bytes, *, from_ingest: bool) -> tuple[Means, int] | None:
    """The frame `stream` begins with and its size, as the peer of `from_ingest` reads it;
    None while it is not whole. A kind that a client has to skip means `SKIPPED`."""
    if len(stream) < 8:
        return None
    length, kind, zeros = struct.unpack("<IB3s", stream[:8])
    taken = kind in KINDS and (kind >= 128) == from_ingest
    must(length <= 262_144, "LENGTH is over the limit", code=3)
    must(taken or from_ingest, "a kind no client sends", code=2)
    must(not any(zeros), "the three bytes after KIND are not 0")
    size = 8 + length + -length % 8
    if len(stream) < size:
        return None
    if not taken:
        return {"kind": "SKIPPED"}, size
    name, layout = KINDS[kind]
    body = io.BytesIO(stream[8 : 8 + length])
    means = {"kind": name, **layout.read(body)}
    must(not body.read(), "bytes after the last field")
    must(not any(stream[8 + length : size]), "the padding is not 0")
    return means, size


def write(means: Means) -> bytes:
    """The whole frame. What `means` holds is not judged: a wrong frame can be written."""
    [(kind, layout)] = [(kind, of) for kind, (name, of) in KINDS.items() if name == means["kind"]]
    body = layout.write(means)
    return U32.write(len(body)) + U8.write(kind) + bytes(3) + body + bytes(-len(body) % 8)
