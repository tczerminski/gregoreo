"""Prometheus' text format: `name{label="value",...} value [timestamp in ms]`, a sample per line.

Read as Prometheus reads it (`model/textparse/promlex.l`, `promparse.go`), but for a few
differences, some stricter and some laxer: docs/adr/0080 lists them all, and what `ingest`'s
own parser takes that is refused here. What Python takes for a blank, a digit or a number is
wider: `str.split` cuts at U+00A0, `float` takes `1_0` and Arabic digits. With those a line
that Prometheus refuses would become a sample nobody meant.

Not read: HELP and TYPE (a comment is skipped), OpenMetrics' exemplars and `# EOF`, and
names in quotes.
"""

import math
import re

from gregoreo.gateway.domain.packing import ReportedSample

_MAX_TIME = 2**63 - 1

# Blanks are space and tab, everywhere. After a name without labels there has to be one:
# Prometheus reads `m+1` as `m` at 1, which is more likely a name it does not allow.
_HEAD = re.compile(r"([A-Za-z_:][A-Za-z0-9_:]*)?(?:[ \t]*(\{)|[ \t]+)")
# The comma may be left out, as in Prometheus. The `*+` never gives back what it took, so a
# value without an end costs one pass; a plain `*` would try each way to cut it in two.
_PAIR = re.compile(r'[ \t]*([A-Za-z_][A-Za-z0-9_]*)[ \t]*=[ \t]*"((?:[^"\\]+|\\.)*+)"[ \t]*,?')
_CLOSE = re.compile(r"[ \t]*\}")
_TAIL = re.compile(r"[ \t]*([^ \t]+)(?:[ \t]+([^ \t]+))?")

# What Go's `ParseFloat` takes, less what Prometheus refuses beside it: `_`, and the hex
# floats with their `p`. NaN has no sign. re.ASCII: without it, U+0130 would pass for an `i`.
_VALUE = re.compile(
    r"[+-]?(?:(?:[0-9]+(?:\.[0-9]*)?|\.[0-9]+)(?:e[+-]?[0-9]+)?|(inf(?:inity)?))|nan",
    re.ASCII | re.IGNORECASE,
)
# 19 digits hold 2**63 - 1. Zeros before them are no reason to refuse, but Python's `int`
# refuses a text of over 4,300 digits, so they are left out.
_TIME = re.compile(r"0*([0-9]{1,19})")

_ESCAPES = {"\\\\": "\\", '\\"': '"', "\\n": "\n"}
_ESCAPE = re.compile(r"\\[\\\"n]")


def parse(body: bytes, now_ms: int) -> tuple[list[ReportedSample], list[str]]:
    """The samples of `body` in the order of their lines, and `line {n}: why` for each line
    that is none, from 1. One without a timestamp is of `now_ms`.

    Labels are given as written, repeated names and empty values included: what makes a
    series of them is for `ingest` to judge.

    Nothing is kept from one request to the next. Options were a cache of labels by their
    text (a scrape repeats its series, and labels are most of the work, but a second table
    beside the stream's ids, as large) or this. Cost: labels read again in each request.
    """

    # A line in its parts, left to right. Each ValueError is why the line is refused.
    # What it quotes is cut: a line may be as long as the body.
    def sample_of(line: str) -> ReportedSample:
        head = _HEAD.match(line)
        if head is None:
            raise ValueError(f"expected name{{labels}} value [timestamp], got {line!r:.100}")
        pairs = [("__name__", head[1])] if head[1] else []
        at = head.end()
        if head[2]:
            while pair := _PAIR.match(line, at):
                pairs.append((pair[1], unescaped(pair[2])))
                at = pair.end()
            close = _CLOSE.match(line, at)
            if close is None:
                raise ValueError(f"bad labels at {line[at:]!r:.100}")
            at = close.end()
        tail = _TAIL.fullmatch(line, at)
        if tail is None:
            raise ValueError(f"expected value [timestamp], got {line[at:]!r:.100}")
        return tuple(pairs), now_ms if tail[2] is None else time_of(tail[2]), value_of(tail[1])

    def unescaped(text: str) -> str:
        return _ESCAPE.sub(lambda found: _ESCAPES[found[0]], text)

    def value_of(text: str) -> float:
        found = _VALUE.fullmatch(text)
        if found is None:
            raise ValueError(f"bad value {text!r:.100}")
        value = float(text)
        # `float` gives infinity for a number too large, where Go gives an error.
        if math.isinf(value) and not found[1]:
            raise ValueError(f"value out of range {text!r:.100}")
        return value

    def time_of(text: str) -> int:
        found = _TIME.fullmatch(text)
        if found is None or int(found[1]) > _MAX_TIME:
            raise ValueError(f"bad timestamp {text!r:.100}")
        return int(found[1])

    samples: list[ReportedSample] = []
    errors: list[str] = []
    # Cut as bytes and only at "\n", as in Prometheus: `splitlines` also cuts at U+2028 and
    # others, which may stand in a label value. The "\r" of a "\r\n" goes with it. A real
    # newline inside a label value cuts there too, where Prometheus reads on to the quote:
    # that value was written wrong (it asks for `\\n`), and each line is read by itself.
    for number, raw in enumerate(body.split(b"\n"), 1):
        line = raw.removesuffix(b"\r").strip(b" \t")
        # A comment may hold any bytes, so it is skipped before it is decoded.
        if not line or line.startswith(b"#"):
            continue
        try:
            # Strict, and a line at a time. With U+FFFD for each bad byte two series could
            # become one, and with the whole body refused its good lines would be lost.
            samples.append(sample_of(line.decode()))
        except ValueError as refusal:  # a UnicodeDecodeError is one too
            errors.append(f"line {number}: {refusal}")
    return samples, errors
