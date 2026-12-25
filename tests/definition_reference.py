"""An independent judge of a check's canonical definition.

`is_definition(data)` says whether these bytes are one, by the rules of
gregoreo/facts/docs/check-language.md (Section 7.4, the canonical bytes; Section 12.1, the
limits) for the form a check has: `type`, `matcher` and the guards. It is the oracle the
validator (`check_of`) is compared with, so it imports nothing from gregoreo.

It works in another way too, or both could share one mistake. The validator parses JSON,
builds the check, writes it again and compares. Here nothing is parsed into a value and
written back: canonical bytes have one order of keys and no spaces, so they are a regular
language, and one pattern recognises it. What a pattern cannot say is asked of the parts
it found: the escapes of a string, the order of a list, and whether a number is the
shortest one that reads as its float. That last is worked out on whole numbers and
fractions, with no `float`, `repr` or `json`.
"""

import re
from fractions import Fraction

MAX_BYTES = 16_384
MAX_COUNT = 4_294_967_295
MAX_DURATION = 9_223_372_036_854_775_807

# A string: printable ASCII but for the quote and the backslash, or an escape. Which code
# point an escape may stand for is `_code_points`' to say.
_STRING = rb'"(?:[ !#-\[\]-~]|\\["\\bfnrt]|\\u[0-9a-f]{4})*+"'
_WHOLE = rb"[1-9][0-9]*+"
_WAIT = rb'(?:null|\{"ms":' + _WHOLE + rb'\}|\{"samples":' + _WHOLE + rb"\})"
_PAIR = _STRING + rb":" + _STRING
_DEFINITION = re.compile(
    rb'\{"debounce":(?P<debounce>' + _WAIT + rb")"
    rb'(?:,"independent_by":\[(?P<names>' + _STRING + rb"(?:," + _STRING + rb")*+)\])?"
    rb',"matcher":\{(?P<matcher>(?:' + _PAIR + rb"(?:," + _PAIR + rb")*+)?)\}"
    rb',"max_gap":(?P<max_gap>null|' + _WHOLE + rb")"
    rb',"name":(?P<name>' + _STRING + rb")"
    rb',"resolve_debounce":(?P<resolve_debounce>' + _WAIT + rb")"
    rb',"semantics":1'
    rb',"threshold":(?P<threshold>-?[0-9]++(?:\.[0-9]++)?(?:e[+-][0-9]++)?)'
    rb',"type":"threshold"\}'
)
_ONE_STRING = re.compile(_STRING)
_UNIT = re.compile(rb"\\u([0-9a-f]{4})|\\(.)|(.)")
_SHORT = {b'"': 0x22, b"\\": 0x5C, b"b": 8, b"f": 12, b"n": 10, b"r": 13, b"t": 9}


def is_definition(data: bytes) -> bool:
    if len(data) > MAX_BYTES or (found := _DEFINITION.fullmatch(data)) is None:
        return False
    name = _code_points(found["name"])
    labels = _strings(found["matcher"])
    names = _strings(found["names"] or b"")
    if name is None or labels is None or names is None:
        return False
    return (
        _is_name(name)
        and _ascending(labels[::2])
        and _ascending(names)
        and len(names) <= 8
        and all(_is_name(each) for each in names)
        and _is_wait(found["debounce"])
        and _is_wait(found["resolve_debounce"])
        and (found["max_gap"] == b"null" or _at_most(found["max_gap"], MAX_DURATION))
        and _is_float(found["threshold"].decode("ascii"))
    )


def _strings(text: bytes) -> list[list[int]] | None:
    """The code points of each string in `text`, or None if one of them is no text."""
    strings = [_code_points(each) for each in _ONE_STRING.findall(text)]
    whole = [each for each in strings if each is not None]
    return whole if len(whole) == len(strings) else None


def _code_points(quoted: bytes) -> list[int] | None:
    """The code points a string stands for. None for an escape that has a shorter form or
    none to need, and for half of a surrogate pair."""
    points: list[int] = []
    high: int | None = None
    for unit in _UNIT.finditer(quoted[1:-1]):
        code, short, plain = unit.groups()
        if code is not None:
            point = int(code, 16)
            if point in (8, 9, 10, 12, 13) or 0x20 <= point < 0x7F:
                return None
        else:
            point = _SHORT[short] if short is not None else plain[0]
        if high is not None:
            if not 0xDC00 <= point <= 0xDFFF:
                return None
            points.append(0x10000 + (high - 0xD800) * 0x400 + (point - 0xDC00))
            high = None
        elif 0xD800 <= point <= 0xDBFF:
            high = point
        elif 0xDC00 <= point <= 0xDFFF:
            return None
        else:
            points.append(point)
    return None if high is not None else points


def _is_name(points: list[int]) -> bool:
    size = sum(1 + (p >= 0x80) + (p >= 0x800) + (p >= 0x10000) for p in points)
    return 1 <= size <= 255


def _ascending(names: list[list[int]]) -> bool:
    return all(names[i] < names[i + 1] for i in range(len(names) - 1))


def _at_most(digits: bytes, most: int) -> bool:
    # The length first: a number of thousands of digits is never read.
    return len(digits) <= len(str(most)) and int(digits) <= most


def _is_wait(text: bytes) -> bool:
    if text == b"null":
        return True
    key, digits = text[2:-1].split(b'":')
    return _at_most(digits, MAX_DURATION if key == b"ms" else MAX_COUNT)


def _is_float(token: str) -> bool:
    """Whether `token` is how canonical bytes write some finite float (Section 7.4, rule 5)."""
    text = token.removeprefix("-")
    if text == "0.0":
        return token == text  # a negative zero is no value of a definition
    parts = _parts(text)
    if parts is None:
        return False
    digits, exponent = parts
    # The value is 0.DIGITS x 10^exponent. No float has more than 17 digits, or is outside
    # these exponents: asked before any power of ten is raised.
    if len(digits) > 17 or not -323 <= exponent <= 309:
        return False
    value = Fraction(int(digits)) * Fraction(10) ** (exponent - len(digits))
    near = _nearest(value)
    if near is None:
        return False
    exact, low, high, closed = near

    def reads_as_it(other: Fraction) -> bool:
        return low < other < high or (closed and other in (low, high))

    def beside(count: int) -> tuple[int, int, Fraction]:
        """The numbers of `count` digits on either side of the float, in units of the last."""
        unit = Fraction(10) ** (exponent - count)
        below = exact // unit
        return below, below + 1, unit

    if len(digits) > 1:
        below, above, unit = beside(len(digits) - 1)
        if reads_as_it(below * unit) or reads_as_it(above * unit):
            return False  # a shorter one reads back as the same float
    # Of those as short that read as it, the nearest to the float; of two as near, the even
    # one. Below a power of two the nearest may read as the float before.
    below, above, unit = beside(len(digits))
    reading = [n for n in (below, above) if reads_as_it(n * unit)]
    return min(reading, key=lambda n: (abs(n * unit - exact), n % 2)) * unit == value


def _parts(text: str) -> tuple[str, int] | None:
    """`text` as (digits, e) of 0.DIGITS x 10^e, or None if it is not written by the rule."""
    if found := re.fullmatch(r"([1-9])(?:\.([0-9]*[1-9]))?e([+-])([0-9]{2,3})", text):
        first, rest, sign, power = found.groups()
        if len(power) == 3 and power[0] == "0":
            return None
        exponent = int(sign + power) + 1
        return None if -4 < exponent <= 16 else (first + (rest or ""), exponent)
    if found := re.fullmatch(r"(0|[1-9][0-9]*)\.(0|[0-9]*[1-9])", text):
        whole, fraction = found.groups()
        if whole == "0":
            digits = fraction.lstrip("0")
            exponent = len(digits) - len(fraction)
        else:
            digits = (whole + fraction).rstrip("0")
            exponent = len(whole)
        return (digits, exponent) if -4 < exponent <= 16 else None
    return None


def _nearest(value: Fraction) -> tuple[Fraction, Fraction, Fraction, bool] | None:
    """The float nearest to a positive `value`: itself, the two ends of what reads as it,
    and whether the ends do. None if that is zero, or past the largest float."""
    # A float is m x 2^q with m < 2^53, and m >= 2^52 but at the smallest q, -1074.
    q = value.numerator.bit_length() - value.denominator.bit_length() - 53
    while value >= Fraction(2) ** (q + 53):
        q += 1
    q = max(q, -1074)
    m = round(value / Fraction(2) ** q)  # half to even, as a float is read
    if m == 2**53:
        m, q = 2**52, q + 1
    if m == 0 or q > 971:
        return None
    unit = Fraction(2) ** q
    # Below a power of two the floats are twice as close.
    down = unit / 4 if m == 2**52 and q > -1074 else unit / 2
    return m * unit, m * unit - down, m * unit + unit / 2, m % 2 == 0
