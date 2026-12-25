"""Definitions of checks as bytes: written member by member, broken on purpose, drawn.

The tables hold every way found for bytes to be, or not to be, a check's canonical
definition; the strategies draw a real definition and then leave it alone, break one thing
or replace it. Used by tests/test_definition.py and tests/test_fuzz_decoders.py.

A definition is put together from raw tokens, never by the code under test: a fault such as
a key twice, or a number spelled another way, has no form as a Python value.
"""

import json
from collections.abc import Callable
from dataclasses import dataclass

from hypothesis import strategies as st

from tests.check_facts import CPU_90, ESCAPED, EVERY_KEY, UP

KEYS = (
    "debounce",
    "independent_by",
    "matcher",
    "max_gap",
    "name",
    "resolve_debounce",
    "semantics",
    "threshold",
    "type",
)
"""Every key of a definition, in the order canonical bytes have them."""

_UP = {
    "debounce": b"null",
    "matcher": b'{"__name__":"up"}',
    "max_gap": b"null",
    "name": b'"up"',
    "resolve_debounce": b"null",
    "semantics": b"1",
    "threshold": b"0.5",
    "type": b'"threshold"',
}


def written(members: list[tuple[str, bytes]]) -> bytes:
    return b"{" + b",".join(b'"%s":%s' % (key.encode(), raw) for key, raw in members) + b"}"


def up_with(**raw: bytes | None) -> bytes:
    """`UP` with these members' tokens in place of its own; None leaves the member out."""
    members = {**_UP, **raw}
    return written([(k, token) for k in sorted(members) if (token := members[k]) is not None])


def up_of_size(size: int) -> bytes:
    """A definition of exactly `size` bytes, sound but for its size: its matcher's value fills it."""
    room = size - len(up_with(matcher=b'{"job":""}'))
    return up_with(matcher=b'{"job":"' + b"x" * room + b'"}')


def nested(levels: int) -> bytes:
    """`UP` whose bytes are nested `levels` deep: the definition, its matcher, and lists."""
    lists = levels - 2
    return up_with(matcher=b'{"job":' + b"[" * lists + b"]" * lists + b"}")


def names(count: int) -> bytes:
    return b"[" + b",".join(b'"n%d"' % n for n in range(count)) + b"]"


# --- not a definition, and what the refusal says --------------------------------------

REFUSED: dict[str, tuple[bytes, str]] = {
    # The bytes, before any parser reads them.
    "16,385 bytes": (up_of_size(16_385), r"16[,_]?384"),
    "a million bytes": (b" " * 1_000_000, r"16[,_]?384"),
    "nested 33 deep": (nested(33), "nested"),
    "nested 5,000 deep": (nested(5_000), "nested"),
    "33 brackets that never close": (b"[" * 33, "nested"),
    "33 objects that never close": (b'{"a":' * 33, "nested"),
    "closed before it is opened, then 33 deep": (b"]}" * 40 + b"[" * 33, "nested"),
    "33 deep after a string with an escaped quote": (
        up_with(name=b'"\\"]]"', matcher=b'{"\\"":' + b"[" * 31 + b"]" * 31 + b"}"),
        "nested",
    ),
    "a byte order mark": (b"\xef\xbb\xbf" + UP, "byte order mark"),
    "a byte that is no UTF-8": (b"\xff", "UTF-8"),
    "a name that is no UTF-8": (up_with(name=b'"\xff"'), "UTF-8"),
    "a character cut short": (up_with(name=b'"\xc3"'), "UTF-8"),
    "a slash in two bytes": (up_with(name=b'"\xc0\xaf"'), "UTF-8"),
    "a surrogate as three bytes": (up_with(name=b'"\xed\xa0\x80"'), "UTF-8"),
    "UTF-16 with its mark": (UP.decode().encode("utf-16"), "UTF-8"),
    # Not JSON.
    "an open brace": (b"{", "JSON"),
    "no bytes": (b"", "JSON"),
    "spaces alone": (b"  ", "JSON"),
    "UTF-16 without a mark": (UP.decode().encode("utf-16-le"), "JSON"),
    "UTF-32 without a mark": (UP.decode().encode("utf-32-be"), "JSON"),
    "the last brace missing": (UP[:-1], "JSON"),
    "two definitions": (UP + UP, "JSON"),
    "a NUL after the end": (UP + b"\0", "JSON"),
    "a mark after the end": (UP + b"\xef\xbb\xbf", "JSON"),
    "a comma after the last member": (UP[:-1] + b",}", "JSON"),
    "a comma after the last name": (up_with(independent_by=b'["a",]'), "JSON"),
    "a comment": (b"/**/" + UP, "JSON"),
    "single quotes": (up_with(name=b"'up'"), "JSON"),
    "a key without quotes": (UP.replace(b'"name"', b"name"), "JSON"),
    "a raw newline in a string": (up_with(name=b'"u\np"'), "JSON"),
    "a raw NUL in a string": (up_with(name=b'"u\0p"'), "JSON"),
    "an escape that is none": (up_with(name=rb'"\x75p"'), "JSON"),
    "an escape of three digits": (up_with(name=rb'"\u075"'), "JSON"),
    "an escape with an underscore": (up_with(name=rb'"\u0_75"'), "JSON"),
    "an escape with a sign": (up_with(name=rb'"\u+075"'), "JSON"),
    "a number with a plus": (up_with(threshold=b"+0.5"), "JSON"),
    "a number without its zero": (up_with(threshold=b".5"), "JSON"),
    "a number that ends in a point": (up_with(threshold=b"5."), "JSON"),
    "a number with a zero before it": (up_with(threshold=b"00.5"), "JSON"),
    "a number in hexadecimal": (up_with(threshold=b"0x1"), "JSON"),
    "a number with an underscore": (up_with(threshold=b"1_0.0"), "JSON"),
    "digits that are not ASCII": (up_with(threshold="\uff11.5".encode()), "JSON"),
    "True": (up_with(max_gap=b"True"), "JSON"),
    # A key twice, wherever it stands and however it is spelled.
    "the name twice": (UP[:-1] + b',"name":"up"}', "twice"),
    "the name twice, once escaped": (UP[:-1] + b',"\\u006eame":"up"}', "twice"),
    "a matcher's label twice": (up_with(matcher=b'{"a":"1","a":"2"}'), "twice"),
    "a debounce's measure twice": (up_with(debounce=b'{"ms":1,"ms":1}'), "twice"),
    "a key twice where no object may be": (
        up_with(independent_by=b'["a",{"b":1,"b":2}]'),
        "twice",
    ),
    # Numbers JSON has not, or no float holds.
    "NaN": (up_with(threshold=b"NaN"), "NaN"),
    "Infinity": (up_with(threshold=b"Infinity"), "Infinity"),
    "-Infinity": (up_with(threshold=b"-Infinity"), "Infinity"),
    "NaN where no number may be": (up_with(name=b"NaN"), "NaN"),
    "1e999": (up_with(threshold=b"1e999"), "too large"),
    "-1e999": (up_with(threshold=b"-1e999"), "too large"),
    "1e999 where no number may be": (up_with(name=b"1e999"), "too large"),
    "a threshold of 401 digits": (up_with(threshold=b"1" + b"0" * 400), "too large"),
    "the first integer past the floats": (
        up_with(threshold=str(2**1024 - 2**970).encode()),
        "too large",
    ),
    "a threshold of 5,000 digits": (up_with(threshold=b"9" * 5_000), "too large"),
    "a max_gap of 5,000 digits": (up_with(max_gap=b"9" * 5_000), "too large"),
    # Half of a surrogate pair, in every place a string has.
    "a lone surrogate in the name": (up_with(name=rb'"\ud800"'), "surrogate"),
    "the second half alone": (up_with(name=rb'"\udc00"'), "surrogate"),
    "the halves the wrong way round": (up_with(name=rb'"\udc00\ud800"'), "surrogate"),
    "a lone surrogate in a matcher's key": (up_with(matcher=rb'{"\ud800":"a"}'), "surrogate"),
    "a lone surrogate in a matcher's value": (up_with(matcher=rb'{"a":"\ud800"}'), "surrogate"),
    "a lone surrogate in independent_by": (up_with(independent_by=rb'["\ud800"]'), "surrogate"),
    "a lone surrogate in a key": (UP[:-1] + rb',"\ud800":1}', "surrogate"),
    "a lone surrogate in the type": (up_with(type=rb'"\ud800"'), "surrogate"),
    # Not the keys, or not their types.
    "null": (b"null", "object"),
    "a list": (b"[]", "object"),
    "a list of a definition": (b"[" + UP + b"]", "object"),
    "a string": (b'"up"', "object"),
    "a number": (b"1", "object"),
    "an unknown key": (up_with(zone=b"1"), "zone"),
    "a key in capitals": (up_with(name=None, NAME=b'"up"'), "NAME"),
    **{f"no {key}": (up_with(**{key: None}), f"missing.*{key}") for key in _UP},
    "independent_by empty": (up_with(independent_by=b"[]"), "independent_by"),
    "independent_by null": (up_with(independent_by=b"null"), "independent_by"),
    "independent_by a string": (up_with(independent_by=b'"az"'), "independent_by"),
    "independent_by an object": (up_with(independent_by=b'{"az":1}'), "independent_by"),
    "independent_by of a number": (up_with(independent_by=b"[1]"), "independent_by"),
    "independent_by of a list": (up_with(independent_by=b'[["az"]]'), "independent_by"),
    "independent_by of null": (up_with(independent_by=b"[null]"), "independent_by"),
    "another type": (up_with(type=b'"n_of_m"'), "type"),
    "the type a list": (up_with(type=b'["threshold"]'), "type"),
    "semantics 2": (up_with(semantics=b"2"), "semantics"),
    "semantics 0": (up_with(semantics=b"0"), "semantics"),
    "semantics 1.0": (up_with(semantics=b"1.0"), "semantics"),
    "semantics true": (up_with(semantics=b"true"), "semantics"),
    'semantics "1"': (up_with(semantics=b'"1"'), "semantics"),
    "semantics null": (up_with(semantics=b"null"), "semantics"),
    "the name null": (up_with(name=b"null"), "name"),
    "the name a number": (up_with(name=b"1"), "name"),
    "the name a list": (up_with(name=b'["up"]'), "name"),
    "the matcher a list": (up_with(matcher=b"[]"), "matcher"),
    "the matcher a list of pairs": (up_with(matcher=b'[["a","b"]]'), "matcher"),
    "the matcher null": (up_with(matcher=b"null"), "matcher"),
    "a matcher's value a number": (up_with(matcher=b'{"a":1}'), "matcher"),
    "a matcher's value null": (up_with(matcher=b'{"a":null}'), "matcher"),
    "a matcher's value a list": (up_with(matcher=b'{"a":["b"]}'), "matcher"),
    "a matcher's value nested 32 deep": (nested(32), "matcher"),
    "the threshold a string": (up_with(threshold=b'"0.5"'), "threshold"),
    "the threshold true": (up_with(threshold=b"true"), "threshold"),
    "the threshold null": (up_with(threshold=b"null"), "threshold"),
    "the threshold a list": (up_with(threshold=b"[0.5]"), "threshold"),
    "max_gap true": (up_with(max_gap=b"true"), "max_gap"),
    "max_gap false": (up_with(max_gap=b"false"), "max_gap"),
    "max_gap 1.0": (up_with(max_gap=b"1.0"), "max_gap"),
    "max_gap a string": (up_with(max_gap=b'"1m"'), "max_gap"),
    "max_gap an object": (up_with(max_gap=b'{"ms":1}'), "max_gap"),
    **{
        f"{key} {token.decode()}": (up_with(**{key: token}), rf"\b{key}")
        for key in ("debounce", "resolve_debounce")
        for token in (
            b"{}",
            b"[]",
            b"3",
            b"true",
            b'"30s"',
            b'{"ms":null}',
            b'{"ms":"1"}',
            b'{"ms":1.0}',
            b'{"ms":true}',
            b'{"samples":true}',
            b'{"samples":3.0}',
            b'{"s":1}',
            b'{"ms":1,"samples":1}',
            b'{"ms":1,"s":1}',
            # Its limits.
            b'{"samples":0}',
            b'{"samples":-1}',
            b'{"samples":4294967296}',
            b'{"ms":0}',
            b'{"ms":-1}',
            b'{"ms":9223372036854775808}',
        )
    },
    # The other limits.
    "max_gap 0": (up_with(max_gap=b"0"), "max_gap"),
    "max_gap -1": (up_with(max_gap=b"-1"), "max_gap"),
    "max_gap 2^63": (up_with(max_gap=b"9223372036854775808"), "max_gap"),
    "a threshold of negative zero": (up_with(threshold=b"-0.0"), "threshold"),
    "a threshold that rounds to negative zero": (up_with(threshold=b"-1e-999"), "threshold"),
    "a threshold of a whole negative zero": (up_with(threshold=b"-0"), "threshold|canonical"),
    "a name of 0 bytes": (up_with(name=b'""'), "name"),
    "a name of 256 bytes": (up_with(name=b'"' + b"n" * 256 + b'"'), "name"),
    "a name of 128 characters, 256 bytes": (
        up_with(name=b'"' + rb"\u00e9" * 128 + b'"'),
        "name",
    ),
    "nine independent_by names": (up_with(independent_by=names(9)), "independent_by"),
    "independent_by not in order": (
        up_with(independent_by=b'["b","a"]'),
        "independent_by|canonical",
    ),
    "independent_by twice the same": (up_with(independent_by=b'["a","a"]'), "independent_by"),
    "independent_by an empty name": (up_with(independent_by=b'[""]'), "independent_by"),
    "independent_by a name of 256 bytes": (
        up_with(independent_by=b'["' + b"n" * 256 + b'"]'),
        "independent_by",
    ),
    "independent_by a name of 86 characters, 258 bytes": (
        up_with(independent_by=b'["' + rb"\u20ac" * 86 + b'"]'),
        "independent_by",
    ),
}

SECOND_SPELLINGS: dict[str, bytes] = {
    # A definition for whoever reads its values, but not its bytes.
    "0.50": up_with(threshold=b"0.50"),
    "5e-1": up_with(threshold=b"5e-1"),
    "5.0e-01": up_with(threshold=b"5.0e-01"),
    "90 for 90.0": CPU_90.replace(b"90.0", b"90"),
    "0 for 0.0": up_with(threshold=b"0"),
    "2^53 + 1, which no float holds": up_with(threshold=b"9007199254740993"),
    "2^53 + 1 with a point": up_with(threshold=b"9007199254740993.0"),
    "more digits than it takes": up_with(threshold=b"0.1000000000000000055"),
    "of two as short the other": up_with(threshold=b"1125899906842624.3"),
    "the same written out": up_with(threshold=b"1125899906842624.25"),
    "2^-44 with a digit more": up_with(threshold=b"5.6843418860808015e-14"),
    "1e16": up_with(threshold=b"1e16"),
    "1E+16": up_with(threshold=b"1E+16"),
    "1.0e+16": up_with(threshold=b"1.0e+16"),
    "1e+016": up_with(threshold=b"1e+016"),
    "1e+16 written out": up_with(threshold=b"10000000000000000.0"),
    "1e+15": up_with(threshold=b"1e+15"),
    "0.00001": up_with(threshold=b"0.00001"),
    "1e-5": up_with(threshold=b"1e-5"),
    "1e-04": up_with(threshold=b"1e-04"),
    "4.9e-324": up_with(threshold=b"4.9e-324"),
    "a number that rounds to zero": up_with(threshold=b"1e-999"),
    "a space after a colon": UP.replace(b'"name":', b'"name": '),
    "a space after a comma": UP.replace(b',"name"', b', "name"'),
    "a space in the matcher": UP.replace(b'{"__name__"', b'{ "__name__"'),
    "a space before": b" " + UP,
    "a newline after": UP + b"\n",
    "a tab inside": UP.replace(b':"up"}', b':"up"\t}'),
    "two keys swapped": UP.replace(b'"max_gap":null,"name":"up"', b'"name":"up","max_gap":null'),
    "a matcher not in order": CPU_90.replace(b'{"job":"api"}', b'{"job":"api","dc":"eu"}'),
    # U+FFFF is before U+10000 as a code point, and after it in UTF-16.
    "a matcher in the order of UTF-16": up_with(matcher=rb'{"\ud800\udc00":"","\uffff":""}'),
    "independent_by in the order of UTF-16": up_with(independent_by=rb'["\ud800\udc00","\uffff"]'),
    "a letter escaped": up_with(name=rb'"\u0075p"'),
    "a letter of a key escaped": UP.replace(b'"name"', rb'"\u006eame"'),
    "a slash escaped": up_with(name=rb'"a\/b"'),
    "a character not escaped": up_with(name='"\u00e9"'.encode()),
    "a pair not escaped": up_with(name='"\U0001f600"'.encode()),
    "a DEL not escaped": up_with(name=b'"\x7f"'),
    "capitals in an escape": up_with(name=rb'"\u00E9"'),
    "a newline by its number": up_with(name=rb'"\u000a"'),
    "a quote by its number": up_with(name=rb'"\u0022"'),
}


# --- the edges of what is one ---------------------------------------------------------

ACCEPTED: dict[str, bytes] = {
    "a name of 255 bytes": up_with(name=b'"' + rb"\u00e9" * 127 + b'x"'),
    "a name of 255 bytes, in pairs": up_with(name=b'"' + rb"\ud83d\ude00" * 63 + b'abc"'),
    "a name of one byte": up_with(name=b'"u"'),
    "a name of a NUL": up_with(name=rb'"\u0000"'),
    "every short escape": up_with(name=rb'"\"\\\b\f\n\r\t"'),
    "a vertical tab, which has no short escape": up_with(name=rb'"\u000b"'),
    "a DEL escaped": up_with(name=rb'"\u007f"'),
    "a slash": up_with(name=b'"a/b"'),
    # Brackets in a string nest nothing, whatever escape stands before them.
    "brackets in a string": up_with(name=b'"' + b"[{" * 40 + b'"'),
    "brackets after an escaped quote": up_with(name=b'"\\"' + b"[" * 40 + b'"'),
    "a string that ends in a backslash": up_with(name=rb'"\\"'),
    "an empty matcher": up_with(matcher=b"{}"),
    "a matcher of an empty label": up_with(matcher=b'{"":""}'),
    "a matcher in the order of code points": up_with(matcher=rb'{"\uffff":"","\ud800\udc00":""}'),
    "one independent_by name": up_with(independent_by=names(1)),
    "eight independent_by names": up_with(independent_by=names(8)),
    "an independent_by name of 255 bytes": up_with(independent_by=b'["' + b"n" * 255 + b'"]'),
    "independent_by in the order of code points": up_with(
        independent_by=rb'["\uffff","\ud800\udc00"]'
    ),
    **{
        f"{key} {token.decode()}": up_with(**{key: token})
        for key in ("debounce", "resolve_debounce")
        for token in (
            b'{"samples":1}',
            b'{"samples":4294967295}',
            b'{"ms":1}',
            b'{"ms":9223372036854775807}',
        )
    },
    "max_gap 1": up_with(max_gap=b"1"),
    "max_gap 2^63 - 1": up_with(max_gap=b"9223372036854775807"),
    **{
        f"a threshold of {token.decode()}": up_with(threshold=token)
        for token in (
            b"0.0",
            b"-0.5",
            b"0.1",
            b"0.30000000000000004",
            b"0.0001",
            b"1e-05",
            b"1000000000000000.0",
            b"9007199254740992.0",
            b"9999999999999998.0",
            b"1e+16",
            b"1.0000000000000002e+16",
            # As near to 1125899906842624.3: of the two the even one is written.
            b"1125899906842624.2",
            # 2^-44: 5.684341886080801e-14 is nearer to it, and reads as the float before.
            b"5.684341886080802e-14",
            b"2.2250738585072014e-308",
            b"5e-324",
            b"-5e-324",
            b"1.7976931348623157e+308",
            b"-1.7976931348623157e+308",
        )
    },
    "exactly 16,384 bytes": up_of_size(16_384),
}


# --- drawn ----------------------------------------------------------------------------


@dataclass(frozen=True)
class Drawn:
    """What a check is built from: each guard as its number, and which measure it has."""

    name: str
    matcher: dict[str, str]
    threshold: float
    debounce: tuple[str, int] | None
    resolve_debounce: tuple[str, int] | None
    max_gap: int | None
    independent_by: list[str]

    def members(self) -> list[tuple[str, bytes]]:
        """The members of its canonical definition, in their order."""

        def raw(value: object) -> bytes:
            return json.dumps(value, separators=(",", ":")).encode("ascii")

        def wait(measured: tuple[str, int] | None) -> bytes:
            return b"null" if measured is None else raw(dict([measured]))

        tokens = {
            "debounce": wait(self.debounce),
            "independent_by": raw(self.independent_by) if self.independent_by else None,
            "matcher": raw({key: self.matcher[key] for key in sorted(self.matcher)}),
            "max_gap": raw(self.max_gap),
            "name": raw(self.name),
            "resolve_debounce": wait(self.resolve_debounce),
            "semantics": b"1",
            "threshold": raw(self.threshold),
            "type": b'"threshold"',
        }
        return [(key, token) for key in KEYS if (token := tokens[key]) is not None]


# Biased to what an escape, an order or a length may get wrong: the controls, the quote and
# the backslash, DEL, and both sides of U+0080, U+0800 and U+10000.
_CHARACTERS = st.sampled_from('ab_"\\/[{\n\t\0\x1f\x7f\x80\u00e9\u07ff\u0800\uffff\U00010000') | (
    st.characters(codec="utf-8")
)
# The first text a process draws makes Hypothesis list every character of UTF-8: 0.65 s where no
# `.hypothesis/` holds the list, as in each run of the gates. Drawn by a composite strategy, that
# counts as the time of its first example, and a busy machine fails the health check of slow
# input. So the list is made here, on import, once for every text of the process. Options were
# characters without a codec (0.08 s, but any other text still pays) and suppressing the check
# (it would hide a strategy that is slow by itself).
_CHARACTERS.validate()


def _named(least: int) -> st.SearchStrategy[str]:
    return st.text(_CHARACTERS, min_size=least, max_size=70).filter(
        lambda text: len(text.encode()) <= 255
    )


def _positive(most: int) -> st.SearchStrategy[int]:
    return st.integers(1, 100) | st.integers(1, most) | st.just(most)


_WAITS = st.none() | st.one_of(
    st.tuples(st.just("ms"), _positive(2**63 - 1)),
    st.tuples(st.just("samples"), _positive(2**32 - 1)),
)

SOUND = st.builds(
    Drawn,
    name=_named(1),
    matcher=st.dictionaries(_named(0), _named(0), max_size=4),
    threshold=(
        st.floats(allow_nan=False, allow_infinity=False)
        | st.integers(-(10**17), 10**17).map(float)
        | st.integers(-(10**6), 10**6).map(lambda n: n / 1000)
    ).filter(lambda value: str(value) != "-0.0"),
    debounce=_WAITS,
    resolve_debounce=_WAITS,
    max_gap=st.none() | _positive(2**63 - 1),
    independent_by=st.lists(_named(1), max_size=8, unique=True).map(sorted),
)

# Every token of the tables, for any key: what is sound for one is hostile to another.
TOKENS = (
    b"null",
    b"true",
    b"false",
    b"0",
    b"-0",
    b"1",
    b"-1",
    b"2",
    b"1.0",
    b"0.5",
    b"-0.0",
    b"5e-1",
    b"1e+16",
    b"1e16",
    b"1e999",
    b"1e-999",
    b"NaN",
    b"-Infinity",
    b"4294967295",
    b"4294967296",
    b"9223372036854775807",
    b"9223372036854775808",
    b"1" + b"0" * 400,
    b"9" * 5_000,
    b'""',
    b'"threshold"',
    b'"1"',
    b'"\xff"',
    b'"\xc3\xa9"',
    rb'"\ud800"',
    rb'"\u00e9"',
    rb'"\u0061"',
    b'"' + b"n" * 255 + b'"',
    b'"' + b"n" * 256 + b'"',
    b"[]",
    b'["a"]',
    b'["b","a"]',
    b'["a","a"]',
    b'[""]',
    b"[1]",
    names(8),
    names(9),
    b"{}",
    b'{"a":"b"}',
    b'{"b":"","a":""}',
    b'{"a":"","a":""}',
    b'{"a":1}',
    b'{"ms":1}',
    b'{"ms":0}',
    b'{"ms":1.0}',
    b'{"ms":true}',
    b'{"samples":4294967296}',
    b'{"ms":1,"samples":1}',
    b"[" * 40 + b"]" * 40,
    b"",
)

type Fault = Callable[[st.DrawFn, list[tuple[str, bytes]]], bytes]


def _another_token(draw: st.DrawFn, members: list[tuple[str, bytes]]) -> bytes:
    at = draw(st.integers(0, len(members) - 1))
    members[at] = (members[at][0], draw(st.sampled_from(TOKENS)))
    return written(members)


def _a_key_gone(draw: st.DrawFn, members: list[tuple[str, bytes]]) -> bytes:
    del members[draw(st.integers(0, len(members) - 1))]
    return written(members)


def _a_key_more(draw: st.DrawFn, members: list[tuple[str, bytes]]) -> bytes:
    key = draw(st.sampled_from(["", "zone", "Name", "independent_by", "direction"]))
    members.append((key, draw(st.sampled_from(TOKENS))))
    return written(sorted(members))


def _a_key_twice(draw: st.DrawFn, members: list[tuple[str, bytes]]) -> bytes:
    at = draw(st.integers(0, len(members) - 1))
    members.insert(at, members[at])
    return written(members)


def _keys_out_of_order(draw: st.DrawFn, members: list[tuple[str, bytes]]) -> bytes:
    return written(draw(st.permutations(members)))


def _a_byte_more(draw: st.DrawFn, members: list[tuple[str, bytes]]) -> bytes:
    data = written(members)
    at = draw(st.integers(0, len(data)))
    return data[:at] + draw(st.sampled_from([bytes([b]) for b in STRUCTURE])) + data[at:]


def _cut(draw: st.DrawFn, members: list[tuple[str, bytes]]) -> bytes:
    data = written(members)
    return data[: draw(st.integers(0, len(data) - 1))]


def _a_bit_flipped(draw: st.DrawFn, members: list[tuple[str, bytes]]) -> bytes:
    data = bytearray(written(members))
    data[draw(st.integers(0, len(data) - 1))] ^= 1 << draw(st.integers(0, 7))
    return bytes(data)


def _too_long(draw: st.DrawFn, members: list[tuple[str, bytes]]) -> bytes:
    """Padded to about the most bytes a definition has, by its matcher."""
    rest = [(key, token) for key, token in members if key != "matcher"]
    size = draw(st.integers(16_382, 16_387))
    room = size - len(written(sorted([*rest, ("matcher", b'{"":""}')])))
    return written(sorted([*rest, ("matcher", b'{"":"' + b"x" * room + b'"}')]))


def _random_bytes(draw: st.DrawFn, members: list[tuple[str, bytes]]) -> bytes:  # noqa: ARG001 (a fault's shape)
    return draw(st.binary(max_size=64) | st.text('{}[]":,\\01.e-anulrtsf ').map(str.encode))


STRUCTURE = b'" ,:{}[]\\0-.e\n\0\xff'
"""Bytes that mean something to a JSON parser, and three that end or break a string."""

FAULTS: dict[str, Fault] = {
    "another token": _another_token,
    "a key gone": _a_key_gone,
    "a key more": _a_key_more,
    "a key twice": _a_key_twice,
    "keys out of order": _keys_out_of_order,
    "a byte more": _a_byte_more,
    "cut": _cut,
    "a bit flipped": _a_bit_flipped,
    "about the most bytes": _too_long,
    "random bytes": _random_bytes,
}

CASES: dict[str, bytes] = {
    "UP": UP,
    "CPU_90": CPU_90,
    "EVERY_KEY": EVERY_KEY,
    "ESCAPED": ESCAPED,
    **ACCEPTED,
    **{case: data for case, (data, _) in REFUSED.items()},
    **SECOND_SPELLINGS,
}
"""Every case of the tables, by its name."""


@st.composite
def hostile_definitions(draw: st.DrawFn) -> tuple[str, bytes]:
    """What was done to a sound definition, and its bytes after. Now and then a case of
    the tables, by its own name; "none" leaves it as it was drawn."""
    if draw(st.integers(0, 3)) == 0:
        case = draw(st.sampled_from(sorted(CASES)))
        return f"the case {case}", CASES[case]
    members = draw(SOUND).members()
    # "none" last: the first of a list is drawn far more often than its share.
    fault = draw(st.sampled_from([*FAULTS, "none"]))
    return fault, written(members) if fault == "none" else FAULTS[fault](draw, members)
