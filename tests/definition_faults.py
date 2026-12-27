"""Bytes that are no definition, each with what its refusal says, and definitions of semantics
nobody here implements. A check's definition is held to them wherever it is stored: in a
record of the log, in the audit and in a snapshot.
"""

from tests.check_facts import OTHER_SEMANTICS
from tests.drawn_definitions import up_of_size, up_with

GREATEST = 2**1024 - 2**970 - 1
"""The greatest whole number a float holds, rounded: one more rounds to an infinity."""

NO_NUMBERS = (b"0", b"-1", b"true", b"1.0", b"2.0", b"1e+16", b'"2"', b"null", b"[2]")
"""What is no number of any semantics: they are whole and begin at 1."""

NO_DEFINITIONS: dict[str, tuple[bytes, str]] = {
    **{
        f"semantics {token.decode()}": (up_with(semantics=token), "semantics")
        for token in NO_NUMBERS
    },
    "no semantics": (up_with(semantics=None), "semantics"),
    # Of the semantics implemented: exactly what `check_of` accepts.
    "a second spelling": (up_with(threshold=b"5e-1"), "canonical"),
    "another type": (up_with(type=b'"n_of_m"'), "type"),
    "an unknown key": (up_with(zone=b"1"), "zone"),
    "16,385 bytes": (up_of_size(16_385), "16[,_]?384"),
    "no definition": (b"", "definition"),
    # Of others: the name, the spelling and the limits.
    "semantics 2, no name": (up_with(semantics=b"2", name=None), "name"),
    "semantics 2, an empty name": (up_with(semantics=b"2", name=b'""'), "name"),
    "semantics 2, a name of 256 bytes": (
        up_with(semantics=b"2", name=b'"' + b"n" * 256 + b'"'),
        "name",
    ),
    "semantics 2, a name of 128 characters of 2 bytes": (
        up_with(semantics=b"2", name=b'"' + rb"\u00e9" * 128 + b'"'),
        "name",
    ),
    **{
        f"semantics 2, the name {token.decode()}": (
            up_with(semantics=b"2", name=token),
            "name",
        )
        for token in (b"null", b"7", b'["up"]', b'{"up":1}')
    },
    "semantics 2, a space": (up_with(semantics=b"2", max_gap=b" null"), "canonical"),
    "semantics 2, a newline after": (up_with(semantics=b"2") + b"\n", "canonical"),
    "semantics 2, 5e-1": (up_with(semantics=b"2", threshold=b"5e-1"), "canonical"),
    "semantics 2, an escaped letter": (
        up_with(semantics=b"2", name=rb'"\u0075p"'),
        "canonical",
    ),
    "semantics 2, a slash escaped": (
        up_with(semantics=b"2", type=rb'"a\/b"'),
        "canonical",
    ),
    "semantics 2, keys out of order": (
        b'{"semantics":2,"name":"up"}',
        "canonical",
    ),
    "semantics 2, inner keys out of order": (
        up_with(semantics=b"2", matcher=b'{"b":"","a":""}'),
        "canonical",
    ),
    "semantics 2, a key twice": (b'{"name":"up","name":"up","semantics":2}', "twice"),
    "semantics 2, the number twice": (
        b'{"name":"up","semantics":2,"semantics":2}',
        "twice",
    ),
    "semantics 2, a lone surrogate": (
        up_with(semantics=b"2", type=rb'"\ud800"'),
        "surrogate",
    ),
    "semantics 2, NaN": (up_with(semantics=b"2", threshold=b"NaN"), "NaN"),
    "semantics 2, 1e999": (up_with(semantics=b"2", threshold=b"1e999"), "too large"),
    "semantics 2, 33 deep": (
        up_with(semantics=b"2", matcher=b"[" * 32 + b"]" * 32),
        "nested",
    ),
    "semantics 2, 5,000 deep": (
        up_with(semantics=b"2", matcher=b"[" * 4_999 + b"]" * 4_999),
        "nested",
    ),
    "semantics 2, 16,385 bytes": (
        up_of_size(16_385).replace(b'"semantics":1', b'"semantics":2'),
        "16[,_]?384",
    ),
    "semantics 2, a whole number past the floats": (
        up_with(semantics=b"2", threshold=b"%d" % (GREATEST + 1)),
        "too large",
    ),
    "semantics 2, a negative one": (
        up_with(semantics=b"2", threshold=b"-%d" % (GREATEST + 1)),
        "too large",
    ),
    "semantics 2, 5,000 digits": (
        up_with(semantics=b"2", matcher=b"[" + b"9" * 5_000 + b"]"),
        "too large",
    ),
    "semantics past the floats": (up_with(semantics=b"1" + b"0" * 400), "too large"),
    "semantics 2 in a list": (b'[{"name":"up","semantics":2}]', "object"),
}
"""Bytes that are no definition, and what the refusal says."""

LATER: dict[str, bytes] = {
    "the least there is": b'{"name":"up","semantics":2}',
    "unknown keys": OTHER_SEMANTICS,
    "the keys of semantics 1, another type": up_with(semantics=b"3", type=b'"n_of_m"'),
    "a name of 255 bytes": up_with(semantics=b"2", name=b'"' + b"n" * 255 + b'"'),
    "a name of 127 characters of 2 bytes": up_with(
        semantics=b"2", name=b'"' + rb"\u00e9" * 127 + b'"'
    ),
    "semantics past an i64": up_with(semantics=b"18446744073709551616"),
    "32 deep": up_with(semantics=b"2", matcher=b"[" * 31 + b"]" * 31),
    "what check_of refuses under 1": up_with(
        semantics=b"2", independent_by=b"[]", max_gap=b"0", name=b'"up"', threshold=b"90"
    ),
    # Read as they stand: what they mean is that semantics' to say.
    "booleans": up_with(semantics=b"2", debounce=b"true", matcher=b"[false,true]"),
    "a negative zero": up_with(semantics=b"2", threshold=b"-0.0"),
    "the greatest whole number a float holds": up_with(semantics=b"2", threshold=b"%d" % GREATEST),
    "the least": up_with(semantics=b"2", threshold=b"-%d" % GREATEST),
}
"""Definitions of semantics nobody here implements, each canonical."""
