"""Definitions accepted under semantics 1, which are accepted for as long as that is the number.

`check_of` is the rule for a definition on its way in and, of the semantics implemented, also
the reader of those in the log. A rule added to it, or to `Check`, would refuse what a log
already holds: every reader would call that log corrupted, and `ingest` would not start on it
(docs/adr/0085). The other tests of a definition would follow such a change, as whoever makes
it moves the tables and the reference with it. These bytes are held to what was accepted once.

**When a test here goes red**, `check_of` got stricter. Do not take the definition off the list
and do not edit it. Either ask the new rule at the way in alone, of new definitions (the config
loader, later the port), or raise `EVALUATION_SEMANTICS`. After it is raised, `CheckDefined`
still reads this list, `check_of` does not, and a list for the next number stands beside it.

A definition may be added at any time. Each is an edge of what is accepted:

- the least and the most of each key, and each form its value has (a measure, an exponent);
- each optional key alone, without the key it seems to need, and all of them together;
- two keys whose values look wrong beside each other;
- what a sensible rule would refuse: the check language standard already refuses an empty
  matcher, more than 30 labels in one, an empty label name or value, and `__replica__`;
- text at its longest once escaped, and text that looks like JSON, a path or a reserved name.

A key added to a definition brings its own, by the same list. A rule nobody thought of is seen
only if a definition here breaks it, so of two candidates the stranger one is worth more.
"""

import pytest

from gregoreo.facts.domain.checks.definition import CheckDefined, canonical, check_of
from tests.check_facts import AT

# Written whole, as a log holds them; only what fills a limit is a repetition.
UNDER_1: dict[str, bytes] = {
    "a matcher of nothing": (
        b'{"debounce":null,"matcher":{},"max_gap":null,"name":"up",'
        b'"resolve_debounce":null,"semantics":1,"threshold":0.5,"type":"threshold"}'
    ),
    "an empty label value": (
        b'{"debounce":null,"matcher":{"job":""},"max_gap":null,"name":"up",'
        b'"resolve_debounce":null,"semantics":1,"threshold":0.5,"type":"threshold"}'
    ),
    "an empty label name": (
        b'{"debounce":null,"matcher":{"":"api"},"max_gap":null,"name":"up",'
        b'"resolve_debounce":null,"semantics":1,"threshold":0.5,"type":"threshold"}'
    ),
    "a matcher on a label that is never stored": (
        b'{"debounce":null,"matcher":{"__replica__":"a"},"max_gap":null,"name":"up",'
        b'"resolve_debounce":null,"semantics":1,"threshold":0.5,"type":"threshold"}'
    ),
    "independent by a label that is never stored": (
        b'{"debounce":null,"independent_by":["__replica__"],"matcher":{"__name__":"up"},'
        b'"max_gap":null,"name":"up",'
        b'"resolve_debounce":null,"semantics":1,"threshold":0.5,"type":"threshold"}'
    ),
    "independent by a label the matcher fixes": (
        b'{"debounce":null,"independent_by":["job"],"matcher":{"job":"api"},'
        b'"max_gap":null,"name":"up",'
        b'"resolve_debounce":null,"semantics":1,"threshold":0.5,"type":"threshold"}'
    ),
    "label names Prometheus does not take": (
        b'{"debounce":null,"independent_by":["0","a b","a-b"],'
        b'"matcher":{"0":"x","__name__":"not a metric","a b":"y"},"max_gap":null,"name":"up",'
        b'"resolve_debounce":null,"semantics":1,"threshold":0.5,"type":"threshold"}'
    ),
    "a matcher of 31 labels": (
        b'{"debounce":null,"matcher":{'
        b'"a":"","b":"","c":"","d":"","e":"","f":"","g":"","h":"","i":"","j":"","k":"",'
        b'"l":"","m":"","n":"","o":"","p":"","q":"","r":"","s":"","t":"","u":"","v":"",'
        b'"w":"","x":"","y":"","z":"","za":"","zb":"","zc":"","zd":"","ze":""'
        b'},"max_gap":null,"name":"up",'
        b'"resolve_debounce":null,"semantics":1,"threshold":0.5,"type":"threshold"}'
    ),
    "a label name of 256 bytes in the matcher": (
        b'{"debounce":null,"matcher":{"' + b"n" * 256 + b'":"x"},"max_gap":null,"name":"up",'
        b'"resolve_debounce":null,"semantics":1,"threshold":0.5,"type":"threshold"}'
    ),
    # U+FFFF, then U+10000: in the order of code points. In that of UTF-16 it is the reverse.
    "astral keys": (
        rb'{"debounce":null,"independent_by":["\uffff","\ud800\udc00"],'
        rb'"matcher":{"\uffff":"a","\ud800\udc00":"b"},"max_gap":null,"name":"\ud83d\ude00",'
        rb'"resolve_debounce":null,"semantics":1,"threshold":0.5,"type":"threshold"}'
    ),
    "control characters everywhere": (
        rb'{"debounce":null,"independent_by":["\u0000"],"matcher":{"\t":"\n"},"max_gap":null,'
        rb'"name":"\u0000\r\u007f",'
        rb'"resolve_debounce":null,"semantics":1,"threshold":0.5,"type":"threshold"}'
    ),
    "a name that looks like an identity": (
        b'{"debounce":null,"matcher":{"__name__":"up"},"max_gap":null,'
        b'"name":"up@e1b2d5cd41b197ca",'
        b'"resolve_debounce":null,"semantics":1,"threshold":0.5,"type":"threshold"}'
    ),
    "a name of a space": (
        b'{"debounce":null,"matcher":{"__name__":"up"},"max_gap":null,"name":" ",'
        b'"resolve_debounce":null,"semantics":1,"threshold":0.5,"type":"threshold"}'
    ),
    "a name of 255 bytes": (
        b'{"debounce":null,"matcher":{"__name__":"up"},"max_gap":null,"name":"'
        + b"n" * 255
        + b'","resolve_debounce":null,"semantics":1,"threshold":0.5,"type":"threshold"}'
    ),
    "independent by eight labels": (
        b'{"debounce":null,"independent_by":["a","b","c","d","e","f","g","h"],'
        b'"matcher":{"__name__":"up"},"max_gap":null,"name":"up",'
        b'"resolve_debounce":null,"semantics":1,"threshold":0.5,"type":"threshold"}'
    ),
    "independent by a label of 255 bytes": (
        b'{"debounce":null,"independent_by":["'
        + b"n" * 255
        + b'"],"matcher":{"__name__":"up"},"max_gap":null,"name":"up",'
        b'"resolve_debounce":null,"semantics":1,"threshold":0.5,"type":"threshold"}'
    ),
    "the longest durations": (
        b'{"debounce":{"ms":9223372036854775807},"matcher":{"__name__":"up"},'
        b'"max_gap":9223372036854775807,"name":"up",'
        b'"resolve_debounce":{"ms":9223372036854775807},'
        b'"semantics":1,"threshold":0.5,"type":"threshold"}'
    ),
    "the most samples": (
        b'{"debounce":{"samples":4294967295},"matcher":{"__name__":"up"},"max_gap":null,'
        b'"name":"up","resolve_debounce":{"samples":4294967295},'
        b'"semantics":1,"threshold":0.5,"type":"threshold"}'
    ),
    "the least of each guard": (
        b'{"debounce":{"ms":1},"matcher":{"__name__":"up"},"max_gap":1,"name":"up",'
        b'"resolve_debounce":{"samples":1},"semantics":1,"threshold":0.5,"type":"threshold"}'
    ),
    "a gap shorter than the debounce": (
        b'{"debounce":{"ms":60000},"matcher":{"__name__":"up"},"max_gap":1,"name":"up",'
        b'"resolve_debounce":null,"semantics":1,"threshold":0.5,"type":"threshold"}'
    ),
    "a threshold of zero": (
        b'{"debounce":null,"matcher":{"__name__":"up"},"max_gap":null,"name":"up",'
        b'"resolve_debounce":null,"semantics":1,"threshold":0.0,"type":"threshold"}'
    ),
    "the least threshold": (
        b'{"debounce":null,"matcher":{"__name__":"up"},"max_gap":null,"name":"up",'
        b'"resolve_debounce":null,"semantics":1,"threshold":-1.7976931348623157e+308,'
        b'"type":"threshold"}'
    ),
    "the greatest threshold": (
        b'{"debounce":null,"matcher":{"__name__":"up"},"max_gap":null,"name":"up",'
        b'"resolve_debounce":null,"semantics":1,"threshold":1.7976931348623157e+308,'
        b'"type":"threshold"}'
    ),
    "the threshold nearest to zero": (
        b'{"debounce":null,"matcher":{"__name__":"up"},"max_gap":null,"name":"up",'
        b'"resolve_debounce":null,"semantics":1,"threshold":5e-324,"type":"threshold"}'
    ),
    # A guard on the way back and none on the way in, and a name with all that JSON gives meaning.
    "a resolve_debounce alone, and a name of brackets, quotes and a slash": (
        rb'{"debounce":null,"matcher":{"__name__":"up"},"max_gap":1,"name":"a/\"b\"\\[{[{",'
        rb'"resolve_debounce":{"ms":1},"semantics":1,"threshold":0.5,"type":"threshold"}'
    ),
    "every optional key, the way back longer than the way in": (
        b'{"debounce":{"samples":1},"independent_by":["__name__","gregoreo_x"],'
        b'"matcher":{"__name__":"up"},"max_gap":1,"name":"up",'
        b'"resolve_debounce":{"samples":2},"semantics":1,"threshold":1e+16,"type":"threshold"}'
    ),
    "a max_gap alone, and a small threshold": (
        b'{"debounce":null,"matcher":{"__name__":"up"},"max_gap":1,"name":"up",'
        b'"resolve_debounce":null,"semantics":1,"threshold":1e-07,"type":"threshold"}'
    ),
    # 255 bytes each, and 1,530 as they are escaped.
    "names of 255 NUL characters, and a threshold past 2^53": (
        rb'{"debounce":null,"independent_by":["'
        + rb"\u0000" * 255
        + rb'"],"matcher":{"__name__":"up"},"max_gap":null,"name":"'
        + rb"\u0000" * 255
        + rb'","resolve_debounce":null,"semantics":1,"threshold":1.2345678901234568e+17,'
        rb'"type":"threshold"}'
    ),
    "a name of characters that are none": (
        rb'{"debounce":null,"matcher":{"__name__":"up"},"max_gap":null,"name":"\uffff\ufdd0",'
        rb'"resolve_debounce":null,"semantics":1,"threshold":0.5,"type":"threshold"}'
    ),
    # "000" to "63f".
    "a matcher of 1,600 labels": (
        b'{"debounce":null,"matcher":{'
        + b",".join(b'"%03x":""' % n for n in range(1_600))
        + b'},"max_gap":null,"name":"up",'
        b'"resolve_debounce":null,"semantics":1,"threshold":0.5,"type":"threshold"}'
    ),
    "a label name of 10,000 bytes": (
        b'{"debounce":null,"matcher":{"' + b"n" * 10_000 + b'":"x"},"max_gap":null,"name":"up",'
        b'"resolve_debounce":null,"semantics":1,"threshold":0.5,"type":"threshold"}'
    ),
    # 138 bytes and the value.
    "16,384 bytes": (
        b'{"debounce":null,"matcher":{"job":"'
        + b"x" * (16_384 - 138)
        + b'"},"max_gap":null,"name":"up",'
        b'"resolve_debounce":null,"semantics":1,"threshold":0.5,"type":"threshold"}'
    ),
}


def test_the_longest_is_as_long_as_a_definition_may_be() -> None:
    assert len(UNDER_1["16,384 bytes"]) == 16_384


@pytest.mark.parametrize("case", UNDER_1)
def test_what_was_accepted_under_semantics_1_is_a_definition_still(case: str) -> None:
    assert canonical(check_of(UNDER_1[case])) == UNDER_1[case]


@pytest.mark.parametrize("case", UNDER_1)
def test_what_was_accepted_under_semantics_1_is_read_from_a_log_still(case: str) -> None:
    fact = CheckDefined.of(UNDER_1[case], AT)
    assert fact.definition == UNDER_1[case]
