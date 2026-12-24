"""Prometheus' text format as the gateway reads it: what Prometheus' own lexer takes, and
no more (docs/adr/0080).

Each expectation is written by hand from Prometheus' rules (`model/textparse/promlex.l`,
and Go's `strconv.ParseFloat` for a value). Labels come out as they were written, twice
the same name and empty values included: what makes a series is `ingest`'s to judge.
"""

import math

import pytest

from gregoreo.gateway.adapters.http.text_format import parse

NOW = 42
M = (("__name__", "m"),)

# What Python takes for a blank, or for the end of a line, and Prometheus does not.
_NO_BLANKS = [
    pytest.param("\u2028", id="line-separator"),
    pytest.param("\x85", id="next-line"),
    pytest.param("\xa0", id="no-break-space"),
    pytest.param("\v", id="vertical-tab"),
    pytest.param("\f", id="form-feed"),
    pytest.param("\r", id="carriage-return"),
]


def _refused(line: str | bytes) -> str:
    """Why `line` is refused. It is the second of three, and the other two are read."""
    raw = line.encode() if isinstance(line, str) else line
    samples, errors = parse(b"m 1 1\n" + raw + b"\nm 3 3\n", NOW)
    assert samples == [(M, 1, 1.0), (M, 3, 3.0)]
    [error] = errors
    number, _, reason = error.partition(": ")
    assert number == "line 2"
    assert reason
    assert "\n" not in reason  # one line of the answer
    return reason


def _read(line: str) -> tuple[tuple[tuple[str, str], ...], int, float]:
    samples, errors = parse(line.encode(), NOW)
    assert errors == []
    [sample] = samples
    return sample


# --- lines -------------------------------------------------------------------------------


def test_samples_are_given_in_the_order_of_their_lines() -> None:
    body = b'cpu{job="api",host="a"} 0.5 1000\nup 1\n\ncpu{host="a",job="api"} 2 3'
    assert parse(body, NOW) == (
        [
            ((("__name__", "cpu"), ("job", "api"), ("host", "a")), 1000, 0.5),
            ((("__name__", "up"),), NOW, 1.0),
            ((("__name__", "cpu"), ("host", "a"), ("job", "api")), 3, 2.0),
        ],
        [],
    )


def test_an_empty_body_holds_nothing() -> None:
    assert parse(b"", NOW) == ([], [])


def test_every_line_is_counted_also_one_that_holds_no_sample() -> None:
    body = b"\n# HELP m help\r\n \t\n\r\nm x\n  # an indented comment\nm 1 5\nm y\n"
    samples, errors = parse(body, NOW)
    assert samples == [(M, 5, 1.0)]
    assert [error.partition(": ")[0] for error in errors] == ["line 5", "line 8"]


def test_a_carriage_return_before_the_newline_goes_with_it() -> None:
    assert parse(b'm 1\r\nm 1 5\r\nm{a="1"} 1 \r\n', NOW) == (
        [(M, NOW, 1.0), (M, 5, 1.0), ((*M, ("a", "1")), NOW, 1.0)],
        [],
    )


@pytest.mark.parametrize("line", ["\tm\t 1 \t 5\t ", '\t m \t{\t a\t= "1" ,\tb ="2" , } \t1\t5 '])
def test_spaces_and_tabs_may_stand_between_any_two_parts(line: str) -> None:
    labels, time, value = _read(line)
    assert labels in (M, (*M, ("a", "1"), ("b", "2")))
    assert (time, value) == (5, 1.0)


@pytest.mark.parametrize("c", _NO_BLANKS)
@pytest.mark.parametrize(
    "line",
    [
        "{c}m 2 2",
        "m{c}2 2",
        "m 2{c}2",
        "m 2 2{c}x",  # not the last: a "\r" there is of the line's end
        "m 2{c} 2",
        'm{c}{{a="1"}} 2 2',
        'm{{{c}a="1"}} 2 2',
        'm{{a{c}="1"}} 2 2',
        'm{{a={c}"1"}} 2 2',
        'm{{a="1"{c}}} 2 2',
        'm{{a="1",{c}b="2"}} 2 2',
        'm{{a="1"}}{c}2 2',
    ],
)
def test_no_other_character_is_a_blank(line: str, c: str) -> None:
    _refused(line.format(c=c))


@pytest.mark.parametrize("c", [c for c in _NO_BLANKS if c.id != "carriage-return"])
@pytest.mark.parametrize("line", ["m 2{c}", "m 2 2{c}", 'm{{a="1"}} 2{c}', "{c}"])
def test_no_other_character_goes_from_a_line_s_end(line: str, c: str) -> None:
    _refused(line.format(c=c))


@pytest.mark.parametrize("c", _NO_BLANKS)
def test_any_character_but_a_newline_may_stand_in_a_label_value(c: str) -> None:
    assert _read(f'm{{a="x{c}y"}} 1 5') == ((*M, ("a", f"x{c}y")), 5, 1.0)


@pytest.mark.parametrize("c", _NO_BLANKS)
def test_a_comment_goes_on_to_the_newline(c: str) -> None:
    assert parse(f"# HELP m help{c}m 2 5\nm 1 5\n".encode(), NOW) == ([(M, 5, 1.0)], [])


# --- bytes that are no text ----------------------------------------------------------------


@pytest.mark.parametrize(
    "line",
    [
        b'm{a="\xff"} 2 2',
        b"m\xff 2 2",
        b"m 2\xff 2",
        b"m 2 2\xff",
        b"\xff",
        b'm{a="\xed\xa0\x80"} 2',
    ],
    ids=["label", "name", "value", "timestamp", "alone", "surrogate"],
)
def test_a_line_that_is_not_utf_8_is_refused(line: bytes) -> None:
    # Read as U+FFFD, two series whose bytes differ would become one.
    _refused(line).encode()  # and the reason can be sent


def test_a_comment_is_not_read_whatever_its_bytes() -> None:
    assert parse(b"# \xff\xfe {\n#\xff\nm 1 5\n", NOW) == ([(M, 5, 1.0)], [])


# --- labels --------------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("head", "labels"),
    [
        ("m{}", M),
        ('m{a="1",}', (*M, ("a", "1"))),
        ("a:b:c", (("__name__", "a:b:c"),)),
        ("_m1", (("__name__", "_m1"),)),
        ('m{a=""}', (*M, ("a", ""))),
        ('m{a="1",a="2"}', (*M, ("a", "1"), ("a", "2"))),
        ('{a="1"}', (("a", "1"),)),
        ('{__name__="m"}', M),
        ('m{__name__="n"}', (*M, ("__name__", "n"))),
        ("{}", ()),
        (r'm{a="x \"q\" } y",b="c:\\n",c="1\n2"}', (*M, ("a", 'x "q" } y'), ("b", "c:\\n"), ("c", "1\n2"))),
        (r'm{a="\t\d"}', (*M, ("a", r"\t\d"))),
        ('m{a="{b=1}, #"}', (*M, ("a", "{b=1}, #"))),
        ('m{a="é"}', (*M, ("a", "é"))),
    ],
)  # fmt: skip
def test_labels_are_given_as_they_are_written(
    head: str, labels: tuple[tuple[str, str], ...]
) -> None:
    assert _read(f"{head} 1 5") == (labels, 5, 1.0)


def test_a_brace_needs_no_blank_after_it() -> None:
    assert _read('m{a="1"}2 5') == ((*M, ("a", "1")), 5, 2.0)


@pytest.mark.parametrize(
    "line",
    [
        "m",
        "m 1 2 3",
        "m 1 2 # a comment",
        'm{a="1"}',
        'm{a="1" 1 5',
        'm{a="1',
        "m{a=1} 1 5",
        "m{a} 1 5",
        'm{="1"} 1 5',
        'm{1a="1"} 1 5',
        'm{a:b="1"} 1 5',
        'm{é="1"} 1 5',
        'm{a="1"b="2"} 1 5',
        'm{a="1",,b="2"} 1 5',
        'm{,a="1"} 1 5',
        "m} 1 5",
        "m n 1 5",
        'm n{a="1"} 1 5',
        "1m 1 5",
        "a-b 1 5",
        "é 1 5",
        "= 1 5",
    ],
)
def test_a_line_the_format_does_not_have_is_refused(line: str) -> None:
    _refused(line)


# --- values and times ----------------------------------------------------------------------


@pytest.mark.parametrize(
    ("text", "value"),
    [
        ("0", 0.0),
        ("-2.5", -2.5),
        ("+1", 1.0),
        ("007", 7.0),
        ("1.", 1.0),
        (".5", 0.5),
        ("-.5", -0.5),
        ("1e3", 1000.0),
        ("1.E+3", 1000.0),
        ("5e-1", 0.5),
        ("1.7976931348623157e308", 1.7976931348623157e308),
        ("1e-400", 0.0),
        ("Inf", math.inf),
        ("+Inf", math.inf),
        ("-Inf", -math.inf),
        ("infinity", math.inf),
        ("-INFINITY", -math.inf),
    ],
)
def test_a_value_go_reads(text: str, value: float) -> None:
    assert _read(f"m {text} 5") == (M, 5, value)


def test_a_zero_keeps_its_sign() -> None:
    assert math.copysign(1, _read("m -0")[2]) == -1.0


@pytest.mark.parametrize("text", ["nan", "NaN", "NAN"])
def test_not_a_number_is_a_value(text: str) -> None:
    labels, time, value = _read(f"m {text} 5")
    assert (labels, time) == (M, 5)
    assert math.isnan(value)


@pytest.mark.parametrize(
    "text",
    [
        *("1_0", "1_000.5", "٣", "\uff11", "0x1p4", "0x10", "0X1P4", "1p4", "1e", "1e+", "e3", "."),
        *("1e400", "-1e400", "1.7976931348623159e308", "9" * 400),
        *("-nan", "+nan", "nan(1)", "in", "infinit", "+", "--1", "1,5", "x", '"1"', "0b1", "1L"),
    ],
)
def test_a_value_prometheus_does_not_read_is_refused(text: str) -> None:
    _refused(f"m {text}")
    _refused(f"m {text} 5")


@pytest.mark.parametrize(
    ("text", "time"),
    [
        ("0", 0),
        ("05", 5),
        ("9223372036854775807", 2**63 - 1),
        ("0" * 5_000 + "5", 5),
    ],
    ids=["zero", "a-leading-zero", "the-last", "many-leading-zeros"],
)
def test_a_timestamp_is_digits(text: str, time: int) -> None:
    assert _read(f"m 1 {text}") == (M, time, 1.0)


@pytest.mark.parametrize(
    "text",
    [
        *("+5", "-5", "-0", "5.0", "5e3", "1_0", "٣", "\uff15", "²", "0x5", "x", "nan"),
        *("9223372036854775808", "18446744073709551617", "9" * 5_000),
    ],
    ids=lambda text: text[:20],
)
def test_a_timestamp_with_a_sign_or_past_64_bits_is_refused(text: str) -> None:
    _refused(f"m 1 {text}")
