"""The marble diagram parser and runner (tests/marble.py), tested on its own.

The docs' diagrams are only worth anything if a wrong diagram fails loudly
and a malformed one says where it is broken, so the helper that reads them
gets its own tests: every way a block can be malformed, and a diagram that
is deliberately wrong.
"""

import textwrap

import pytest

from tests import marble
from tests.marble import Marble, MarbleError, parse, render, run, verify

BASIC = """\
check:   threshold 0.9, debounce 2
value:   0.1  0.95  0.95  0.1
count:   .    1     .     .
phase:   OK   PEND  FIRE  OK
notify:  .    .     ●     ○
"""


def test_a_valid_block_is_read_row_by_row() -> None:
    m = parse(BASIC)
    assert m.check == "threshold 0.9, debounce 2"
    assert m.rows["value"] == ("0.1", "0.95", "0.95", "0.1")
    assert m.rows["phase"] == ("OK", "PEND", "FIRE", "OK")
    assert "series" not in m.rows
    assert "t" not in m.rows


def test_blank_lines_are_ignored() -> None:
    assert parse("\n" + BASIC + "\n\n") == parse(BASIC)


def test_run_computes_every_row_from_a_real_check() -> None:
    m = parse("check: threshold 0.9, debounce 2\nvalue: 0.1 0.95 0.95 0.1\n")
    done = run(m)
    # The window is gone once the series fires: FIRING has no count.
    assert done.rows["count"] == (".", "1", ".", ".")
    assert done.rows["phase"] == ("OK", "PEND", "FIRE", "OK")
    assert done.rows["notify"] == (".", ".", "●", "○")


def test_run_shows_resolving_as_its_own_phase_with_a_count() -> None:
    m = parse("check: threshold 1, resolve_debounce 2\nvalue: 2 0 0\n")
    done = run(m)
    assert done.rows["phase"] == ("FIRE", "RESOLV", "OK")
    assert done.rows["count"] == (".", "1", ".")
    assert done.rows["notify"] == ("●", ".", "○")


def test_run_default_time_is_fifteen_seconds_per_column() -> None:
    # A 30 s debounce at 15 s columns: the third sample, 30 s after the first.
    m = parse("check: threshold 1, debounce 30s\nvalue: 2 2 2\n")
    assert run(m).rows["phase"] == ("PEND", "PEND", "FIRE")


def test_run_takes_times_from_the_t_row() -> None:
    m = parse("check: threshold 1, debounce 30s\nt: 0 10 20\nvalue: 2 2 2\n")
    assert run(m).rows["phase"] == ("PEND", "PEND", "PEND")


def test_run_reads_nan_as_no_sample() -> None:
    m = parse("check: threshold 1, debounce 3\nvalue: 2 NaN 2 2\n")
    assert run(m).rows["phase"] == ("PEND", "PEND", "PEND", "FIRE")


def test_run_keeps_a_state_per_series() -> None:
    m = parse("check: threshold 1, debounce 2\nseries: a b a b\nvalue: 2 2 2 2\n")
    done = run(m)
    assert done.rows["count"] == ("1", "1", ".", ".")
    # One alert for the check: only the first series to fire notifies.
    assert done.rows["notify"] == (".", ".", "●", ".")


def test_run_passes_max_gap_to_the_check() -> None:
    m = parse("check: threshold 1, debounce 3, max_gap 20s\nt: 0 10 60 70\nvalue: 2 2 2 2\n")
    assert run(m).rows["count"] == ("1", "2", "1", "2")


def test_run_does_not_touch_the_rows_it_was_given() -> None:
    m = parse(BASIC)
    assert run(m).rows == m.rows
    assert run(m) is not m


def test_verify_accepts_a_right_diagram() -> None:
    verify(BASIC)


def test_a_wrong_diagram_fails_and_names_the_column() -> None:
    wrong = BASIC.replace("PEND  FIRE  OK", "PEND  PEND  OK")
    with pytest.raises(MarbleError) as caught:
        verify(wrong, origin="docs/checks.md", first_line=40)
    message = str(caught.value)
    assert "docs/checks.md:43" in message  # the phase row: the 4th row, the first is line 40
    assert "column 3" in message
    assert "phase" in message
    assert "expected PEND" in message
    assert "got FIRE" in message


def test_only_the_first_differing_column_is_reported() -> None:
    wrong = BASIC.replace(".    1     .     .", ".    5     6     .")
    with pytest.raises(MarbleError, match="column 2"):
        verify(wrong)


def test_a_row_that_is_absent_is_not_compared() -> None:
    verify("check:  threshold 0.9, debounce 2\nvalue:  0.1  0.95  0.95\nphase:  OK   PEND  FIRE\n")


@pytest.mark.parametrize(
    ("block", "line", "text"),
    [
        ("", 1, "no `check:` row"),
        ("check: threshold 1\n", 2, "no `value:` row"),
        ("check: threshold 1\nvalue: 1\nflavour: x\n", 3, "unknown row 'flavour'"),
        ("check: threshold 1\nvalue: 1\nvalue: 2\n", 3, "row 'value' twice"),
        ("check: threshold 1\nvalue: 1\njust some words\n", 3, "name:"),
        ("check: threshold 1\nvalue:\n", 2, "no columns"),
        ("check: threshold 1\nvalue: 1 2\nphase: OK\n", 3, "1 column, but `value:` has 2"),
        ("check: threshold 1\nvalue: 1 two\n", 2, "'two' is not a number"),
        ("check: threshold 1\nvalue: 1 inf\n", 2, "'inf' is not a number"),
        ("check: threshold 1\nvalue: 1 nan\n", 2, "'nan' is not a number"),
        ("check: threshold 1\nvalue: 1\ncount: x\n", 3, "'x' is not a count"),
        ("check: threshold 1\nvalue: 1\ncount: -1\n", 3, "'-1' is not a count"),
        ("check: threshold 1\nvalue: 1\nphase: FIRING\n", 3, "'FIRING' is not a phase"),
        ("check: threshold 1\nvalue: 1\nnotify: x\n", 3, "'x' is not a notification"),
        ("check: threshold 1\nvalue: 1\nt: 1.5\n", 3, "'1.5' is not a time"),
        ("check: threshold 1\nvalue: 1\nt: -1\n", 3, "'-1' is not a time"),
        ("check: threshold 1\nvalue: 1 2 3\nt: 0 20 10\n", 3, "column 3 (10) is before"),
        ("check: debounce 2\nvalue: 1\n", 1, "must start with `threshold <number>`"),
        ("check: threshold high\nvalue: 1\n", 1, "'high' is not a number"),
        ("check: threshold inf\nvalue: 1\n", 1, "'inf' is not a number"),
        ("check: threshold 1, colour 3\nvalue: 1\n", 1, "unknown setting 'colour'"),
        ("check: threshold 1, debounce\nvalue: 1\n", 1, "'debounce' needs a value"),
        ("check: threshold 1, debounce 2, debounce 3\nvalue: 1\n", 1, "'debounce' twice"),
        ("check: threshold 1, debounce 0\nvalue: 1\n", 1, "omit it for no debounce"),
        ("check: threshold 1, debounce 3x\nvalue: 1\n", 1, "'debounce' must be"),
        ("check: threshold 1, max_gap 5\nvalue: 1\n", 1, "'max_gap' must be a duration"),
        ("check: threshold 1,, debounce 2\nvalue: 1\n", 1, "empty setting"),
    ],
)
def test_a_malformed_block_fails_naming_file_and_line(block: str, line: int, text: str) -> None:
    with pytest.raises(MarbleError) as caught:
        parse(block, origin="docs/x.md", first_line=10)
    assert str(caught.value).startswith(f"docs/x.md:{10 + line - 1}: ")
    assert text in str(caught.value)


def test_the_error_names_the_block_when_no_origin_is_given() -> None:
    with pytest.raises(MarbleError, match=r"^marble:1: "):
        parse("flavour: x\n")


def test_render_aligns_columns_and_keeps_a_canonical_row_order() -> None:
    m = parse("notify: . ●\nphase: OK FIRE\nvalue: 0.1 0.95\ncheck: threshold 0.9\n")
    assert render(m) == (
        "check:   threshold 0.9\nvalue:   0.1  0.95\nphase:   OK   FIRE\nnotify:  .    ●\n"
    )


def test_a_rendered_block_reads_back_the_same() -> None:
    m = parse(BASIC)
    assert parse(render(m)) == m


def test_verify_refuses_columns_that_are_not_aligned() -> None:
    crooked = BASIC.replace("count:   .    1     .     .", "count:   . 1 . .")
    with pytest.raises(MarbleError, match="not aligned") as caught:
        verify(crooked, origin="docs/x.md", first_line=5)
    # The whole canonical block, ready to paste over the crooked one.
    assert str(caught.value).endswith("replace the block with:\n" + BASIC)


def test_times_may_repeat_across_series() -> None:
    # Two series scraped at the same time: equal times are not a decrease.
    m = parse("check: threshold 1\nseries: a b\nt: 0 0\nvalue: 2 2\n")
    assert run(m).rows["notify"] == ("●", ".")


def test_the_example_in_the_module_docstring_is_a_right_diagram() -> None:
    # The first diagram a reader of tests/marble.py meets must be true too.
    doc = textwrap.dedent(marble.__doc__.split("```marble\n", 1)[1].split("```", 1)[0])
    verify(doc, origin="tests/marble.py")


def test_the_marble_type_is_comparable_and_hashable_by_value() -> None:
    assert isinstance(parse(BASIC), Marble)
    assert parse(BASIC) == parse(BASIC)


# --- The fact: row ------------------------------------------------------------

FACTS = """\
check:  threshold 0.9, debounce 2
value:  0.1  0.95  0.95  0.1
phase:  OK   PEND  FIRE  OK
fact:   .    +P    FIRE  OK
"""


def test_fact_row_of_a_right_diagram_passes() -> None:
    verify(FACTS)


def test_fact_row_names_every_edge_a_sample_takes() -> None:
    m = parse(
        "check: threshold 1, debounce 2, resolve_debounce 2\n"
        "value: 2 0 2 2 0 2 0 0\n"
        "fact: . . . . . . . .\n"
    )
    assert run(m).rows["fact"] == ("+P", "-P", "+P", "FIRE", "+R", "-R", "+R", "OK")


def test_fact_row_shows_a_window_restart_and_nothing_for_a_count_or_a_nan() -> None:
    m = parse(
        "check: threshold 1, debounce 3, max_gap 20s\n"
        "t: 0 10 60 70 75 80\n"
        "value: 2 2 2 NaN 2 2\n"
        "fact: . . . . . .\n"
    )
    assert run(m).rows["fact"] == ("+P", ".", "~", ".", ".", "FIRE")


def test_fact_row_without_a_wait_fires_and_resolves_at_once() -> None:
    m = parse("check: threshold 1\nvalue: 0 2 2 0\nfact: . . . .\n")
    assert run(m).rows["fact"] == (".", "FIRE", ".", "OK")


def test_fact_row_with_a_wrong_token_fails_naming_the_column() -> None:
    wrong = FACTS.replace("fact:   .    +P    FIRE  OK", "fact:   .    +P    +P    OK")
    with pytest.raises(MarbleError) as caught:
        verify(wrong, origin="docs/checks.md", first_line=40)
    message = str(caught.value)
    assert "docs/checks.md:43" in message  # the fact row: the 4th row, the first is line 40
    assert "fact, column 3" in message
    assert "expected +P" in message
    assert "got FIRE" in message


def test_fact_row_with_an_unknown_token_is_refused_naming_file_and_line() -> None:
    with pytest.raises(MarbleError) as caught:
        parse("check: threshold 1\nvalue: 1 2\nfact: . FIRED\n", origin="docs/x.md", first_line=10)
    assert str(caught.value).startswith("docs/x.md:12: ")
    assert "'FIRED' is not a fact" in str(caught.value)


def test_fact_row_is_computed_only_when_the_diagram_has_it() -> None:
    assert "fact" not in run(parse(BASIC)).rows


def test_fact_row_is_drawn_between_phase_and_notify() -> None:
    m = parse("notify: . ●\nfact: . FIRE\nphase: OK FIRE\nvalue: 0.1 0.95\ncheck: threshold 0.9\n")
    assert render(m) == (
        "check:   threshold 0.9\n"
        "value:   0.1  0.95\n"
        "phase:   OK   FIRE\n"
        "fact:    .    FIRE\n"
        "notify:  .    ●\n"
    )
