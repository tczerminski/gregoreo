"""A fact row's words (fact_text.py): what each kind says, its optional parts
included, so a page never shows a fact as just its kind."""

import re

from gregoreo.query.application.fact_text import glyph, time_text, title, words


def test_a_drop_closing_names_the_series_and_why() -> None:
    row = {
        "kind": "transition",
        "identity": "cpu@v1",
        "from": "firing",
        "to": "ok",
        "cause": "series_dropped",
        "inputs": [],
        "drop": {"reason": "operator", "note": "gone", "series": {"__name__": "cpu", "h": "a"}},
    }
    # The transition's arrow is the readout label's, `→`: one way to say it.
    assert words(row) == (
        'cpu@v1 firing → ok (series_dropped): cpu{h="a"} dropped (operator: gone)'
    )
    assert glyph(row) == ("○", "st-ok")


def test_a_config_change_lists_its_differences_and_its_note() -> None:
    row = {
        "kind": "config_applied",
        "identities": [],
        "change": {
            "from": "cpu@v1",
            "to": None,
            "difference": [
                {"key": "threshold", "before": 0.9, "after": 0.8, "absent": None},
                {"key": "debounce", "before": None, "after": "5m", "absent": "before"},
            ],
            "note": "definition after: not recorded (cpu@v2)",
        },
    }
    assert words(row) == (
        "config applied: runs nothing; change cpu@v1 → none; threshold: 0.9 → 0.8;"
        " debounce: None → 5m (absent before); definition after: not recorded (cpu@v2)"
    )


def test_a_delivery_sent_again_says_how_often_and_a_bare_quarantine_has_no_sample() -> None:
    delivery = {
        "kind": "delivery",
        "state": "firing",
        "identity": "cpu@v1",
        "recipient": "alice",
        "channel": "slack",
        "target": "#ops",
        "decision_lsn": 3,
        "reference": "r",
        "also_at": [{"offset": 9, "index": 0}],
    }
    assert words(delivery).endswith(", sent 2 times")
    # The state as the domain spells it, as in every other place on the page.
    assert words(delivery).startswith("firing cpu@v1 to alice via slack #ops"), words(delivery)
    quarantine = {
        "kind": "check_quarantined",
        "identity": "cpu@v1",
        "failed_lsn": 4,
        "error": "E: x",
        "failure": None,
    }
    assert words(quarantine) == "quarantined cpu@v1 from LSN 4: E: x"
    # Coloured as the check axis' quarantined state, by its state class.
    assert glyph(quarantine) == ("◐", "st-quarantined")


def test_times_and_titles_say_their_clock_or_that_there_is_none() -> None:
    assert time_text(None, None) == "—"
    assert time_text(0, "data") == "1970-01-01T00:00:00Z d"
    assert title({"lsn": 5, "at": None, "clock": None}) == "LSN 5 · no time of its own"
    # A moment is said as a moment, with its clock: never as the epoch's
    # milliseconds, which no reader can read (the chart's markers said
    # "data clock, 1797300768000 ms").
    said = title({"lsn": 5, "at": 1, "clock": "wall", "position": {"offset": 7, "index": 2}})
    assert said.startswith("LSN 5 · audit.log offset 7 index 2 · "), said
    assert "1970-01-01T00:00:00" in said and "wall clock" in said, said
    assert not re.search(r"\b1 ms\b", said), said


def test_a_transition_shows_its_states_glyph() -> None:
    """The same glyphs as the strips (svg.STATE_GLYPHS), so a state reads alike
    in a row and in a lane."""
    for to, mark in (("pending", "◔"), ("firing", "●"), ("resolving", "◕"), ("ok", "○")):
        row = {"kind": "transition", "identity": "cpu@v1", "from": "ok", "to": to}
        assert glyph(row) == (mark, f"st-{to}"), to
