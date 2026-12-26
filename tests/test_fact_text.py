"""A fact row's words (fact_text.py): what each kind says, its optional parts
included, so a page never shows a fact as just its kind."""

import re
from typing import TYPE_CHECKING

from gregoreo.query.application.evidence import (
    DeliveryRow,
    Opened,
)
from gregoreo.query.application.fact_text import glyph, title, words
from gregoreo.query.application.facts import (
    CheckQuarantinedRow,
    CheckRemovedRow,
    FactHead,
    ScrapersConfigAppliedRow,
    ScrapingLeaderChangedRow,
    TransitionRow,
    TTLDropRow,
)

if TYPE_CHECKING:
    from gregoreo.query.application.facts import CheckDefinedRow

# What every row has: where it is, and when. The words below are about the
# rest; a row is whole so each function reads it as an answer gives it.
HEAD: FactHead = {"lsn": 5, "at": None, "clock": None, "position": {"offset": 7, "index": 2}}


def test_a_drop_closing_names_the_series_and_why() -> None:
    row: TransitionRow = {
        **HEAD,
        "kind": "transition",
        "identity": "cpu@v1",
        "from": "firing",
        "to": "ok",
        "cause": "dropped series",
        "inputs": [],
        "drop": {"reason": "operator", "note": "gone", "series": {"__name__": "cpu", "h": "a"}},
    }
    # The transition's arrow is the readout label's, `→`: one way to say it.
    assert words(row) == (
        'cpu@v1 firing → ok (dropped series): cpu{h="a"} dropped (operator: gone)'
    )
    assert glyph(row) == ("○", "st-ok")


def test_a_definition_says_what_it_changed() -> None:
    row: CheckDefinedRow = {
        **HEAD,
        "kind": "check_defined",
        "identity": "cpu@v2",
        "change": None,
        "again": False,
    }
    assert words(row) == "check defined cpu@v2"
    row["change"] = {
        "from": "cpu@v1",
        "to": "cpu@v2",
        "difference": [
            {"key": "threshold", "before": 0.9, "after": 0.8, "absent": None},
            {"key": "resolve_debounce", "before": None, "after": "5m", "absent": "before"},
            {"key": "independent_by", "before": ["host"], "after": None, "absent": None},
            {
                "key": "matcher",
                "before": {"job": "żółw"},
                "after": {"a": "1", "b": "2"},
                "absent": None,
            },
        ],
        "note": None,
    }
    # A key is words on a page: `resolve_debounce` reads without its underscore. A value is
    # written as in the definition, and as `explain` writes it: in JSON.
    assert words(row) == (
        "check defined cpu@v2; threshold 0.9 → 0.8;"
        ' resolve debounce null → "5m" (absent before);'
        ' independent by ["host"] → null;'
        ' matcher {"job": "żółw"} → {"a": "1", "b": "2"}'
    )
    row["change"] = {
        "from": "cpu@v1",
        "to": "cpu@v2",
        "difference": None,
        "note": "definition before: not recorded (cpu@v1)",
    }
    assert words(row) == "check defined cpu@v2; definition before: not recorded (cpu@v1)"


def test_a_check_defined_after_its_removal_is_defined_again() -> None:
    row: CheckDefinedRow = {
        **HEAD,
        "kind": "check_defined",
        "identity": "cpu@v1",
        "change": None,
        "again": True,
    }
    assert words(row) == "check defined cpu@v1; defined again"


def test_a_removal_says_which_version_ran_last_and_when() -> None:
    row: CheckRemovedRow = {
        **HEAD,
        "kind": "check_removed",
        "at": 1_000,
        "clock": "wall",
        "identity": "cpu@v1",
    }
    assert words(row) == "check removed cpu@v1"
    assert title(row) == ("LSN 5 · audit.log offset 7 index 2 · 1970-01-01T00:00:01Z wall clock")


def test_a_delivery_sent_again_says_how_often_and_a_bare_quarantine_has_no_sample() -> None:
    delivery: DeliveryRow = {
        "lsn": 5,
        "at": 1,
        "clock": "wall",
        "position": {"offset": 7, "index": 2},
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
    quarantine: CheckQuarantinedRow = {
        **HEAD,
        "kind": "check_quarantined",
        "identity": "cpu@v1",
        "failed_lsn": 4,
        "error": "E: x",
        "failure": None,
    }
    assert words(quarantine) == "quarantined cpu@v1 from LSN 4: E: x"
    # Coloured as the check axis' quarantined state, by its state class.
    assert glyph(quarantine) == ("◐", "st-quarantined")


def test_a_scraping_leader_change_names_its_cluster_and_both_replicas() -> None:
    row: ScrapingLeaderChangedRow = {
        **HEAD,
        "kind": "scraping_leader_changed",
        "cluster": "eu",
        "previous": "a",
        "leader": "b",
        "sample": {"labels": {"__name__": "up"}, "value": 1.0, "timestamp": 300},
    }
    assert words(row) == "scraping cluster eu: leader a → b"
    assert glyph(row) == ("⇄", "muted")


def test_a_scrapers_config_says_its_labels_and_timeout_or_that_it_is_off() -> None:
    row: ScrapersConfigAppliedRow = {
        **HEAD,
        "kind": "scrapers_config_applied",
        "config": {
            "cluster_label": "gregoreo_cluster",
            "replica_label": "__replica__",
            "failover_timeout_ms": 30_000,
        },
    }
    assert words(row) == (
        "scrapers' config: cluster label gregoreo_cluster, replica label __replica__,"
        " failover after 30000 ms"
    )
    assert glyph(row) == ("⇄", "muted")
    row["config"] = None
    assert words(row) == "scrapers' config: off"


def test_titles_say_their_clock_or_that_there_is_none() -> None:
    timeless: TTLDropRow = {**HEAD, "kind": "ttl_drop", "count": 1, "lowest": 1, "highest": 1}
    assert title(timeless) == ("LSN 5 · audit.log offset 7 index 2 · no time of its own")
    # An episode's opening is no row: it has no place in audit.log to say.
    opened: Opened = {
        "lsn": 5,
        "at": 0,
        "clock": "data",
        "cause": "sample",
        "identity": "cpu@v1",
        "inputs": [],
    }
    assert title(opened) == "LSN 5 · 1970-01-01T00:00:00Z data clock"
    # A moment is said as a moment, with its clock: never as the epoch's
    # milliseconds, which no reader can read (the chart's markers said
    # "data clock, 1797300768000 ms").
    walled: TTLDropRow = {
        **HEAD,
        "kind": "ttl_drop",
        "count": 1,
        "lowest": 1,
        "highest": 1,
        "at": 1,
        "clock": "wall",
    }
    said = title(walled)
    assert said.startswith("LSN 5 · audit.log offset 7 index 2 · "), said
    assert "1970-01-01T00:00:00" in said, said
    assert "wall clock" in said, said
    assert not re.search(r"\b1 ms\b", said), said


def test_a_transition_shows_its_states_glyph() -> None:
    """The same glyphs as the strips (svg.STATE_GLYPHS), so a state reads alike
    in a row and in a lane."""
    for to, mark in (("pending", "◔"), ("firing", "●"), ("resolving", "◕"), ("ok", "○")):
        row: TransitionRow = {
            **HEAD,
            "kind": "transition",
            "identity": "cpu@v1",
            "from": "ok",
            "to": to,
            "cause": "sample",
            "inputs": [],
            "drop": None,
        }
        assert glyph(row) == (mark, f"st-{to}"), to
