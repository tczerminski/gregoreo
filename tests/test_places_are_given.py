"""Whoever draws or reads an alert gives the places of its facts in wall time.

What they are is read from the log (gregoreo/query/application/placing.py). A default of none
would draw a picture all the same, with the alert ended where it opened: a wrong one, and
nothing would say that they were forgotten. `{}` is what a caller says that has none.
"""

from collections.abc import Callable
from pathlib import Path
from typing import Any

import pytest

from gregoreo.query import open_series_log
from gregoreo.query.application.alert_page import episode_page
from gregoreo.query.application.chart import chart_window, episode_chart
from gregoreo.query.application.evidence import EvidenceAnswer
from gregoreo.query.application.placing import placed
from gregoreo.query.application.strips import episode_strip, events, state_spans
from tests.alert_diagrams import every
from tests.test_fragments import CHART
from tests.test_strips import fixture_evidence

FOUND: EvidenceAnswer = fixture_evidence(("ok", "firing", 100), ("firing", "ok", 300))
FACTS = placed(FOUND, places={})
CALLS: dict[str, tuple[Callable[..., Any], tuple[Any, ...], dict[str, Any]]] = {
    "placed": (placed, (FOUND,), {}),
    "events": (events, (FOUND, FACTS, {}), {}),
    "state_spans": (state_spans, (FOUND, FACTS, 0, 500), {}),
    "episode_strip": (episode_strip, (FOUND, 0, 500, 800), {}),
    "episode_page": (
        episode_page,
        (FOUND, CHART),
        {"samples": every(CHART["points"]), "unsent": [FOUND["opened"]["lsn"]]},
    ),
    "chart_window": (chart_window, (FOUND, None), {}),
}


def _refuses(function: Callable[..., Any], *given: Any, **named: Any) -> None:
    function(*given, **named, places={})  # nothing else is missing
    with pytest.raises(TypeError, match=r"missing 1 required .*'places'"):
        function(*given, **named)


@pytest.mark.parametrize("name", CALLS)
def test_a_picture_without_the_places_of_its_facts_is_refused(name: str) -> None:
    function, given, named = CALLS[name]
    _refuses(function, *given, **named)


def test_a_chart_without_the_places_of_its_facts_is_refused(tmp_path: Path) -> None:
    with open_series_log(tmp_path) as log:
        _refuses(episode_chart, log, FOUND, None)
