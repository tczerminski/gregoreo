"""How a problem's time and series are written (gregoreo/facts/domain/status_json.py), for
every page that shows one: the gateway's `/status` and the shard answer of `query`.
"""

import pytest

from gregoreo.facts.domain.labels import Labels
from gregoreo.facts.domain.status_json import iso_time, series_text


def test_a_time_is_cut_to_its_second_not_rounded() -> None:
    assert iso_time(1_796_997_731_999) == "2026-12-11T14:02:11Z"


@pytest.mark.parametrize("at", [2**62, -(2**62), 253_402_300_800_000, 2**80])
def test_a_time_outside_datetime_s_range_is_its_ms_as_a_string(at: int) -> None:
    # From a broken clock, kept by the log as given: a page still answers,
    # with the value the fact holds, which no ISO parser takes for a date.
    # 253402300800000 is 10000-01-01T00:00:00Z, the first second past year
    # 9999 (ValueError); 2**80 is past the platform's time_t (OverflowError).
    assert iso_time(at) == str(at)


@pytest.mark.parametrize(
    ("labels", "text"),
    [
        ({"__name__": "up"}, "up"),
        ({"__name__": "up", "job": "api", "az": "a"}, 'up{az="a",job="api"}'),
        ({"job": "api"}, '{job="api"}'),
        ({}, "{}"),
        ({"__name__": "m", "v": 'a"b\\c\nd'}, 'm{v="a\\"b\\\\c\\nd"}'),
    ],
)
def test_a_series_is_written_as_prometheus_writes_it(labels: dict[str, str], text: str) -> None:
    assert series_text(Labels.of(labels)) == text
