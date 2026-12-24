"""One stream over simulated days: what a client reports by id while the log rolls,
is compacted, forgets what is past its TTL, and drops a series that fell silent.

The client is told nothing of any of it, but for code 14 when it uses the id of the
dropped series; it then sends the labels again and is given another id. The source
of truth is what the client sent, never what a store says of itself.
"""

from collections.abc import Iterator
from pathlib import Path

import pytest

from gregoreo.facts.domain import SampleAppended, SeriesDefined, SeriesDropped, SeriesId
from gregoreo.facts.infrastructure.medium import MemoryMedium
from gregoreo.ingest.application.config import Retention
from tests.medium_tools import segment_start, segments
from tests.port_client import Reporter, socket_directory
from tests.port_serving import Loop
from tests.stores import compact_inline, events_from, log_of, open_test_store
from tests.test_retention import Clock

MINUTE = 60_000
HOUR = 60 * MINUTE
START = 1_796_990_400_000
TTL = 3 * HOUR
# Of each cycle, the host that comes and goes is scraped for its first two hours. Then
# it is silent for longer than the TTL and the roll that acts on it.
CYCLE, SCRAPED = 8, 2
STEADY = ("a", "b", "c", "d")


@pytest.fixture
def path() -> Iterator[Path]:
    with socket_directory() as directory:
        yield directory / "port"


def _labels(host: str) -> dict[str, str]:
    return {"__name__": "cpu", "host": host}


def _lapse(path: Path, hours: int, every: int) -> None:
    clock, medium = Clock(START), MemoryMedium()
    store = open_test_store(medium, clock=clock, retention=Retention(TTL), segment_size=4 * 1024)
    sent: list[tuple[str, int, float]] = []
    compactions = 0
    quiet_ids: list[SeriesId] = []
    dropped: set[SeriesId] = set()
    with store, Loop(store, path) as loop:
        reporter = Reporter(loop.client())
        for minute in range(0, hours * 60, every):
            time = clock.now = START + minute * MINUTE
            hosts = [*STEADY, *(["quiet"] if minute // 60 % CYCLE < SCRAPED else [])]
            samples = [(host, float(minute + n)) for n, host in enumerate(hosts)]
            assert reporter.report(time, [(_labels(h), value) for h, value in samples]) == []
            sent += [(host, time, value) for host, value in samples]
            [quiet] = [
                SeriesId(series_id)
                for labels, (series_id, _) in reporter.series.items()
                if dict(labels)["host"] == "quiet"
            ]
            if quiet not in quiet_ids:
                quiet_ids.append(quiet)
            while compact_inline(store) is not None:
                compactions += 1
            if minute % 60 == 0:
                # Read as it goes: retention deletes the drops too, in the end.
                dropped |= {
                    series_id
                    for entry in events_from(log_of(store))
                    if isinstance(entry.event, SeriesDropped)
                    for series_id in entry.event.series_ids
                }
                kept = [s for s in sent if s[1] >= time - TTL]
                found = [
                    (dict(labels.pairs)["host"], sample.timestamp, sample.value)
                    for _, labels, sample in store.read_series({}, time - TTL, time + 1)
                ]
                # What was dropped with its series is past the TTL, so nothing is missing.
                assert sorted(found) == sorted(kept), f"hour {minute // 60}"
        assert len(loop.listener.accepted) == 1, "more than one stream"
        returns = (hours - 1) // CYCLE
        assert returns > 0
        assert reporter.dropped == returns
        events = [entry.event for entry in events_from(log_of(store))]
    # The log's own words: a drop each time it fell silent, and an id for each return.
    defined = {e.series_id: e.labels for e in events if isinstance(e, SeriesDefined)}
    assert len(quiet_ids) == returns + 1
    assert dropped - set(quiet_ids[-1:]) == set(quiet_ids[:-1])
    assert dict(defined[quiet_ids[-1]].pairs) == _labels("quiet")
    written = [e for e in events if isinstance(e, SampleAppended)]
    times = [e.sample.timestamp for e in written]
    assert times == sorted(times)
    # It did meet what it is for.
    assert compactions > hours // 2
    assert segment_start(segments(medium)[0]) > 0, "retention deleted nothing"
    assert any(name.endswith(".col") for name in segments(medium))


def test_one_stream_over_rolls_compaction_retention_and_a_drop(path: Path) -> None:
    _lapse(path, hours=10, every=2)


@pytest.mark.timelapse
def test_one_stream_over_two_weeks(path: Path) -> None:
    _lapse(path, hours=14 * 24, every=1)
