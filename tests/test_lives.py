"""`Lives` on its own, and what a store keeps of it: what no answer of a store shows."""

import gc
import tracemalloc
from pathlib import Path

from gregoreo.facts.domain import CheckDefined, Labels, Recorded, SeriesDefined, SeriesId
from gregoreo.facts.domain.checks.definition import check_of
from gregoreo.ingest.application.lives import Lives
from gregoreo.ingest.domain.registry import SeriesRegistry
from tests.check_facts import AT, HOT_60, HOT_60_IDENTITY
from tests.shard_starts import TEMP, TEMP_A, TEMP_B, Shard
from tests.traced_memory import tracing

A, B = SeriesId(1), SeriesId(2)


def test_a_dropped_series_leaves_nothing_behind() -> None:
    """No sample of it can come, so nobody would see that it is still there. But a shard whose
    series come and go would hold each one that ever was."""
    registry = SeriesRegistry()
    registry.apply(SeriesDefined(A, Labels.of(TEMP_A)), 1)
    registry.apply(SeriesDefined(B, Labels.of(TEMP_B)), 2)
    lives = Lives(check_of, registry, {})
    lives.begin(Recorded(3, CheckDefined.of(HOT_60, AT)))
    assert {one: [*checks] for one, checks in lives.followers.items()} == {
        A: [HOT_60_IDENTITY],
        B: [HOT_60_IDENTITY],
    }
    lives.forget([A])
    assert {one: [*checks] for one, checks in lives.followers.items()} == {B: [HOT_60_IDENTITY]}


def test_a_store_whose_series_come_and_go_holds_none_that_went(tmp_path: Path) -> None:
    """The same from outside: a second thousand of series, defined and dropped, leaves less
    than 300 bytes for each: 170 as measured, and 450 if a check still followed them."""
    with Shard(tmp_path) as shard, tracing():
        shard.start({"hot": HOT_60})
        held = []
        for round_ in (1, 2):
            hosts = [f"{round_}-{n}" for n in range(1_000)]
            shard.store.append_batch([({**TEMP, "host": host}, 1_000, 1.0) for host in hosts])
            shard.store.drop_series(TEMP, "gone")
            gc.collect()
            held.append(tracemalloc.get_traced_memory()[0])
        assert held[1] - held[0] < 300 * 1_000
