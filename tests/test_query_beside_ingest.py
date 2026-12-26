"""`query` reads beside an `ingest` that appends, rolls, compacts and deletes
segments by retention: no exception, and no wrong state.

One thread drives both sides and interleaves them explicitly: a tick of the
`LiveShard` after every store call, between the steps of a compaction
(begin, each write, commit), and inside the writer between a roll's
RetentionForced and the delete of its segments (the log's `roll` and
`delete_segment`, hooked). No sleep and no thread: each interleaving is
placed, so a failure replays exactly. Options were a writer thread and a reader thread racing
(real, but a failure seen once may never come back) or this, with the
places where the two meet chosen from what each does: the writer's
multi-step changes of files, and the reader's poll between them.

After every complete step, `query` must be what a `query` started now is:
the same shard answer, every reader field clean, and every chart, open
episodes' and closed ones', the chart a fresh read of the files gives
(`open_series_log`, a local start per chart), even once retention deleted
the segments an old episode's chart reads.
"""

from collections.abc import Callable, Iterator
from contextlib import contextmanager
from pathlib import Path

import pytest

from gregoreo.facts.infrastructure import compacted
from gregoreo.ingest.application.config import Retention
from gregoreo.query import open_series_log
from gregoreo.query.application.chart import SeriesAnswer, episode_chart
from gregoreo.query.application.evidence import shard
from gregoreo.query.application.live_shard import LiveShard, ReadShardAnswer
from tests.explain_store import Receipts, hot, shard_config
from tests.readers import open_live_shard
from tests.stores import (
    after_each_roll,
    before_each_delete,
    log_of,
    medium_of,
    open_disk_store,
    read_segment,
    writer_of,
)
from tests.test_live_shard import fresh
from tests.test_retention import Clock

SIZE = 400
"""Bytes per segment: a roll every few batches."""
TTL = 4_000
"""Data time a segment is kept: retention deletes while the test runs."""
TEMP = {"__name__": "temp"}


def _clean(answer: ReadShardAnswer) -> None:
    assert answer["reader"] == {
        "caught_up": True,
        "audit_problem": None,
        "series_problem": None,
        "poller_failure": None,
        "audit_doubt": None,
        "series_doubt": None,
    }


def _same_as_a_query_started_now(live: LiveShard, data: Path) -> int:
    """`live` answers as a fresh `query` over the same files; the charts it
    checked against a fresh read."""
    answer = live.shard()
    _clean(answer)
    assert answer == ReadShardAnswer(**shard(fresh(data).view), reader=answer["reader"])
    charts = 0
    newest = live.newest()
    with open_series_log(data) as log:
        checked = live.check("hot")
        assert checked is not None
        for summary in checked["episodes"]:
            key, opened = summary["group_key"], summary["opened"]["lsn"]
            evidence = live.alert("hot", key, opened)
            assert evidence is not None
            chart = live.chart(evidence)
            fresh_chart = episode_chart(log, evidence, newest, places=live.places(evidence))
            assert chart == SeriesAnswer(**fresh_chart, lsn=chart["lsn"]), summary
            charts += 1
    return charts


class Ingest:
    """A store in `data` with one check, a clock in data time, and `query`
    ticked at every place the test names."""

    def __init__(self, data: Path, live_ticks: Callable[[], None]) -> None:
        self.clock = Clock(1_000)
        self.store = open_disk_store(
            data,
            [hot()],
            Receipts(),
            self.clock,
            segment_size=SIZE,
            retention=Retention(ttl_ms=TTL),
        )
        self.tick = live_ticks
        self.retentions = 0  # retention passes run (one after each roll)

        def rolled() -> None:
            # Inside the writer: the roll is written, the retention's facts
            # and deletes not yet.
            self.tick()
            self.retentions += 1

        after_each_roll(writer_of(self.store), rolled)
        # And between each deletion's RetentionForced and the delete of its segment.
        before_each_delete(writer_of(self.store), self.tick)

    def scrape(self, values: dict[str, float]) -> None:
        self.clock.now += 250
        self.store.append_batch(
            [({**TEMP, "host": h}, self.clock.now, v) for h, v in sorted(values.items())]
        )

    def compact(self, slices: int = 3) -> bool:
        """One compaction, step by step as the serve loop runs it between
        batches, `query` ticked between each step."""
        start = self.store.compactable()
        if start is None:
            return False
        log = writer_of(self.store)
        built = compacted.build(log.log_id, start, read_segment(medium_of(self.store), start))
        assert self.store.compaction_begin(start)
        self.tick()
        n = len(built.records)
        for i in range(slices):
            records = built.records[n * i // slices : n * (i + 1) // slices]
            assert self.store.compaction_write(start, records)
            self.tick()
        assert self.store.compaction_commit(start, built.physical_hash)
        self.tick()
        return True


@contextmanager
def beside(data: Path, writes_per_poll: int) -> Iterator[tuple[Ingest, LiveShard]]:
    data.mkdir()
    with open_live_shard(data, shard_config(hot()), writes_per_poll=writes_per_poll) as live:
        ticks = []

        def tick() -> None:
            # A whole poll, as the poller makes it: ticks while behind.
            while live.tick():
                pass
            ticks.append(1)

        ingest = Ingest(data, tick)
        try:
            yield ingest, live
        finally:
            ingest.store.close()
        assert ticks


# A history that fires, resolves and fires again, on two hosts; long enough
# for rolls, compactions and retention to meet it several times.
def _values(step: int) -> dict[str, float]:
    a = 0.95 if (step // 3) % 2 else 0.1
    b = 0.99 if step % 7 in (2, 3) else 0.2
    return {"a": a, "b": b}


@pytest.mark.parametrize("writes_per_poll", [1, 1000])
def test_query_follows_appends_rolls_compactions_and_retention(
    tmp_path: Path, writes_per_poll: int
) -> None:
    data = tmp_path / "data"
    with beside(data, writes_per_poll) as (ingest, live):
        compactions = 0
        charted = 0
        for step in range(60):
            ingest.scrape(_values(step))
            ingest.tick()
            if step % 5 == 4:
                while ingest.compact():
                    compactions += 1
            charted = max(charted, _same_as_a_query_started_now(live, data))
        segments = log_of(ingest.store).segments()
        # What the history reached: otherwise the test proves less than it says.
        assert ingest.retentions > 0
        assert segments[0].start > 0
        assert compactions > 0
        assert any(s.compacted for s in segments)
        assert charted >= 6


def test_query_started_mid_history_catches_up_beside_ingest(tmp_path: Path) -> None:
    """A `query` that starts while `ingest` has history and goes on writing:
    its first fold, in chunks, interleaved with writes, ends where a fresh
    one does."""
    data = tmp_path / "data"
    with beside(data, 1000) as (ingest, _):
        for step in range(30):
            ingest.scrape(_values(step))
        ingest.compact()
        with open_live_shard(data, shard_config(hot()), writes_per_poll=1) as late:
            for step in range(30, 45):
                late.tick()  # one chunk of its catch-up per write
                ingest.scrape(_values(step))
                ingest.tick()
            while late.tick():
                pass
            _same_as_a_query_started_now(late, data)
