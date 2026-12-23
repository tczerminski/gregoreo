"""The series cache against the oracle, after every step of a random history on a
real disk store: samples, rolls, compaction, retention, drops and re-adds,
restarts of the writer, and torn tails (a crash's, which the next start cuts).
A history draws its retention: by age only, or with a disk limit that deletes
segments while they are still the hot tail's; and the live cache may be polled
inside the writer, between a roll's RetentionForced and its delete.

After every step, polled once, three readers must agree with a fresh read
(`series_window` over `open_series_log`, a local start per chart):

- the long-lived cache, followed since the first step (live; a `sleep` lets
  the writer go on for many segments unpolled, so it folds again);
- a cache folded from the files now (restart): live equals restart;
- a long-lived cache whose budget holds nothing (eviction changes no answer);
- one whose budget holds a series but not a segment (.seg read in part).

Each for exact labels, a check's group selections, and at LSNs the history
passed (a series dropped and written again is named by its LSN), over
windows the rules draw, inverted ones too.
"""

import shutil
import tempfile
from collections.abc import Collection, Iterator, Mapping
from pathlib import Path
from typing import override

from hypothesis import HealthCheck, event, settings
from hypothesis import strategies as st
from hypothesis.stateful import RuleBasedStateMachine, invariant, precondition

from gregoreo.facts.domain import Labels
from gregoreo.facts.infrastructure.disk_medium import DiskMedium
from gregoreo.facts.infrastructure.segments import base_of
from gregoreo.ingest.application import TimeSeriesStore
from gregoreo.ingest.application.config import Retention
from gregoreo.query import open_series_log
from gregoreo.query.application.chart import Selector, series_window
from gregoreo.query.application.series_cache import SeriesCache
from gregoreo.query.application.series_feed import Change, Columns, Reset
from gregoreo.query.infrastructure.series_follower import LogFollower
from tests.drawn_types import initialize, rule
from tests.hypothesis_profiles import examples
from tests.stores import after_each_roll, compact_inline, log_of, open_disk_store, writer_of
from tests.test_retention import Clock

SIZE = 200
TTL = 2_000
HOSTS = "abc"
CPU = {"__name__": "cpu"}


def _labels(host: str) -> Labels:
    return Labels.of({**CPU, "host": host})


SELECTORS = [Selector(_labels(h)) for h in HOSTS] + [
    Selector(Labels.of(CPU), Labels.of({"host": "a"})),
    Selector(Labels.of(CPU), Labels.of({})),
]


class Feed(LogFollower):
    """The follower, noting what a cache was told and what it asked for: how many
    resets it gave, and the `.seg`s it was asked to read in part."""

    def __init__(self, medium: DiskMedium) -> None:
        super().__init__(medium)
        self.resets = 0
        self.in_part: set[int] = set()

    @override
    def poll(self) -> Iterator[Change]:
        for change in super().poll():
            self.resets += isinstance(change, Reset)
            yield change

    @override
    def columns(
        self, start: int, series_ids: Collection[int] | None = None
    ) -> Mapping[int, Columns]:
        if series_ids is not None:
            self.in_part.add(start)
        return super().columns(start, series_ids)


class Cached:
    """A cache over its own read-only medium."""

    def __init__(self, data: Path, cache_bytes: int) -> None:
        self.medium = DiskMedium(data, base_of, read_only=True)
        self.feed = Feed(self.medium)
        self.cache = SeriesCache(self.feed, cache_bytes=cache_bytes)

    def close(self) -> None:
        self.medium.close()


class SeriesCacheMachine(RuleBasedStateMachine):
    @initialize(
        disk_limit=st.sampled_from([None, 600, 1]),
        poll_in_retention=st.booleans(),
        mid=st.integers(350, 2_000),
    )
    def start(self, disk_limit: int | None, *, poll_in_retention: bool, mid: int) -> None:
        self.retention = Retention(ttl_ms=TTL, max_disk_bytes=disk_limit)
        self.poll_in_retention = poll_in_retention
        self.root = Path(tempfile.mkdtemp(prefix="series-cache-"))
        self.data = self.root / "data"
        self.data.mkdir()
        self.clock = Clock(1_000)
        self.store: TimeSeriesStore | None = None
        self.lsns: list[int] = [0]
        # LSNs at which a series lived only briefly (defined, then dropped
        # right away): asked for at every step after, as its segment rolls,
        # leaves the hot tail and is deleted, and the catalog forgets it.
        self.brief: list[int] = []
        self.windows: list[tuple[int, int]] = [(0, 10**6)]
        self.live = Cached(self.data, 256 << 20)
        self.tiny = Cached(self.data, 0)
        # From one series' entry (about 320 bytes here) to a few, below most
        # segments' bytes (about 440 and up, as the snapshot grows): .seg
        # segments read in part, several kept at once, and met by
        # compaction, retention and refolds.
        self.mid = Cached(self.data, mid)
        self._open()

    @override
    def teardown(self) -> None:
        if getattr(self, "root", None) is None:
            return
        if self.store is not None:
            self.store.close()
        self.live.close()
        self.tiny.close()
        self.mid.close()
        shutil.rmtree(self.root)

    def _open(self) -> TimeSeriesStore:
        if self.store is None:
            self.store = open_disk_store(
                self.data,
                [],
                None,
                self.clock,
                segment_size=SIZE,
                retention=self.retention,
            )
            if self.poll_in_retention:
                # Inside the writer: its roll is written, its retention not yet.
                after_each_roll(writer_of(self.store), self.live.cache.poll)
        return self.store

    @rule(
        hosts=st.lists(st.sampled_from(HOSTS), min_size=1, max_size=3, unique=True),
        step=st.integers(1, 400),
        scrapes=st.integers(1, 6),
    )
    def write(self, hosts: list[str], step: int, scrapes: int) -> None:
        store = self._open()
        for _ in range(scrapes):
            self.clock.now += step
            t = self.clock.now
            store.append_batch(
                [(dict(_labels(h).pairs), t, t / 7 + i) for i, h in enumerate(hosts)]
            )
        self.lsns.append(log_of(store).segments()[-1].end)

    @rule(steps=st.integers(5, 30), host=st.sampled_from(HOSTS))
    def sleep(self, steps: int, host: str) -> None:
        # Many scrapes while the live cache doesn't poll: the segment it
        # followed may be gone by the next poll, which folds again.
        store = self._open()
        for _ in range(steps):
            self.clock.now += 97
            store.append_batch([(dict(_labels(host).pairs), self.clock.now, 1.0)])
        self.lsns.append(log_of(store).segments()[-1].end)

    @rule(host=st.sampled_from(HOSTS))
    def live_briefly(self, host: str) -> None:
        store = self._open()
        self.clock.now += 1
        store.append_batch([(dict(_labels(host).pairs), self.clock.now, 2.0)])
        self.brief.append(log_of(store).segments()[-1].end)
        store.drop_series({"host": host}, "machine")
        self.lsns.append(log_of(store).segments()[-1].end)

    @rule(all_of_them=st.booleans())
    def compact(self, *, all_of_them: bool) -> None:
        store = self._open()
        while compact_inline(store) is not None and all_of_them:
            pass

    @rule(host=st.sampled_from(HOSTS))
    def drop(self, host: str) -> None:
        store = self._open()
        store.drop_series({"host": host}, "machine")
        self.lsns.append(log_of(store).segments()[-1].end)

    @precondition(lambda self: self.store is not None)
    @rule()
    def restart(self) -> None:
        assert self.store is not None  # the precondition
        self.store.close()
        self.store = None
        self._open()

    @precondition(lambda self: self.store is not None)
    @rule(garbage=st.binary(min_size=1, max_size=20), catalog=st.booleans())
    def crash_with_a_torn_tail(self, garbage: bytes, *, catalog: bool) -> None:
        # The writer stops mid-append: bytes of a record that never completed.
        # The next rule that writes restarts it, and its start cuts them.
        assert self.store is not None  # the precondition
        log = writer_of(self.store)
        name = (
            next(n for n in sorted(self.data.iterdir()) if n.name.endswith(".catalog")).name
            if catalog
            else log.segments()[-1].name
        )
        self.store.close()
        self.store = None
        with open(self.data / name, "ab") as tail:
            tail.write(b"\x00" + garbage)

    @rule(start=st.integers(-100, 40_000), width=st.integers(-3_000, 6_000), at=st.integers(0, 3))
    def window(self, start: int, width: int, at: int) -> None:
        # Around now too, where the hot tail is.
        if at == 0:
            start = self.clock.now - width
        self.windows = [(start, start + width), (0, 10**6)]

    @invariant()
    def the_cache_answers_as_a_fresh_read(self) -> None:
        resets = self.live.feed.resets
        self.live.cache.poll()
        event(f"live folded again: {self.live.feed.resets > resets}")
        self.tiny.cache.poll()
        self.mid.cache.poll()
        assert self.live.cache.problem is None
        assert self.tiny.cache.cold_bytes == 0
        restarted = Cached(self.data, 256 << 20)
        try:
            restarted.cache.poll()
            with open_series_log(self.data) as log:
                # The newest LSNs too: a series defined and dropped in the
                # segments just rolled or retained is asked for there.
                as_of = [None, self.lsns[len(self.lsns) // 2], *self.lsns[-3:], *self.brief[-2:]]
                # Window by window, each for every selector: one series after
                # another in the same segments, as charts of a group come.
                for start, end in self.windows:
                    for selector in SELECTORS:
                        for lsn in as_of:
                            oracle = series_window(log, selector, start, end, as_of_lsn=lsn)
                            for cache in (
                                self.live.cache,
                                restarted.cache,
                                self.tiny.cache,
                                self.mid.cache,
                            ):
                                got = series_window(cache, selector, start, end, as_of_lsn=lsn)
                                assert got == oracle, (selector, start, end, lsn)
            # The mid cache ends on the drawn window's first series, so the
            # next step (a compaction, a retention, a refold) meets the
            # segments it holds in part, the next read asking for others.
            series_window(self.mid.cache, SELECTORS[0], *self.windows[0])
            # Held, as far as the outside tells: bytes held, and a retained .seg
            # that was read in part.
            retained = self.mid.cache.layout().entries
            in_part = any(s in self.mid.feed.in_part and not col for s, col in retained)
            event(f"part-read .seg held: {in_part and self.mid.cache.cold_bytes > 0}")
            layout = self.live.cache.layout()
            assert restarted.cache.layout() == layout
            # What the history reached, for --hypothesis-show-statistics.
            event(f"segments deleted: {bool(layout.entries) and layout.entries[0][0] > 0}")
            event(f"compacted: {any(c for _, c in layout.entries)}")
        finally:
            restarted.close()


class SecondShare(SeriesCacheMachine):
    """The same machine; its own name gives its run other histories."""


class ThirdShare(SeriesCacheMachine):
    """The same machine, a third time."""


# 25 in the fast gate, where a unit test guards each race found at more
# examples; the deep run (tests/hypothesis_profiles.py) runs 300 or more.
# In three runs, which the gates' workers share: in one, this was the longest
# test of the gate but one (32 s of 115). A run's first example is always the
# simplest history, which does nothing, so each run has one example more than
# its third, 27 in all. The cost: a run varies only the histories it has drawn
# itself, and derandomized (CI) the three draw from seeds of their own, not
# the one run's.
SHARES = (SeriesCacheMachine, SecondShare, ThirdShare)
for machine in SHARES:
    machine.TestCase.settings = settings(
        max_examples=examples(25) // len(SHARES) + 1,
        stateful_step_count=40,
        deadline=None,
        suppress_health_check=[HealthCheck.too_slow, HealthCheck.data_too_large],
    )
test_the_series_cache_is_the_oracle_at_every_step = SeriesCacheMachine.TestCase
test_the_series_cache_is_the_oracle_at_every_step_second_share = SecondShare.TestCase
test_the_series_cache_is_the_oracle_at_every_step_third_share = ThirdShare.TestCase
