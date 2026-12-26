"""bench/ingest_profile.py: where ingest's CPU goes on a remote write, and what the
same samples cost through the ingest port.

The port's figures are counts, so they are pinned exactly. The expected ones are worked
out here from the layouts of the page (gregoreo/facts/docs/port.md), never from what
gregoreo sends.
"""

import cProfile
import json
import shutil
from collections import Counter
from collections.abc import Iterator, Sequence
from pathlib import Path
from typing import Any

import pytest

from bench import ingest_profile
from gregoreo.facts.domain import DomainEvent, SampleAppended
from gregoreo.facts.domain.checks import Check
from gregoreo.facts.infrastructure import event_log
from gregoreo.facts.infrastructure.disk_medium import DiskMedium
from gregoreo.facts.infrastructure.segments import base_of
from gregoreo.ingest import open_store
from gregoreo.ingest.application.store import TimeSeriesStore
from tests.disk_faults import CachingOps
from tests.stores import disk_events, open_test_store


def test_bodies_split_each_scrape_into_requests_of_the_asked_size() -> None:
    # 5 series at 2 per request: requests of 2, 2 and 1, for each of 3 scrapes.
    assert len(ingest_profile.bodies(series=5, scrapes=3, per_request=2)) == 9


def test_each_series_has_four_labels_and_a_name() -> None:
    labels = ingest_profile.series_labels(60)
    assert all(len(pairs) == 4 and pairs[0][0] == "__name__" for pairs in labels)
    assert len(set(labels)) == 60  # every series distinct


def test_every_sample_is_written_and_every_share_is_found(tmp_path: Path) -> None:
    # The clock is past every scrape: none refused as from the future, so
    # append_batch writes them all and its share is a write's, not a refusal's.
    requests = ingest_profile.bodies(series=40, scrapes=2, per_request=20)
    stats, wall, written = ingest_profile.profile(requests, tmp_path)
    assert written == 80
    assert wall > 0
    shares = ingest_profile.shares(stats)
    assert set(shares) == {label for label, _, _ in ingest_profile.SHARES}
    assert all(0 < share <= 1.05 for share in shares.values())
    # The decode contains its parts, so its share is at least theirs.
    assert shares["decode_write_request"] >= shares["protobuf"]
    assert not list(tmp_path.iterdir())  # the data directory is gone


@pytest.fixture
def profilers_off(monkeypatch: pytest.MonkeyPatch) -> Iterator[None]:
    """Whatever a failed profile leaves on is off after the test: a process has one
    profiler at a time, and the other tests here need it."""
    made: list[cProfile.Profile] = []
    real = cProfile.Profile

    def kept() -> cProfile.Profile:
        made.append(real())
        return made[-1]

    monkeypatch.setattr(cProfile, "Profile", kept)
    yield
    for profiler in made:
        profiler.disable()


@pytest.mark.usefixtures("profilers_off")
def test_a_sample_not_written_fails_the_profile(tmp_path: Path) -> None:
    # It would cost less than one that is, and the shares would say so of the write. The
    # first scrape again, after the second: its samples are older than their series' newest.
    first, second = ingest_profile.bodies(series=5, scrapes=2, per_request=5)
    with pytest.raises(RuntimeError, match="not written"):
        ingest_profile.profile([second, first], tmp_path)


@pytest.mark.usefixtures("profilers_off")
def test_a_profile_that_failed_is_in_the_way_of_no_other(tmp_path: Path) -> None:
    # A process has one profiler at a time: left on, it would fail the next profile with
    # an error that says nothing of the sample refused before.
    first, second = ingest_profile.bodies(series=5, scrapes=2, per_request=5)
    with pytest.raises(RuntimeError, match="not written"):
        ingest_profile.profile([second, first], tmp_path)
    _, _, written = ingest_profile.profile([first, second], tmp_path)
    assert written == 10


def test_main_prints_the_table_and_the_shares(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    argv = ["--series", "30", "--scrapes", "2", "--per-request", "10", "--top", "3"]
    shares = ingest_profile.main(argv, tmp_path)
    out = capsys.readouterr().out
    assert "60 samples written" in out
    for label in shares:
        assert label in out


@pytest.mark.parametrize("argv", [["--series", "0"], ["--per-request", "-1"]])
def test_arguments_below_one_are_refused(argv: list[str]) -> None:
    with pytest.raises(SystemExit):
        ingest_profile.parse(argv)


# --- the same samples through the port --------------------------------------------------

OPENING = 8  # MAGIC, VERSION and three zeros, once a stream
HEAD = 8  # of a frame, either way: LENGTH, KIND and three zeros
OWED = HEAD + 8 + 8  # COUNT, OLDEST: the state a new client is told, once a stream
ACKNOWLEDGED = HEAD + 8 + 4 + 4  # UP_TO and two counts; then 8 for each series with labels


def _padded(size: int) -> int:
    return -(-size // 8) * 8


def _frame_by_id(samples: int) -> int:
    """One block: TIME, COUNT, REPLICA, then a value and an id for each sample."""
    return HEAD + _padded(8 + 4 + 4 + samples * (8 + 4))


def _frame_by_labels(series: Sequence[Sequence[tuple[str, str]]]) -> int:
    """For each series its labels, COUNT, and one sample of TIME and VALUE."""
    return HEAD + _padded(
        sum(
            4 + sum(2 + len(name) + 2 + len(value) for name, value in labels) + 4 + 8 + 8
            for labels in series
        )
    )


def _figures(samples: int, frames: int, **counted: int) -> dict[str, Any]:
    """A cell where every frame fits a record of the log: one write and one sync each."""
    figures = {"samples": samples, "frames": frames, "sends": frames}
    figures |= {"wal_writes": frames, "wal_syncs": frames} | counted
    return figures | {
        # As published: rounded to four significant figures.
        f"{way}_per_sample": pytest.approx(figures[way] / samples, rel=0.0005)
        for way in ("bytes_in", "bytes_out")
    }


@pytest.mark.parametrize(
    ("per_frame", "sizes"),
    # 10 series: a frame of each, frames with an odd rest, two whole ones, one with room.
    [(1, [1] * 10), (4, [4, 4, 2]), (3, [3, 3, 3, 1]), (5, [5, 5]), (10, [10]), (99, [10])],
)
def test_the_port_s_figures_are_the_page_s(
    tmp_path: Path, per_frame: int, sizes: list[int]
) -> None:
    labels = iter(ingest_profile.series_labels(10))
    first = [[next(labels) for _ in range(size)] for size in sizes]
    frames = len(sizes)
    assert ingest_profile.through_port(10, 3, per_frame, tmp_path) == {
        "per_frame": per_frame,
        # The first scrape: `ingest` has not said the series' ids yet.
        "by_labels": _figures(
            10,
            frames,
            bytes_in=OPENING + sum(map(_frame_by_labels, first)),
            bytes_out=OWED + frames * ACKNOWLEDGED + 10 * 8,
            # The opening, then a head and the rest of each frame.
            receives=1 + 2 * frames,
        ),
        # The two after it.
        "by_id": _figures(
            20,
            2 * frames,
            bytes_in=2 * sum(map(_frame_by_id, sizes)),
            bytes_out=2 * frames * ACKNOWLEDGED,
            receives=2 * 2 * frames,
        ),
    }
    assert not list(tmp_path.iterdir())  # the data directory is gone


def test_the_port_takes_the_samples_remote_write_does(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    # Or the two could not be compared. Read from each run's log before it is deleted.
    logs: list[list[DomainEvent]] = []
    scratch = tmp_path / "scratch"
    scratch.mkdir()

    def kept(*args: Any, **options: Any) -> TimeSeriesStore:
        store = open_store(*args, **options)
        close = store.close

        def closing() -> None:
            close()
            # A copy: the medium stays open, and locked, until the run is over.
            [wal] = scratch.rglob("wal")
            copy = shutil.copytree(wal.parent, tmp_path / f"copy-{len(logs)}")
            logs.append([entry.event for entry in disk_events(copy)])

        monkeypatch.setattr(store, "close", closing)
        return store

    monkeypatch.setattr("bench.ingest_profile.open_store", kept)
    ingest_profile.profile(ingest_profile.bodies(5, 3, 2), scratch)
    ingest_profile.through_port(5, 3, 2, scratch)
    by_remote_write, by_port = logs
    assert by_port == by_remote_write
    assert sum(isinstance(event, SampleAppended) for event in by_port) == 15


def test_one_scrape_has_nothing_by_id(tmp_path: Path) -> None:
    figures = ingest_profile.through_port(4, 1, 2, tmp_path)
    assert figures["by_labels"]["samples"] == 4
    assert set(figures["by_id"].values()) == {0}


def test_a_frame_larger_than_a_record_of_the_log_has_two_writes(tmp_path: Path) -> None:
    # A sample is 25 bytes in the log and a record holds 64 KiB of them at most: 2,621.
    figures = ingest_profile.through_port(2_622, 2, 2_622, tmp_path)["by_id"]
    assert (figures["samples"], figures["frames"], figures["sends"]) == (2_622, 1, 1)
    assert (figures["wal_writes"], figures["wal_syncs"]) == (2, 2)
    assert figures["bytes_in"] == _frame_by_id(2_622)


def test_the_port_s_figures_are_counted_not_computed(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    # A log whose records hold 40 samples: a frame of 100 is three of them. A script
    # that took a frame for a write and a sync would still say one.
    monkeypatch.setattr(event_log, "MAX_PAYLOAD_SIZE", 40 * 25)
    figures = ingest_profile.through_port(100, 2, 100, tmp_path)["by_id"]
    assert (figures["wal_writes"], figures["wal_syncs"]) == (3, 3)


def test_main_prints_the_port_s_figures_for_each_frame_size_and_no_time(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    argv = ["--series", "30", "--scrapes", "2", "--per-request", "10", "--top", "3"]
    argv += ["--per-frame", "10", "30"]

    def printed() -> str:
        ingest_profile.main(argv, tmp_path)
        _, heading, rows = capsys.readouterr().out.partition("through the port:\n")
        assert heading
        return rows

    rows = printed()
    # The last thing printed, so that it can be cut off and read as JSON.
    assert json.loads(rows) == [
        ingest_profile.through_port(30, 2, per_frame, tmp_path) for per_frame in (10, 30)
    ]
    assert rows == json.dumps(json.loads(rows), indent=2) + "\n"
    assert printed() == rows  # a time would differ


def test_small_frames_and_full_ones_are_compared_unless_told_otherwise() -> None:
    # One size would not show what small frames cost.
    assert ingest_profile.parse([]).per_frame == [100, 2_000]


@pytest.mark.parametrize("sizes", [["0"], ["10", "-1"], []])
def test_frame_sizes_below_one_are_refused(sizes: list[str]) -> None:
    with pytest.raises(SystemExit):
        ingest_profile.parse(["--per-frame", *sizes])


@pytest.mark.parametrize("sizes", [["3000"], ["100", "21844"]])
def test_a_first_frame_too_large_for_the_port_is_refused(
    capsys: pytest.CaptureFixture[str], sizes: list[str]
) -> None:
    # The first scrape goes with labels: 89 bytes for most of these series, so 262,144
    # bytes hold some 2,950 of them, far fewer than the 21,844 samples by id.
    with pytest.raises(SystemExit) as refused:
        ingest_profile.parse(["--per-frame", *sizes])
    assert refused.value.code == 2
    assert "--per-frame" in capsys.readouterr().err.splitlines()[-1]


def test_a_first_frame_that_the_port_can_hold_is_taken() -> None:
    size = 2_900
    labels = ingest_profile.series_labels(20_000)
    frames = [_frame_by_labels(labels[n : n + size]) for n in range(0, len(labels), size)]
    assert max(frames) <= 8 + 262_144
    assert ingest_profile.parse(["--per-frame", str(size)]).per_frame == [size]


# --- a sample beside the definitions ----------------------------------------------------


@pytest.mark.parametrize("checks", [0, 1, 100])
def test_a_sample_costs_what_it_cost_before_definitions(tmp_path: Path, checks: int) -> None:
    # A definition costs its start a write, and a sample nothing: one write and one sync of
    # the log a batch, whatever number of checks was defined. No sample here is of a series
    # a check wants, as nothing is decided then and the audit has nothing to say.
    ops = CachingOps(tmp_path / "data")
    given = [Check(f"c{n:03}", {"job": f"j{n}"}, 1.0) for n in range(checks)]
    with (
        DiskMedium(ops.root, base_of, ops=ops) as medium,
        open_test_store(medium, given, None, lambda: 1_000) as store,
    ):
        assert len(store.snapshot(1 << 40).definitions) == checks
        store.append_batch([({"__name__": "m"}, 1, 0.5)])  # defines the series
        opened = len(ops.calls)
        for t in range(2, 12):
            store.append_batch([({"__name__": "m"}, t, 0.5)])
        calls = ops.calls[opened:]
    assert Counter(calls) == {"fstat_size": 10, "write": 10, "fsync": 10}
