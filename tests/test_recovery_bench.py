"""bench/recovery.py: what a start costs, by the number of closed segments.

The arithmetic and the parsing here; the end-to-end run at a tiny size
(segments of a few KiB), so the suite builds a data directory and times
a start in a child in about a second.
"""

import json
import os
from pathlib import Path

import pytest

from bench import recovery


def test_maxrss_is_bytes_on_macos_and_kib_on_linux() -> None:
    # getrusage's ru_maxrss: bytes on Darwin, KiB on Linux (getrusage(2)).
    assert recovery.rss_mib(3 << 20, "darwin") == 3.0
    assert recovery.rss_mib(3 << 10, "linux") == 3.0


def test_closed_segments_are_every_segment_but_the_active_one() -> None:
    names = ["0000000000000000.seg", "0000000000001000.seg", "0000000000002000.col", "x.tmp"]
    assert recovery.closed_segments(names) == 2
    assert recovery.closed_segments([]) == 0
    assert recovery.closed_segments(["0000000000000000.seg"]) == 0


def test_summary_is_the_median_and_the_spread_of_each_measure() -> None:
    runs = [
        {"start_s": 0.3, "rss_mib": 40.0},
        {"start_s": 0.1, "rss_mib": 42.0},
        {"start_s": 0.2, "rss_mib": 41.0},
    ]
    assert recovery.summary(runs, ("start_s", "rss_mib")) == {
        "start_s": 0.2,
        "start_s_spread": [0.1, 0.3],
        "rss_mib": 41.0,
        "rss_mib_spread": [40.0, 42.0],
    }


def test_an_even_number_of_runs_takes_the_mean_of_the_middle_two() -> None:
    # statistics.median: with --repeat even, the two middle values averaged,
    # not the upper one (sorted(v)[len(v) // 2] would give 30).
    runs = [{"read_bytes": v} for v in (40, 10, 30, 20)]
    assert recovery.summary(runs, ("read_bytes",)) == {
        "read_bytes": 25.0,
        "read_bytes_spread": [10, 40],
    }


def test_a_child_without_its_scrape_is_refused() -> None:
    with pytest.raises(SystemExit, match="--at"):
        recovery.main(["--child", "somewhere"])


def test_counting_ops_counts_the_bytes_and_the_files_a_start_reads(tmp_path: Path) -> None:
    path = tmp_path / "f"
    path.write_bytes(b"x" * 100)
    ops = recovery.CountingOps()
    fd = ops.open(path, os.O_RDONLY)
    try:
        assert ops.pread(fd, 60, 0) == b"x" * 60
        assert ops.pread(fd, 60, 60) == b"x" * 40  # what came back, not what was asked
    finally:
        os.close(fd)
    assert (ops.read_bytes, ops.preads, ops.opens) == (100, 2, 1)


def test_the_scrapes_are_deterministic_and_one_time_per_batch() -> None:
    first = recovery.scrape(0, 3)
    assert first == recovery.scrape(0, 3)
    assert [labels["host"] for labels, _, _ in first] == ["h0", "h1", "h2"]
    assert {t for _, t, _ in recovery.scrape(2, 3)} == {recovery.EPOCH + 2 * recovery.SCRAPE}


@pytest.mark.parametrize("argv", [["--closed", "0", "--series", "1"], ["--repeat", "0"]])
def test_arguments_below_one_are_refused(argv: list[str]) -> None:
    with pytest.raises(SystemExit):
        recovery.parse(argv)


def test_one_run_prints_one_json_line_of_closed_series_start_and_rss(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    line = recovery.run(closed=2, series=3, repeat=2, segment_size=4096, scratch=tmp_path)
    printed = json.loads(capsys.readouterr().out)
    assert printed == line
    assert (line["closed"], line["series"]) == (2, 3)
    for key in ("start_s", "first_write_s", "rss_mib", "read_bytes", "preads", "opens"):
        assert len(line[f"{key}_spread"]) == 2
        assert line[key] > 0
    assert len(line["runs"]) == 2
    # Which gregoreo the child imported: the "before" run must name master's.
    assert line["gregoreo"].endswith(os.path.join("gregoreo", "__init__.py"))
    # The start read at least the active segment, and the write was acked.
    assert all(r["written"] == 3 for r in line["runs"])
    assert not list(tmp_path.iterdir())  # the data directory is gone
