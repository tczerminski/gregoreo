"""The push-versus-poll report keeps only what poll stands for.

The in-process poll is a model of *when* a poller looks, not of what it
costs (the real poller's cost is the stack benchmark's). So a poll row
reports outcome counts and data-time delay; push's cost columns stay, and
poll's evaluation cost, utilization, query time, processing time and
latency are not reported (its latency is its data-time delay plus its tick
time: a cost by another name).
"""

import csv
import statistics
from collections.abc import Sequence
from pathlib import Path
from typing import Any, cast

import matplotlib.pyplot as plt
import pytest

from bench.charts import BLOG, chart_latency
from bench.presets import Preset
from bench.run import COLUMNS, attach_eval_cost, row, run
from bench.runner import run_poll, run_push
from bench.summary import write_summary
from bench.workload import Workload

POLL_COST = (
    "utilization",
    "peak_utilization_1s",
    "eval_us_per_sample",
    "latency_p50_ms",
    "latency_p99_ms",
    "latency_max_ms",
    "processing_p50_ms",
    "processing_p99_ms",
)
OUTCOMES = ("ticks", "anomalies", "detected", "missed", "unseen", "merged")
KEY_TABLE_HEADER = (
    "| scenario | mode | N | K | model | interval | ticks | anomalies | missed | "
    "of which merged | delay p50 | latency p50 | latency p99 | utilization | peak 1 s | eval µs/sample |"
)


def rows() -> list[dict[str, Any]]:
    """Push and two polls over a steady and a spike workload; the 60 s poll
    ticks only twice, so the short-run caveat is written."""
    out = []
    for scenario in ("steady", "spike"):
        workload = Workload.generate(scenario, n=20, duration=120, seed=7)
        results = [run_push(workload, "memory", k=2)]
        results += run_poll(workload, "memory", ks=(2,), intervals=(15, 60))
        out += [row(result, 0) for result in results]
    attach_eval_cost(out)
    return out


META = {
    "commit": "0000000",
    "sync_method": "fdatasync",
    "python": "3",
    "python_implementation": "CPython",
    "cpu": "cpu",
    "cpu_count": 1,
    "os": "Linux",
    "preset": {
        "name": "test",
        "caps": [],
    },
    "seed": 7,
    "started_utc": "2026-12-20T00:00:00+00:00",
    "runtime_s": 1.0,
    "skipped": [],
}


def summary(tmp_path: Path, data: list[dict[str, Any]]) -> str:
    write_summary(tmp_path, data, META, None, [])
    return (tmp_path / "SUMMARY.md").read_text()


def table(text: str) -> list[list[str]]:
    """The key table's rows, cell by cell."""
    lines = text.splitlines()
    start = lines.index(KEY_TABLE_HEADER)
    out = []
    for line in lines[start + 2 :]:
        if not line.startswith("|"):
            break
        out.append([cell.strip() for cell in line.strip("|").split("|")])
    return out


def test_results_have_no_query_time_column() -> None:
    assert "query_ms" not in COLUMNS
    assert all("query_ms" not in r for r in rows())


def test_results_have_no_evaluation_time_columns() -> None:
    # Push evaluates inside its appends (always 0 apart), and poll's
    # evaluation time is a cost the report does not publish.
    assert not {"eval_ms", "eval_cpu_ms"} & set(COLUMNS)


def test_results_have_no_data_delay_p99_column() -> None:
    # Only the latency chart read it, and that chart draws push alone.
    assert "data_delay_p99_s" not in COLUMNS
    assert all("data_delay_p99_s" not in r for r in rows())


def test_outcome_counts_add_up() -> None:
    data = rows()
    for r in data:
        assert r["detected"] + r["missed"] == r["anomalies"], r
        assert r["missed"] == r["unseen"] + r["merged"], r
    assert any(r["missed"] for r in data if r["model"] == "poll")


def test_data_delay_is_the_wait_for_the_next_tick() -> None:
    """Push decides on the sample itself; poll on the first tick at or after
    the anomaly's start. The median comes from the anomalies' starts alone.
    Five minutes of data give the 60 s poll five ticks to detect with."""
    for scenario in ("steady", "storm"):
        workload = Workload.generate(scenario, n=20, duration=300, seed=7)
        push = row(run_push(workload, "memory", k=2), 0)
        assert push["data_delay_p50_s"] == 0
        delays = {}
        for result in run_poll(workload, "memory", ks=(2,), intervals=(15, 60)):
            waits = [
                -d.anomaly.start % result.interval
                for d in result.detections()
                if d.fired is not None
            ]
            assert len(waits) > 1, (scenario, result.interval)
            r = row(result, 0)
            delay = r["data_delay_p50_s"]
            assert delay == statistics.median(waits), (scenario, result.interval)
            assert 0 <= delay < result.interval
            delays[result.interval] = delay
        assert delays[60] > delays[15], scenario


def test_poll_rows_keep_outcomes_and_delay_and_drop_their_cost() -> None:
    data = rows()
    polls = [r for r in data if r["model"] == "poll"]
    pushes = [r for r in data if r["model"] == "push"]
    assert (len(polls), len(pushes)) == (4, 2)

    for r in polls:
        assert all(r[column] is None for column in POLL_COST), r
        assert all(r[column] is not None for column in OUTCOMES), r
        # The delay of what poll detected; nothing detected, no delay.
        assert (r["data_delay_p50_s"] is None) == (r["detected"] == 0), r
    assert any(r["detected"] for r in polls)
    for r in pushes:
        assert all(r[column] is not None for column in POLL_COST), r
        # Push's checks run inside its writes: its utilization is its write
        # time per second of data time.
        assert r["utilization"] == pytest.approx(r["write_ms"] / 1000 / r["duration_s"]), r
    # The write pass is timed for every row, poll's shared one included.
    assert all(r["write_cpu_ms"] > 0 for r in data)
    # Every row still fits the results.csv header.
    assert all(set(r) == set(COLUMNS) for r in data)


def test_the_key_table_shows_no_cost_for_poll(tmp_path: Path) -> None:
    cells_of = table(summary(tmp_path, rows()))

    polls = [cells for cells in cells_of if cells[4] == "poll"]
    pushes = [cells for cells in cells_of if cells[4] == "push"]
    assert (len(polls), len(pushes)) == (4, 2)
    for cells in polls:
        assert cells[-3:] == ["–", "–", "–"], cells
    for cells in pushes:
        assert "–" not in cells[-3:], cells


def test_the_caveats_describe_neither_polls_cost_nor_a_gone_id_search(tmp_path: Path) -> None:
    text = summary(tmp_path, rows())

    assert "Poll's query" not in text
    assert "max()" not in text
    assert "Their utilization is a fair average" not in text
    assert "its utilization is the shared write time" not in text
    assert "**Short runs have few ticks.**" in text
    # The spike caveat stays, measured on push alone.
    assert "**The spike measures series creation.**" in text


def test_the_key_table_puts_each_number_in_its_column(tmp_path: Path) -> None:
    data = rows()
    [poll] = [r for r in data if (r["scenario"], r["interval"]) == ("steady", 60)]
    poll.update(anomalies=4, missed=3, unseen=2, merged=1, data_delay_p50_s=None)
    [push] = [r for r in data if (r["scenario"], r["model"]) == ("steady", "push")]
    push.update(latency_p50_ms=1.5, latency_p99_ms=250.0)
    [detecting] = [r for r in data if (r["scenario"], r["interval"]) == ("steady", 15)]
    assert detecting["detected"]
    detecting.update(data_delay_p50_s=7.5)

    cells_of = table(summary(tmp_path, data))
    [poll_cells] = [c for c in cells_of if c[0] == "steady" and c[5] == "60 s"]
    [push_cells] = [c for c in cells_of if c[0] == "steady" and c[4] == "push"]
    assert poll_cells[7:13] == ["4", "3 (75%)", "1", "–", "–", "–"]
    # The 15 s poll detected anomalies: it shows its data-time delay, and
    # still no latency.
    [cells] = [c for c in cells_of if c[0] == "steady" and c[5] == "15 s"]
    assert cells[10:13] == ["7.5 s", "–", "–"]
    assert push_cells[10:13] == ["0 s", "1.5 ms", "250 ms"]


def test_the_caveats_say_what_poll_reports_and_where_the_spike_is_measured(
    tmp_path: Path,
) -> None:
    text = summary(tmp_path, rows())

    assert (
        "- **Poll reports no cost.** Poll's write pass has no checks; each poll interval is a "
        "separate evaluator over that same pass, reported by its outcomes and its data-time "
        "delay only: its latency would add its tick time, a cost. Its write time is the "
        "no-check baseline of push's evaluation cost."
    ) in text.splitlines()
    assert "for push. That is a store cost, not a check cost." in text
    assert "poll alike" not in text


def test_the_texts_give_poll_a_data_time_delay_not_a_latency(tmp_path: Path) -> None:
    """Every text about poll names its data-time delay; the short-run caveat
    names the one chart that uses the N with the longest run."""
    data = rows()
    # A group-commit row and a storm row, so their caveats are written.
    data[0].update(mode="wal-batch")
    data[3].update(scenario="storm")
    text = summary(tmp_path, data)

    assert "Poll's latency" not in text
    assert (
        "Poll's data-time delay does not count writing the scrape that made the sample "
        "visible, so next to group commit it is the more flattering of the two."
    ) in text
    assert (
        "Their delay and miss statistics are not a fair average, and the miss chart uses "
        "the N with the longest run instead."
    ) in text
    assert "the storm rows' poll delay depends on it." in text
    assert (
        "Push's latency is data-time delay plus measured processing wall time; poll's rows "
        "give the data-time delay alone."
    ) in text
    assert "Use it for data-time delay and misses;" in text


def test_the_validation_caveat_quotes_no_poll_time(tmp_path: Path) -> None:
    """validate.json keeps poll's tick times and latency differences (the
    virtual clock's check); the published caveat quotes push's alone."""
    validation = {
        "pass": True,
        "config": {"n": 100, "k": 10},
        "tolerance_ms": 20,
        "push": {
            "worst_diff_ms": 15.141,
            "median_diff_ms": 0.812,
            "median_late_wake_ms": 0.511,
            "virtual_processing_median_ms": 0.1,
            "real_processing_median_ms": 0.42,
        },
        "poll": {
            "worst_diff_ms": 14.158,
            "median_diff_ms": 0.913,
            "median_late_wake_ms": 0.617,
            "virtual_processing_median_ms": 0.792,
            "real_processing_median_ms": 5.7816,
        },
    }
    write_summary(tmp_path, rows(), META, validation, [])
    text = (tmp_path / "SUMMARY.md").read_text()

    [caveat] = [line for line in text.splitlines() if "Virtual clock vs real time" in line]
    for poll_number in ("14.158", "7.3x", "0.792", "5.78", "0.913", "0.617"):
        assert poll_number not in caveat
    assert "per tick" not in caveat
    assert "15.141 ms for push" in caveat
    assert "4.2x slower" in caveat


def test_a_run_writes_poll_rows_without_cost(tmp_path: Path) -> None:
    """results.csv and timeline.csv as `python -m bench run` writes them:
    poll's rows carry outcomes, delay and the shared write time, no cost."""
    preset = Preset(
        name="tiny",
        seed=7,
        ks=(1,),
        intervals=(15, 60),
        memory_durations={20: 120},
        wal_durations={},
        wal_ks=(),
        batch_durations={},
        batch_ks=(),
        batch_max_n_bursts=0,
        spike_max_n_memory=20,
        wal_spike_ks=(),
        spike_max_k_large_n=1,
        mixed_ks=(),
        mixed_ns=(),
        noise_repeats=0,
        noise_config=("spike", "memory", 20, 1),
        scenarios=("spike",),
    )
    out = run(preset, tmp_path)

    with open(out / "results.csv") as f:
        reader = csv.DictReader(f)
        assert reader.fieldnames == COLUMNS
        results = list(reader)
    assert sorted(r["model"] for r in results) == ["poll", "poll", "push"]
    for r in results:
        cost = tuple(r[column] for column in POLL_COST)
        assert (cost == ("",) * len(POLL_COST)) == (r["model"] == "poll"), r

    with open(out / "timeline.csv") as f:
        reader = csv.DictReader(f)
        assert reader.fieldnames == [
            "scenario", "mode", "n", "k", "model", "interval", "t", "write_ms", "utilization",
        ]  # fmt: skip
        timeline = list(reader)
    polls = [t for t in timeline if t["model"] == "poll"]
    pushes = [t for t in timeline if t["model"] == "push"]
    assert (len(polls), len(pushes)) == (240, 120)
    by_second: dict[str, set[str]] = {}
    for t in polls:
        assert t["utilization"] == "", t
        assert float(t["write_ms"]) > 0, t
        by_second.setdefault(t["t"], set()).add(t["write_ms"])
    # One shared write pass: every poll interval shows the same second's
    # write time, with no tick time of its own added.
    assert all(len(times) == 1 for times in by_second.values()), by_second
    for t in pushes:
        # Push's second is its writes, checks included: write_ms in seconds.
        assert float(t["utilization"]) == pytest.approx(float(t["write_ms"]) / 1000, abs=1e-5)
    # Push's peak second is its busiest one.
    [push] = [r for r in results if r["model"] == "push"]
    peak = max(float(t["write_ms"]) for t in pushes) / 1000
    assert float(push["peak_utilization_1s"]) == pytest.approx(peak, abs=1e-6)


def test_the_latency_chart_draws_push_alone() -> None:
    """Push's detection latency, median and p99, over N. Poll's data-time
    delay is 0 at a 1 s interval, which a log axis cannot draw, and is
    published in the key table; whatever a poll row holds, the chart reads
    none of it."""
    data = []
    for n in (20, 40):
        workload = Workload.generate("steady", n=n, duration=300, seed=7)
        results = [run_push(workload, "memory", k=2)]
        results += run_poll(workload, "memory", ks=(2,), intervals=(1, 15, 60))
        data += [row(result, 0) for result in results]
    for r in data:
        if r["model"] == "poll":
            r.update(data_delay_p50_s=None, latency_p50_ms=None, latency_p99_ms=None)
    pushes = [r for r in data if r["model"] == "push"]

    drawn = chart_latency(data, META, BLOG)

    assert drawn is not None
    figure, title = drawn
    [ax] = figure.axes
    # get_ydata() is typed as any array-like; these lines were given floats.
    lines = {
        line.get_linestyle(): list(cast("Sequence[float]", line.get_ydata()))
        for line in ax.get_lines()
    }
    texts = " ".join(" ".join(t.get_text().split()) for t in figure.texts)
    ylabel = ax.get_ylabel()
    plt.close(figure)
    assert len(lines) == 2
    assert lines == {
        "-": [r["latency_p50_ms"] for r in pushes],
        "--": [r["latency_p99_ms"] for r in pushes],
    }
    assert ylabel == "push detection latency (log scale)"
    assert title.startswith("Push fires ")
    assert title.endswith(" after the anomalous sample is written at the median, with 40 series")
    assert "poll" not in title
    assert (
        "Push detection latency (data-time delay + processing), median and p99 over the "
        "detected anomalies; steady scenario, K=2 check, memory mode. Poll's data-time delay "
        "is in the key table."
    ) in texts
