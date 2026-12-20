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
from pathlib import Path
from typing import Any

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
    "of which merged | latency p50 | latency p99 | utilization | peak 1 s | eval µs/sample |"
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


def test_outcome_counts_add_up() -> None:
    data = rows()
    for r in data:
        assert r["detected"] + r["missed"] == r["anomalies"], r
        assert r["missed"] == r["unseen"] + r["merged"], r
    assert any(r["missed"] for r in data if r["model"] == "poll")


def test_data_delay_is_the_wait_for_the_next_tick() -> None:
    """Push decides on the sample itself; poll on the first tick at or after
    the anomaly's start. The median and p99 come from the anomalies' starts
    alone (p99 by linear interpolation between closest ranks, the
    "inclusive" quantiles). Five minutes of data give the 60 s poll five
    ticks to detect with."""
    for scenario in ("steady", "storm"):
        workload = Workload.generate(scenario, n=20, duration=300, seed=7)
        push = row(run_push(workload, "memory", k=2), 0)
        assert (push["data_delay_p50_s"], push["data_delay_p99_s"]) == (0, 0)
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
            p99 = statistics.quantiles(waits, n=100, method="inclusive")[98]
            assert r["data_delay_p99_s"] == pytest.approx(p99), (scenario, result.interval)
            assert delay <= r["data_delay_p99_s"] < result.interval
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
        assert (r["data_delay_p99_s"] is None) == (r["detected"] == 0), r
    assert any(r["detected"] for r in polls)
    for r in pushes:
        assert all(r[column] is not None for column in POLL_COST), r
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
    poll.update(anomalies=4, missed=3, unseen=2, merged=1)
    [push] = [r for r in data if (r["scenario"], r["model"]) == ("steady", "push")]
    push.update(latency_p50_ms=1.5, latency_p99_ms=250.0)

    cells_of = table(summary(tmp_path, data))
    [poll_cells] = [c for c in cells_of if c[0] == "steady" and c[5] == "60 s"]
    [push_cells] = [c for c in cells_of if c[0] == "steady" and c[4] == "push"]
    assert poll_cells[7:12] == ["4", "3 (75%)", "1", "–", "–"]
    # The 15 s poll detected anomalies, and still shows no latency.
    [detecting] = [r for r in data if (r["scenario"], r["interval"]) == ("steady", 15)]
    assert detecting["detected"]
    [cells] = [c for c in cells_of if c[0] == "steady" and c[5] == "15 s"]
    assert cells[10:12] == ["–", "–"]
    assert push_cells[10:12] == ["1.5 ms", "250 ms"]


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


def test_a_run_writes_poll_rows_without_cost(tmp_path: Path) -> None:
    """results.csv and timeline.csv as `python -m bench run` writes them:
    poll's rows carry outcomes, delay and the shared write time, no cost."""
    preset = Preset(
        name="tiny",
        seed=7,
        ks=(1,),
        intervals=(15,),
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
    assert sorted(r["model"] for r in results) == ["poll", "push"]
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
    assert len(polls) == len(pushes) == 120
    for t in polls:
        assert t["utilization"] == "", t
        assert float(t["write_ms"]) > 0, t
    for t in pushes:
        # Push's second is its writes, checks included: write_ms in seconds.
        assert float(t["utilization"]) == pytest.approx(float(t["write_ms"]) / 1000, abs=1e-5)


def test_the_latency_chart_shows_polls_data_time_delay() -> None:
    """Poll has no latency in its row; the chart compares push's latency
    with poll's data-time delay, the wait for the tick that fired."""
    workload = Workload.generate("steady", n=20, duration=300, seed=7)
    results = [run_push(workload, "memory", k=2)]
    results += run_poll(workload, "memory", ks=(2,), intervals=(15, 60))
    data = [row(result, 0) for result in results]
    for r in data:
        if r["model"] == "poll":  # whatever a row holds, the chart reads no poll latency
            r.update(latency_p50_ms=None, latency_p99_ms=None, latency_max_ms=None)
    [slowest] = [r for r in data if r["interval"] == 60]

    drawn = chart_latency(data, META, BLOG)

    assert drawn is not None
    figure, title = drawn
    plt.close(figure)
    assert f"polling every 60 s fires {slowest['data_delay_p50_s']:.3g} s after it" in title
