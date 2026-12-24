"""The push-versus-poll report keeps only what poll stands for.

The in-process poll is a model of *when* a poller looks, not of what it
costs (the real poller's cost is the stack benchmark's). So a poll row
reports outcome counts and data-time delay; push's cost columns stay, and
poll's evaluation cost, utilization, query time, processing time and
latency are not reported (its latency is its data-time delay plus its tick
time: a cost by another name).
"""

import copy
import csv
import functools
import json
import re
import statistics
import xml.etree.ElementTree as ET
from pathlib import Path
from typing import Any

import matplotlib.pyplot as plt
import numpy as np
import pytest

from bench.charts import BLOG, chart_latency, render
from bench.presets import FULL, Job, Preset, plan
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
    """`measured()`, a copy of the caller's own, which it may change."""
    return copy.deepcopy(measured())


@functools.cache
def measured() -> list[dict[str, Any]]:
    """Push and two polls over a steady and a spike workload; the 60 s poll
    ticks only twice, so the short-run caveat is written. Run once per
    process: each run takes most of a second, and the tests read what the
    report makes of one, not how two differ."""
    out: list[dict[str, Any]] = []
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


def validation(
    push_worst_ms: float = 15.141, *, push_pass: bool = True, poll_pass: bool = True
) -> dict[str, Any]:
    """validate.json as `bench validate` writes it: a verdict per model, and
    the run's verdict, both models' together."""
    return {
        "pass": push_pass and poll_pass,
        "config": {"n": 100, "k": 10},
        "tolerance_ms": 20,
        "push": {
            "pass": push_pass,
            "worst_diff_ms": push_worst_ms,
            "median_diff_ms": 0.812,
            "median_late_wake_ms": 0.511,
            "virtual_processing_median_ms": 0.1,
            "real_processing_median_ms": 0.42,
        },
        "poll": {
            "pass": poll_pass,
            "worst_diff_ms": 14.158 if poll_pass else 31.26,
            "median_diff_ms": 0.913,
            "median_late_wake_ms": 0.617,
            "virtual_processing_median_ms": 0.792,
            "real_processing_median_ms": 5.7816,
        },
    }


def validation_caveat(tmp_path: Path, report: dict[str, Any]) -> str:
    write_summary(tmp_path, rows(), META, report, [])
    text = (tmp_path / "SUMMARY.md").read_text()
    [caveat] = [line for line in text.splitlines() if "Virtual clock vs real time" in line]
    return caveat


def test_the_validation_caveat_quotes_no_poll_time(tmp_path: Path) -> None:
    """validate.json keeps poll's tick times and latency differences (the
    virtual clock's check); the published caveat quotes push's alone."""
    caveat = validation_caveat(tmp_path, validation())

    for poll_number in ("14.158", "7.3x", "0.792", "5.78", "0.913", "0.617"):
        assert poll_number not in caveat
    assert "per tick" not in caveat
    assert "15.141 ms for push" in caveat
    assert "4.2x slower" in caveat


@pytest.mark.parametrize(
    ("push_worst_ms", "push_pass", "poll_pass", "verdict", "polls_part"),
    [
        (15.141, True, True, "PASS", "poll's stayed within it"),
        # Poll alone exceeded the tolerance: the caveat says so, or its FAIL
        # stands next to a push number within the tolerance, unexplained.
        (15.141, True, False, "FAIL", "poll's exceeded it"),
        (28.472, False, True, "FAIL", "poll's stayed within it"),
        (28.472, False, False, "FAIL", "poll's exceeded it"),
    ],
)
def test_the_validation_caveat_says_which_model_exceeded_the_tolerance(
    tmp_path: Path,
    push_worst_ms: float,
    *,
    push_pass: bool,
    poll_pass: bool,
    verdict: str,
    polls_part: str,
) -> None:
    """The verdict is both models' together; push's difference is quoted,
    poll's is not (a tick time reads as poll's cost), so the caveat says
    whether poll's stayed within the tolerance, without its number."""
    report = validation(push_worst_ms, push_pass=push_pass, poll_pass=poll_pass)

    caveat = validation_caveat(tmp_path, report)

    assert caveat.startswith(
        f"- **Virtual clock vs real time ({verdict}).** `validate` ran N=100, K=10 in real "
        "time: the same anomalies were detected, and the worst per-anomaly latency "
        f"difference was {push_worst_ms} ms for push (tolerance 20 ms; {polls_part}). "
    ), caveat
    assert "31.26" not in caveat
    assert "checked against it too" not in caveat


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
    delay is a data-time quantity, not a wall-clock latency, and is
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
    # get_ydata() is typed as any array-like; these lines were given floats,
    # read back through an array rather than asserted with a cast.
    lines = {
        line.get_linestyle(): [float(v) for v in np.asarray(line.get_ydata())]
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
    # A linear axis from 0 (tests below): no "(log scale)".
    assert ylabel == "push detection latency"
    assert title.startswith("Push fires ")
    assert title.endswith(" after the anomalous sample is written at the median, with 40 series")
    assert "poll" not in title
    assert (
        "Push detection latency (data-time delay + processing), median and p99 over the "
        "detected anomalies; steady scenario, K=2 check, memory mode. Poll's data-time delay "
        "is in the key table."
    ) in texts


# ------------------------------------------------- the latency chart, drawn

# Push at the smallest K, steady, memory mode: (N, median ms, p99 ms). Every
# value lies inside one decade (53 to 85 µs), as a quick run's do. N is 100,
# 1,000 and 100,000: on a log x axis the second gap is twice the first, by
# index the two gaps are equal.
DRAWN = ((100, 0.053, 0.085), (1000, 0.057, 0.080), (100_000, 0.061, 0.074))


def latency_row(
    n: int,
    p50: float | None,
    p99: float | None,
    *,
    scenario: str = "steady",
    mode: str = "memory",
    k: int = 1,
    model: str = "push",
    repeat: int = 0,
) -> dict[str, Any]:
    """A results.csv row as `bench charts` loads it, its numbers parsed."""
    r: dict[str, Any] = dict.fromkeys(COLUMNS)
    r.update(
        scenario=scenario, mode=mode, n=n, k=k, model=model, repeat=repeat,
        interval=0 if model == "push" else 15, ticks=4, duration_s=60, anomalies=4,
        detected=4, missed=0, unseen=0, merged=0, data_delay_p50_s=0,
        latency_p50_ms=p50, latency_p99_ms=p99,
    )  # fmt: skip
    return r


def test_the_latency_chart_selects_push_steady_memory_at_the_smallest_k() -> None:
    """Rows of every other kind sit beside the drawn ones, N descending, each
    with latencies a wrong selection would draw: a larger K, group commit,
    the spike, poll, and a repeat of the noise run."""
    data = [latency_row(n, p50, p99) for n, p50, p99 in reversed(DRAWN)]
    for n, _, _ in DRAWN:
        data += [
            latency_row(n, 0.2, 0.3, k=10),
            latency_row(n, 14.0, 15.0, mode="wal-batch"),
            latency_row(n, 0.5, 0.9, scenario="spike"),
            latency_row(n, None, None, model="poll"),
        ]
    data.append(latency_row(100, 9.9, 9.9, repeat=1))

    drawn = chart_latency(data, META, BLOG)

    assert drawn is not None
    figure, title = drawn
    [ax] = figure.axes
    lines = {
        line.get_linestyle(): (
            [float(v) for v in np.asarray(line.get_xdata())],
            [float(v) for v in np.asarray(line.get_ydata())],
        )
        for line in ax.get_lines()
    }
    texts = " ".join(" ".join(t.get_text().split()) for t in figure.texts)
    plt.close(figure)
    assert lines == {
        "-": ([100, 1000, 100_000], [0.053, 0.057, 0.061]),
        "--": ([100, 1000, 100_000], [0.085, 0.080, 0.074]),
    }
    # The median at the largest N, 0.061 ms, in µs; N with its separator.
    assert title == (
        "Push fires 61 µs after the anomalous sample is written at the median, with 100,000 series"
    )
    assert "steady scenario, K=1 check, memory mode." in texts


def test_the_latency_chart_needs_push_steady_memory_rows() -> None:
    data = [
        latency_row(100, 0.5, 0.9, scenario="spike"),
        latency_row(100, 14.0, 15.0, mode="wal-batch"),
        latency_row(100, None, None, model="poll"),
    ]

    assert chart_latency(data, META, BLOG) is None


SVG = "{http://www.w3.org/2000/svg}"
TIME = re.compile(r"(\d+(?:\.\d+)?) (µs|ms|s)")
MS_PER = {"µs": 0.001, "ms": 1.0, "s": 1000.0}


def _numbers(d: str) -> list[float]:
    return [float(v) for v in re.findall(r"-?\d+(?:\.\d+)?", d)]


def _rendered(tmp_path: Path) -> Path:
    """results.csv and meta.json of a run holding the DRAWN rows alone,
    rendered by `bench charts`."""
    with open(tmp_path / "results.csv", "w", newline="") as f:
        writer = csv.DictWriter(f, COLUMNS)
        writer.writeheader()
        for n, p50, p99 in DRAWN:
            writer.writerow(
                {c: "" if v is None else v for c, v in latency_row(n, p50, p99).items()}
            )
    (tmp_path / "meta.json").write_text(json.dumps(META))
    names = [name for name, _ in render(tmp_path)]
    assert "latency" in names
    return tmp_path / "charts"


@pytest.mark.parametrize("svg", ["latency.svg", "latency-dark.svg", "latency-slide.svg"])
def test_the_latency_charts_value_axis_is_linear_from_zero_and_labelled(
    tmp_path: Path, svg: str
) -> None:
    """Push alone lies inside one decade (53 to 85 µs here), where a log axis
    has no power of ten to tick: the axis drew no number, and its 20 µs
    run-to-run noise filled the whole height as a trend. A linear axis from
    0, read off the SVG: at least two labelled ticks, evenly spaced, 0 at
    the axes' bottom edge, and every drawn point at its value between the
    lowest and the highest tick."""
    root = ET.parse(_rendered(tmp_path) / svg).getroot()  # noqa: S314 (our own chart)
    axes = root.find(f".//{SVG}g[@id='axes_1']")
    assert axes is not None
    frame = axes.find(f"{SVG}g[@id='patch_2']/{SVG}path")
    assert frame is not None
    frame_ys = _numbers(frame.get("d", ""))[1::2]
    bottom = max(frame_ys)

    ticks: list[tuple[float, float]] = []  # (value in ms, y in the SVG)
    for tick in axes.iterfind(f".//{SVG}g[@id='matplotlib.axis_2']/{SVG}g"):
        if not tick.get("id", "").startswith("ytick_"):
            continue
        text = "".join(t.text or "" for t in tick.iter(f"{SVG}text")).strip()
        mark = next(tick.iter(f"{SVG}use"), None)
        if not text or mark is None:
            continue
        match = TIME.fullmatch(text)
        assert match, text
        ticks.append((float(match[1]) * MS_PER[match[2]], float(mark.get("y", "nan"))))
    ticks.sort()
    assert len(ticks) >= 2, ticks

    (v0, y0), (v1, y1) = ticks[0], ticks[1]
    px_per_ms = (y1 - y0) / (v1 - v0)
    assert px_per_ms < 0  # up the page, larger values
    for value, y in ticks:
        assert y == pytest.approx(y0 + (value - v0) * px_per_ms, abs=0.01), ticks
    assert v0 == 0
    assert y0 == pytest.approx(bottom, abs=0.01)

    def value_at(y: float) -> float:
        return v0 + (y - y0) / px_per_ms

    drawn = []
    for line in axes.iterfind(f"{SVG}g"):
        path = line.find(f"{SVG}path")
        if not line.get("id", "").startswith("line2d_") or path is None:
            continue
        drawn.append([value_at(y) for y in _numbers(path.get("d", ""))[1::2]])
    expected = sorted([[p50 for _, p50, _ in DRAWN], [p99 for _, _, p99 in DRAWN]])
    assert len(drawn) == 2
    for got, want in zip(sorted(drawn), expected, strict=True):
        assert got == pytest.approx(want, abs=1e-4)
    for value in (v for line in drawn for v in line):
        assert ticks[0][0] <= value <= ticks[-1][0]


@pytest.mark.parametrize(
    ("drawn", "top", "other_k"),
    [
        # Highest 85 µs, ticked every 20 µs: the first tick above is 100 µs.
        (DRAWN, 0.1, ()),
        # Highest 50 µs, itself a tick (every 10 µs here, and every 20 µs
        # on a 0 to 100 µs range): the axis ends there, not at 60 µs.
        (((100, 0.03, 0.05),), 0.05, ()),
        # The highest p99 (45 µs) is at the last N, not the first (30 µs), so
        # the top is 50 µs; a larger K=10 row (95 µs) is not the drawn K=1.
        (
            ((100, 0.02, 0.03), (1000, 0.02, 0.035), (100_000, 0.02, 0.045)),
            0.05,
            ((100, 0.09, 0.095),),
        ),
    ],
)
def test_the_latency_charts_value_axis_ends_at_the_first_tick_at_or_above_the_highest_value(
    drawn: tuple[tuple[int, float, float], ...],
    top: float,
    other_k: tuple[tuple[int, float, float], ...],
) -> None:
    rows = [latency_row(*r) for r in drawn] + [latency_row(*r, k=10) for r in other_k]
    drawn_chart = chart_latency(rows, META, BLOG)
    assert drawn_chart is not None
    figure, _ = drawn_chart
    [ax] = figure.axes
    limits = ax.get_ylim()
    plt.close(figure)
    assert limits == pytest.approx((0, top), abs=1e-12)


def test_the_latency_charts_n_axis_and_end_labels(tmp_path: Path) -> None:
    """N on a log axis (100 to 1,000 is half as wide as 1,000 to 100,000),
    ticked at each N with its separator; each line's label at its own last
    point, naming the curve and its value there."""
    root = ET.parse(_rendered(tmp_path) / "latency.svg").getroot()  # noqa: S314 (our own chart)
    axes = root.find(f".//{SVG}g[@id='axes_1']")
    assert axes is not None
    texts = {t.text: t for t in axes.iter(f"{SVG}text") if t.text}

    xticks = [
        (t.get("id", ""), "".join(x.text or "" for x in t.iter(f"{SVG}text")))
        for t in axes.iterfind(f".//{SVG}g[@id='matplotlib.axis_1']/{SVG}g")
    ]
    assert [label for id_, label in xticks if id_.startswith("xtick_")] == [
        "100", "1,000", "100,000",
    ]  # fmt: skip
    assert "series N (log scale)" in texts

    lines = sorted(
        (
            list(zip(_numbers(p.get("d", ""))[0::2], _numbers(p.get("d", ""))[1::2], strict=True))
            for g in axes.iterfind(f"{SVG}g")
            if g.get("id", "").startswith("line2d_") and (p := g.find(f"{SVG}path")) is not None
        ),
        key=lambda xy: -xy[-1][1],
    )
    assert len(lines) == 2
    median, p99 = lines  # the median's last point lies lower on the page
    xs = [x for x, _ in median]
    assert xs[2] - xs[1] == pytest.approx(2 * (xs[1] - xs[0]), abs=0.01)

    for name, line, value in (("median", median, "61 µs"), ("p99", p99, "74 µs")):
        label = texts[f"push, {name}: {value}"]
        last_x, last_y = line[-1]
        assert float(label.get("x", "nan")) > last_x
        assert float(label.get("y", "nan")) == pytest.approx(last_y, abs=5)


def test_the_summary_says_whether_a_configuration_was_repeated(tmp_path: Path) -> None:
    once = rows()
    unknown = "No configuration was repeated, so run-to-run noise is unknown."
    assert unknown in summary(tmp_path, once).splitlines()
    twice = summary(tmp_path, once + once).splitlines()
    assert unknown not in twice
    noise = twice[twice.index("## Noise") : twice.index("## All configurations")]
    assert any(line.startswith("| steady memory N=20 K=2 push | 2 |") for line in noise), noise


def test_a_plan_skips_only_what_it_does_not_run_and_numbers_the_repeats() -> None:
    preset = Preset(
        name="tiny",
        seed=7,
        ks=(1, 10),
        intervals=(15,),
        memory_durations={1000: 60},
        wal_durations={},
        wal_ks=(),
        batch_durations={},
        batch_ks=(),
        batch_max_n_bursts=0,
        spike_max_n_memory=1000,
        wal_spike_ks=(),
        spike_max_k_large_n=1,
        mixed_ks=(),
        mixed_ns=(),
        noise_repeats=3,
        scenarios=("steady", "spike"),
    )
    jobs, skipped = plan(preset)
    assert skipped == ["spike memory N=1000 K=10"]
    assert jobs == [
        Job("steady", "memory", 1000, 60, (1, 10)),
        Job("spike", "memory", 1000, 60, (1,)),
        # The first repeat is the grid's own run: these are the second and third.
        Job("steady", "memory", 1000, 60, (10,), 1),
        Job("steady", "memory", 1000, 60, (10,), 2),
    ]


def test_the_full_presets_cap_names_poll_delay_not_latency() -> None:
    assert FULL.caps[1] == (
        "With 60 s of data, N=10000 sees a single 60 s poll tick: its delay and miss "
        "statistics come from smaller N."
    )


def test_the_key_tables_separator_has_a_cell_per_column(tmp_path: Path) -> None:
    lines = summary(tmp_path, rows()).splitlines()
    start = lines.index(KEY_TABLE_HEADER)
    header, separator = lines[start], lines[start + 1]
    assert separator.count("|") == header.count("|") == 17
