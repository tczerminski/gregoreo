"""The push-versus-poll report keeps only what poll stands for.

The in-process poll is a model of *when* a poller looks, not of what it
costs (the real poller's cost is the stack benchmark's). So a poll row
reports outcome counts and data-time delay; push's cost columns stay, and
poll's evaluation cost, utilization and query time are not reported.
"""

from pathlib import Path
from typing import Any

from bench.run import COLUMNS, attach_eval_cost, row
from bench.runner import run_poll, run_push
from bench.summary import write_summary
from bench.workload import Workload

POLL_COST = ("utilization", "peak_utilization_1s", "eval_us_per_sample")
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


def summary(tmp_path: Path, data: list[dict[str, Any]]) -> str:
    meta = {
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
    write_summary(tmp_path, data, meta, None, [])
    return (tmp_path / "SUMMARY.md").read_text()


def test_results_have_no_query_time_column() -> None:
    assert "query_ms" not in COLUMNS
    assert all("query_ms" not in r for r in rows())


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
    # Every row still fits the results.csv header.
    assert all(set(r) == set(COLUMNS) for r in data)


def test_the_key_table_shows_no_cost_for_poll(tmp_path: Path) -> None:
    lines = summary(tmp_path, rows()).splitlines()
    start = lines.index(KEY_TABLE_HEADER)
    table = []
    for line in lines[start + 2 :]:
        if not line.startswith("|"):
            break
        table.append([cell.strip() for cell in line.strip("|").split("|")])

    polls = [cells for cells in table if cells[4] == "poll"]
    pushes = [cells for cells in table if cells[4] == "push"]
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
