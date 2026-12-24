"""The stack report says how the stacks were fed, as the run's meta.json does.

`python -m bench stack --protocol text|remote_write` feeds both stacks one
way or the other, and meta.json records which (`protocol`; a run from before
remote write has none and was fed the text format). The CPU chart's subtitle
names the input, so it follows that record, as the report's input-path
sentence does, rather than a fixed wording that is wrong for the other run.

It also says what of gregoreo was measured: `ingest` and the gateway, summed, or the one
process that a run from before the gateway had.
"""

import csv
import json
from pathlib import Path
from typing import Any

import matplotlib.pyplot as plt
import pytest

from bench.charts import BLOG
from bench.stack_report import chart_cpu, load, stacks, write_report


def _rows() -> list[dict[str, Any]]:
    """One N with checks: gregoreo, VictoriaMetrics alone, and with vmalert."""
    common = {"n": 1000, "tuned": False, "disk_mib": 1.0}
    return [
        {**common, "system": "gregoreo", "k": 0, "interval": 0,
         "gregoreo_cpu": 0.01, "gregoreo_rss_mib": 50.0},
        {**common, "system": "gregoreo", "k": 10, "interval": 0,
         "gregoreo_cpu": 0.02, "gregoreo_rss_mib": 60.0},
        {**common, "system": "vm", "k": 0, "interval": 0,
         "vm_cpu": 0.03, "vm_rss_mib": 70.0},
        {**common, "system": "vm", "k": 10, "interval": 15,
         "vm_cpu": 0.03, "vm_rss_mib": 70.0, "vmalert_cpu": 0.01, "vmalert_rss_mib": 20.0},
    ]  # fmt: skip


def _meta(**protocol: str) -> dict[str, Any]:
    """A stack run's meta.json as `bench.stack_report.load` hands it on."""
    return {
        "commit": "0000000",
        "sync_method": "VictoriaMetrics v1",
        "python": "3",
        "cpu": "cpu",
        "os": "Linux",
        "preset": {"name": "stack test"},
        "scrape_s": 10,
        "samples_per_request": 2000,
        "scraping_cluster": False,
        **protocol,
    }


def _subtitle(meta: dict[str, Any]) -> str:
    """Every text of the figure but the title and the footer, unwrapped."""
    drawn = chart_cpu(stacks(_rows()), meta, BLOG)
    assert drawn is not None
    fig, title = drawn
    try:
        texts = [" ".join(t.get_text().split()) for t in fig.texts]
    finally:
        plt.close(fig)
    return " ".join(t for t in texts if t != " ".join(title.split()) and "0000000" not in t)


@pytest.mark.parametrize(
    "protocol",
    [{"protocol": "text"}, {}],
    ids=["text", "a run from before remote write"],
)
def test_a_run_fed_the_text_format_says_so_under_the_cpu_chart(protocol: dict[str, str]) -> None:
    subtitle = _subtitle(_meta(**protocol))
    assert "text format" in subtitle
    assert "remote write" not in subtitle


def test_a_run_fed_by_remote_write_says_so_under_the_cpu_chart() -> None:
    subtitle = _subtitle(_meta(protocol="remote_write"))
    assert "remote write" in subtitle
    assert "text format" not in subtitle


def _report(results: Path, fed: dict[str, bool]) -> str:
    """STACK.md of a run whose meta.json says `fed`, its lines joined: what it
    says, not where it wraps."""
    run = {"victoriametrics": "v1", "workload_ticks": 30, "warmup_s": 30}
    meta = _meta(protocol="remote_write") | run
    del meta["scraping_cluster"]
    meta |= fed
    write_report(results, stacks(_rows()), meta, [])
    return " ".join((results / "STACK.md").read_text().split())


def test_a_run_fed_by_a_scraping_cluster_says_so_in_the_report(tmp_path: Path) -> None:
    report = _report(tmp_path, {"scraping_cluster": True})
    assert "`/api/v1/write`, by a scraping cluster of two replicas, 30 scrapes" in report
    assert "- **Scraping cluster.** Both replicas send every sample." in report


@pytest.mark.parametrize(
    "fed",
    [{"scraping_cluster": False}, {"ha": True}],
    ids=["one sender", "a run recorded under the former key"],
)
def test_a_report_names_no_scraping_cluster_its_meta_does_not(
    tmp_path: Path, fed: dict[str, bool]
) -> None:
    # The former key is not read (docs/adr/0073): such a run loses its note.
    assert "scraping cluster" not in _report(tmp_path, fed).lower()


# --- the processes of gregoreo -----------------------------------------------------------


def _written(results: Path, rows: list[dict[str, Any]]) -> tuple[list[str], str]:
    """STACK.md of a run read back from its files, as `bench stack-report` reads it: the
    cells of gregoreo's row with checks, and the caveats."""
    with open(results / "stack.csv", "w", newline="") as f:
        # Every column any row has, as a run writes them: the others' cells are empty.
        out = csv.DictWriter(f, list(dict.fromkeys(key for row in rows for key in row)))
        out.writeheader()
        out.writerows(rows)
    run = {"victoriametrics": "v1", "workload_ticks": 30, "warmup_s": 30, "preset": "test"}
    (results / "meta.json").write_text(json.dumps(_meta(protocol="remote_write") | run))
    read, meta = load(results)
    write_report(results, stacks(read), meta, [])
    report = (results / "STACK.md").read_text()
    [row] = [line for line in report.splitlines() if line.startswith("| gregoreo | 1,000 | 10 |")]
    return [cell.strip() for cell in row.split("|")[1:-1]], report.partition("## Caveats")[2]


def test_every_figure_of_gregoreo_covers_ingest_and_the_gateway(tmp_path: Path) -> None:
    rows = _rows()
    for row, ingest, gateway in ((rows[0], 0.01, 0.004), (rows[1], 0.02, 0.005)):
        row |= {"ingest_cpu": ingest, "gateway_cpu": gateway}
        row |= {"ingest_rss_mib": row.pop("gregoreo_rss_mib"), "gateway_rss_mib": 30.0}
        del row["gregoreo_cpu"]
    rows[1]["gateway_rss_mib"] = 32.0
    cells, caveats = _written(tmp_path, rows)
    # The checks' part is of both too: (20 + 5) - (10 + 4) and (60 + 32) - (50 + 30).
    assert cells[3:10] == [
        *("25", "ingest 20 + gateway 5"),
        *("92", "ingest 60 + gateway 32"),
        *("1.0", "11", "12"),
    ]
    assert "**gregoreo is two processes**" in caveats


def test_a_run_from_before_the_gateway_is_reported_as_the_one_process_it_was(
    tmp_path: Path,
) -> None:
    cells, caveats = _written(tmp_path, _rows())
    assert cells[3:10] == ["20", "", "60", "", "1.0", "10", "10"]
    assert "gateway" not in caveats
    assert "two processes" not in caveats
