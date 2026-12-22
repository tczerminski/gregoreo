"""The stack report says how the stacks were fed, as the run's meta.json does.

`python -m bench stack --protocol text|remote_write` feeds both stacks one
way or the other, and meta.json records which (`protocol`; a run from before
remote write has none and was fed the text format). The CPU chart's subtitle
names the input, so it follows that record, as the report's input-path
sentence does, rather than a fixed wording that is wrong for the other run.
"""

from typing import Any

import matplotlib.pyplot as plt
import pytest

from bench.charts import BLOG
from bench.stack_report import chart_cpu, stacks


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
        "ha": False,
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
