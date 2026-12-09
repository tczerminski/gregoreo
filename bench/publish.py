"""Copy a benchmark run's charts and report into docs/bench/, for the README.

Results stay git-ignored in bench/results/: a run is CSVs, PNGs and slide
variants, megabytes nobody reads on GitHub. What the README shows is the
SVG charts and the report of the latest run, so only those are copied, under
a fixed path the README can link to: docs/bench/push-poll/ and
docs/bench/stack/.

Options for keeping them current (ADR 0016):
- commit them by hand after a local run: numbers from a known machine, but
  they go stale the moment someone forgets;
- publish to GitHub Pages or a separate branch: no bot commits on master,
  but the README would link outside the repository's own files;
- let CI commit them to master (chosen): always the latest master, and the
  history says which commit produced which charts. The price is a bot
  commit per benchmark run, and numbers from a shared CI runner, which is
  noisier than a laptop and named in every chart's footer.

The destination is replaced, not merged: a chart the code no longer renders
must not stay in the README.
"""

import shutil
from pathlib import Path

DOCS = Path(__file__).parent.parent / "docs" / "bench"
REPORTS = ("SUMMARY.md", "STACK.md", "meta.json")


def publish(results: Path, dest: Path) -> list[Path]:
    """Replace dest with results' report, meta.json and SVG charts (no slide variants)."""
    charts = sorted(p for p in (results / "charts").glob("*.svg") if not p.stem.endswith("-slide"))
    if not charts:
        raise SystemExit(f"{results}: no charts to publish; render them first")
    if dest.exists():
        shutil.rmtree(dest)
    (dest / "charts").mkdir(parents=True)
    copied = []
    for name in REPORTS:
        if (results / name).exists():
            copied.append(Path(shutil.copy2(results / name, dest / name)))
    for chart in charts:
        copied.append(Path(shutil.copy2(chart, dest / "charts" / chart.name)))
    return copied
