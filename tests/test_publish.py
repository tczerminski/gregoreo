from pathlib import Path

import pytest

from bench.publish import publish


def _run(root: Path) -> Path:
    run = root / "run"
    (run / "charts").mkdir(parents=True)
    (run / "SUMMARY.md").write_text("![x](charts/latency.svg)")
    (run / "meta.json").write_text("{}")
    (run / "results.csv").write_text("big")
    for name in ("latency.svg", "latency-slide.svg", "latency.png"):
        (run / "charts" / name).write_text(name)
    return run


def test_copies_report_and_svgs_without_slides_or_data(tmp_path: Path) -> None:
    dest = tmp_path / "docs"
    copied = publish(_run(tmp_path), dest)
    # The reports first, in their own order, then the charts.
    assert copied == [dest / "SUMMARY.md", dest / "meta.json", dest / "charts" / "latency.svg"]
    files = sorted(p.relative_to(dest).as_posix() for p in dest.rglob("*") if p.is_file())
    assert files == ["SUMMARY.md", "charts/latency.svg", "meta.json"]


def test_replaces_destination_so_dropped_charts_disappear(tmp_path: Path) -> None:
    dest = tmp_path / "docs"
    (dest / "charts").mkdir(parents=True)
    (dest / "charts" / "cost.svg").write_text("old")
    publish(_run(tmp_path), dest)
    assert not (dest / "charts" / "cost.svg").exists()


def test_refuses_a_run_without_charts(tmp_path: Path) -> None:
    (tmp_path / "run").mkdir()
    with pytest.raises(SystemExit):
        publish(tmp_path / "run", tmp_path / "docs")
