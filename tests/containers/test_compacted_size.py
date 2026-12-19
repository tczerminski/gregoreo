"""Bytes per sample of real data, as WAL and compacted (docs/adr/0040, docs/adr/0014).

A real Prometheus scrapes a real node_exporter every second and remote
writes to gregoreo, which compacts its closed segments in the background as
`ingest` does. Once enough segments are compacted, the test prints, for each
`.col`, the bytes per sample of the `.seg` it replaced and of itself: the
same segment, in both forms, from real traffic.

It asserts no ratio, by design. The ratio depends on how many samples each
series has in a segment, so on the segment size and the scrape interval, and a
bound picked from one run would either be loose enough to mean nothing or
flaky. What it asserts is that the run did what it measures: every compacted
segment read back by a fresh store (`read_back` recovers the whole log, `.col`
files through `expand`, and checks the hash chain). That the `.col` files hold
every sample their `.seg` held follows from the chain check (a `.col` that lost
a sample would rebuild records whose hashes break the chain); the test counts
no samples against the `.seg`, which is gone by then.

How to see the numbers (printed even when the test passes):

    uv run pytest -m containers --no-cov tests/containers/test_compacted_size.py

`GREGOREO_IT_SEGMENT_SIZE` (bytes, default 1 MiB) and
`GREGOREO_IT_COMPACTED` (how many `.col` files to wait for, default 2) make
a longer run: at about 640 series a second and about 25 bytes a sample in a
`.seg`, a 1 MiB segment fills in about a minute, and the first `.col`
appears after three segments (the active one and the newest closed one stay
`.seg`, the hot tail).
"""

import os
from collections.abc import Callable
from pathlib import Path

import pytest

from gregoreo.facts.infrastructure import compacted
from gregoreo.facts.infrastructure.wal import parse_records
from tests.containers.conftest import Exporter, Gregoreo, Sender, eventually, prometheus_config

pytestmark = pytest.mark.containers

SEGMENT_SIZE = int(os.environ.get("GREGOREO_IT_SEGMENT_SIZE", str(1 << 20)))
COMPACTED = int(os.environ.get("GREGOREO_IT_COMPACTED", "2"))


def _committed(wal: Path) -> list[Path]:
    """The `.col` files whose `.seg` is gone: committed and retired. A `.col` beside
    its `.seg` is a job still being written, or not yet retired."""
    return sorted(p for p in wal.glob("*.col") if not p.with_suffix(".seg").exists())


def _row(col: Path) -> tuple[int, int, int, int]:
    """(series, samples, the `.seg`'s bytes, the `.col`'s bytes) of one compacted segment.

    The `.seg`'s size needs no file: a segment's bytes are `end - start`
    (its LSNs are its offsets, docs/adr/0002 and 0039), and the `.col`'s
    header keeps both."""
    index = compacted.read_index(parse_records(col.read_bytes(), 0))
    samples = sum(b.count for b in index.blocks)
    series = len({b.series_id for b in index.blocks})
    return series, samples, index.end - index.start, col.stat().st_size


def test_bytes_per_sample_of_node_exporter_as_seg_and_col(
    gregoreo_server: Callable[..., Gregoreo],
    node_exporter: Exporter,
    prometheus: Callable[[str], Sender],
    capsys: pytest.CaptureFixture[str],
) -> None:
    gregoreo = gregoreo_server(segment_size=SEGMENT_SIZE, compact=True)
    prometheus(prometheus_config(node_exporter, gregoreo))
    wal = gregoreo.data / "wal"
    # A 1 MiB segment takes about a minute at node_exporter's rate; a run
    # with bigger segments is given time in proportion.
    timeout = 120.0 + 180.0 * (COMPACTED + 2) * SEGMENT_SIZE / (1 << 20)
    eventually(
        lambda: len(_committed(wal)) >= COMPACTED,
        timeout_s=timeout,
        what=f"{COMPACTED} segments compacted",
    )

    contents = gregoreo.read_back()  # the whole log, `.col` files included, recovers
    rows = [_row(col) for col in _committed(wal)]
    assert len(rows) >= COMPACTED
    assert all(samples > 0 for _, samples, _, _ in rows)

    lines = [
        f"segment_size {SEGMENT_SIZE} B, {contents.segments} segment files, "
        f"node_exporter via Prometheus remote write, a scrape a second",
        f"{'series':>7} {'samples':>9} {'per series':>10} {'.seg B':>10} {'.col B':>9} "
        f"{'.seg B/sample':>13} {'.col B/sample':>13} {'ratio':>6}",
    ]
    for series, samples, seg, col in rows:
        lines.append(
            f"{series:>7} {samples:>9} {samples / series:>10.1f} {seg:>10} {col:>9} "
            f"{seg / samples:>13.2f} {col / samples:>13.3f} {seg / col:>6.1f}"
        )
    samples = sum(r[1] for r in rows)
    seg, col = sum(r[2] for r in rows), sum(r[3] for r in rows)
    lines.append(
        f"{'all':>7} {samples:>9} {'':>10} {seg:>10} {col:>9} "
        f"{seg / samples:>13.2f} {col / samples:>13.3f} {seg / col:>6.1f}"
    )
    with capsys.disabled():
        print("\n" + "\n".join(lines))
