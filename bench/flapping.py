"""What a flapping series costs in bytes: the log, the compacted segment, the audit.

`python -m bench.flapping --series N --samples S [--data DIR] [--shape SHAPE]`

Two stores on disk are fed the same samples, one write per scrape (every
series' sample at one time, 15 s apart): one with a check that decides at
every sample, one without any check. What the first costs more is what its
decisions cost, since every decision is a recorded fact (docs/adr/0049):

- `.seg` bytes: every segment as written, the active one included;
- `.col` bytes: the closed segments (all but the active one), built into
  their compacted form as the compactor would (`compacted.build`), not
  written to the store. The two stores roll at different samples (the one
  with the check fills its segments sooner), so the `.col` difference is
  taken per sample and scaled back to the edges of the closed segments;
- audit bytes: `audit.log`, which holds every decision with its sample's
  labels and value, and none of the samples themselves.

Each is printed per edge (a `SeriesPhaseChanged` in the WAL) and per flap (a
window entered and cancelled: two edges). Edges are counted from the WAL's
entries, read back, with no fold; so are `alert_changes` (`AlertChanged`),
which only the `random` shape makes (a run of three samples above fires
the alert), and whose bytes the per-edge figures then include.

The check is `threshold` over 50 with a debounce of 3 samples, named
`flapping`. Shapes:

- `periodic` (default): 99, 10, 99, ... at exactly 15 s: each sample above
  enters PENDING, each below cancels it, so every sample is an edge;
- `jittered`: alternating above and below, random values on each side, each
  time 15 s ± 2 s: every sample is still an edge, but the values and the
  times no longer repeat, so the samples themselves compress worse;
- `random`: each sample above or below at random, with random values and
  jittered times: about half of the samples are edges.

Bytes and counts only: they transfer to any machine and to the Rust port
(docs/adr/0046). Nothing is timed.
"""

import argparse
import json
import os
import random
import sys
import tempfile
from collections.abc import Iterator, Sequence
from pathlib import Path
from typing import Any

from gregoreo.facts.domain import SampleAppended
from gregoreo.facts.domain.checks import (
    AlertChanged,
    Check,
    Samples,
    SeriesPhaseChanged,
    canonical,
)
from gregoreo.facts.infrastructure import compacted
from gregoreo.facts.infrastructure.audit_log import AUDIT
from gregoreo.facts.infrastructure.disk_medium import DiskMedium
from gregoreo.facts.infrastructure.event_log import decode_segment_header
from gregoreo.facts.infrastructure.log_reader import LogReader
from gregoreo.facts.infrastructure.segments import base_of, segment_name
from gregoreo.facts.infrastructure.wal import HEADER_SIZE, parse_records
from gregoreo.ingest.application import TimeSeriesStore
from gregoreo.ingest.infrastructure.log_writer import LogWriter

SHAPES = ("periodic", "jittered", "random")
STEP_MS = 15_000
JITTER_MS = 2_000
SEED = 7  # fixed: the same run prints the same bytes on any machine
SEGMENT_SIZE = 512 << 10  # the default segment size: every published figure uses it


def _check() -> Check:
    # A debounce of 3 samples: a sample above enters PENDING and the next one
    # below cancels it, so no alert ever opens and only phase edges are made.
    return Check("flapping", {"__name__": "cpu"}, 50.0, debounce=Samples(3))


def _labels(index: int) -> dict[str, str]:
    return {"__name__": "cpu", "host": f"web-{index}", "dc": "eu-1"}


def _scrapes(
    series: int, samples: int, shape: str
) -> Iterator[list[tuple[dict[str, str], int, float]]]:
    """Each scrape's batch: one sample of every series at one time."""
    rnd = random.Random(SEED)
    t = 0
    for i in range(samples):
        t += STEP_MS if shape == "periodic" else STEP_MS + rnd.randint(-JITTER_MS, JITTER_MS)
        batch = []
        for s in range(series):
            if shape == "periodic":
                value = 99.0 if i % 2 == 0 else 10.0
            else:
                above = i % 2 == 0 if shape == "jittered" else rnd.random() < 0.5
                value = round(rnd.uniform(50.5, 100.0) if above else rnd.uniform(0.0, 49.5), 2)
            batch.append((_labels(s), t, value))
        yield batch


def _run(
    directory: Path, checks: list[Check], series: int, samples: int, shape: str
) -> dict[str, Any]:
    """Feed one store, then measure its files: segments, closed segments
    compacted, the audit, and the WAL's samples and edges per segment."""
    os.makedirs(directory)
    with DiskMedium(directory, base_of) as medium:
        # A fixed clock: the facts' wall times are the only clock reads, and
        # their size doesn't depend on the value, but the sizes then repeat.
        # The bytes don't: each store gets a random log id.
        writer = LogWriter(medium, SEGMENT_SIZE)
        definitions = {check.name: canonical(check) for check in checks}
        with TimeSeriesStore(writer, clock=lambda: 0, definitions=definitions) as store:
            for batch in _scrapes(series, samples, shape):
                store.append_batch(batch)
        names = medium.names()
        seg = sum(medium.size(n) for n in names if n.endswith(".seg"))
        audit = medium.size(AUDIT) if AUDIT in names else 0
    starts = sorted(
        int(n.removeprefix("wal/").removesuffix(".seg")) for n in names if n.endswith(".seg")
    )
    closed = starts[:-1]  # the active segment is never compacted
    col = 0
    for start in closed:
        records = parse_records((directory / segment_name(start)).read_bytes(), start)
        log_id = decode_segment_header(records[0][1], records[0][2]).log_id
        built = compacted.build(log_id, start, records)
        col += sum(HEADER_SIZE + len(payload) for _, payload in built.records)
    end = starts[-1] if starts else 0
    with DiskMedium(directory, base_of, read_only=True) as medium:
        log = LogReader(medium, full_read=True)
        try:
            events = list(log.recover()[1])
        finally:
            log.close()
    return {
        "seg": seg,
        "col": col,
        "audit": audit,
        "edges": sum(isinstance(e.event, SeriesPhaseChanged) for e in events),
        "alert_changes": sum(isinstance(e.event, AlertChanged) for e in events),
        "closed_samples": sum(isinstance(e.event, SampleAppended) and e.lsn < end for e in events),
        "closed_edges": sum(
            isinstance(e.event, SeriesPhaseChanged) and e.lsn < end for e in events
        ),
    }


def _per(total: float, edges: int) -> dict[str, Any]:
    """`total` bytes per edge and per flap (two edges), None without edges."""
    if not edges:
        return {"per_edge": None, "per_flap": None}
    return {"per_edge": round(total / edges, 3), "per_flap": round(2 * total / edges, 3)}


def measure(directory: Path, series: int, samples: int, shape: str) -> dict[str, Any]:
    flapping = _run(directory / "with-check", [_check()], series, samples, shape)
    quiet = _run(directory / "without-check", [], series, samples, shape)
    edges = flapping["edges"]
    col = None
    if flapping["closed_samples"] and quiet["closed_samples"]:
        # Per sample, then scaled to the closed segments' edges: the two
        # stores' closed segments hold different numbers of samples.
        extra = (
            flapping["col"] / flapping["closed_samples"] - quiet["col"] / quiet["closed_samples"]
        ) * flapping["closed_samples"]
        col = {
            "with_check": flapping["col"],
            "without_check": quiet["col"],
            "samples_with_check": flapping["closed_samples"],
            "samples_without_check": quiet["closed_samples"],
            "edges": flapping["closed_edges"],
            **_per(extra, flapping["closed_edges"]),
            "per_sample_without_check": round(quiet["col"] / quiet["closed_samples"], 3),
        }
    return {
        "shape": shape,
        "series": series,
        "samples_per_series": samples,
        "segment_size": SEGMENT_SIZE,
        "edges": edges,
        "alert_changes": flapping["alert_changes"],
        "seg_bytes": {
            "with_check": flapping["seg"],
            "without_check": quiet["seg"],
            **_per(flapping["seg"] - quiet["seg"], edges),
        },
        "col_bytes": col,
        "audit_bytes": {
            "with_check": flapping["audit"],
            "without_check": quiet["audit"],
            **_per(flapping["audit"] - quiet["audit"], edges),
        },
    }


def main(argv: Sequence[str] | None = None) -> None:
    parser = argparse.ArgumentParser(prog="python -m bench.flapping", description=__doc__)
    parser.add_argument("--series", type=int, required=True)
    parser.add_argument("--samples", type=int, required=True, help="per series")
    parser.add_argument(
        "--data", type=Path, help="where the two stores go (kept); a temporary directory if not"
    )
    parser.add_argument("--shape", choices=SHAPES, default="periodic")
    args = parser.parse_args(argv)
    if args.data is not None:
        # A kept run never mixes with another: a directory that holds
        # anything is refused before anything is written. An empty one, or
        # one not there yet, is taken.
        if args.data.is_dir() and any(args.data.iterdir()):
            parser.error(f"--data {args.data} is not empty")
        report = measure(args.data, args.series, args.samples, args.shape)
    else:
        with tempfile.TemporaryDirectory() as d:
            report = measure(Path(d), args.series, args.samples, args.shape)
    json.dump(report, sys.stdout, indent=2)
    sys.stdout.write("\n")


if __name__ == "__main__":
    main()
