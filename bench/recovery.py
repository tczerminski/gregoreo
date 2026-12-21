"""What a start costs, by how many closed segments the log holds.

`python -m bench.recovery --closed N --series S [--repeat R]`

Builds a data directory on a `DiskMedium` in a temporary directory:
deterministic 15 s scrapes of S series (`scrape`), segments of 1 MiB, a TTL
of a year (longer than any run, so retention deletes nothing), until N
segments are closed. Closes it. Then R times, each in a fresh child
process (`--child`), opens it with `open_tenant_store` and writes one
more scrape, and measures:

- `start_s`: the wall time of `open_tenant_store`, recovery whole;
- `first_write_s`: from before that open to the first batch acknowledged
  (synced): what a supervisor's restart costs the senders;
- `rss_mib`: the child's peak resident memory (`ru_maxrss`), the
  interpreter and its imports included (`rss_before_mib` is the peak
  before the open, for that baseline);
- `read_bytes`, `preads`, `opens`: what the start and the write read
  through the medium's `FileOps` (`CountingOps`).

Prints one JSON line: the median of each measure over the R runs, its
spread ([min, max]), the raw runs, and `gregoreo`, the file the child
imported the package from.

Only what master has too (`open_tenant_store`, `DiskMedium` with its `ops`,
`Config`, `Notifier`, `base_of`), so the same file, copied into a checkout
of master and run there with that checkout as the working directory,
measures the start before local recovery. Run from here, `python -m` puts this
checkout first on `sys.path`, whatever PYTHONPATH says: `gregoreo` in the
line is how to tell which code was measured.

What it leaves out, and why:
- `.seg` segments only, never compacted: compaction runs in `ingest`'s
  writer and child (gregoreo/ingest/infrastructure/compactor.py), not in the store, and the
  bench drives the store alone. A start before local recovery expands
  every `.col` it reads, so compacted segments would cost it more, not
  less: the numbers here are its lower bound.
- No checks: a check warms up from the hot tail, which is the same on
  both sides, and its snapshot section is decoded once per start.
- Every run after the first finds the files in the page cache: what is
  timed is the CPU work of reading and replaying, not the disk.
"""

import argparse
import json
import os
import resource
import statistics
import subprocess
import sys
import tempfile
import time
from collections.abc import Iterable, Sequence
from pathlib import Path
from typing import Any, override

import gregoreo
from gregoreo.facts.domain.checks.base import Notification
from gregoreo.facts.domain.delivery import Receipt
from gregoreo.facts.infrastructure.disk_medium import DiskMedium, FileOps
from gregoreo.facts.infrastructure.tenant_log import base_of
from gregoreo.ingest import open_tenant_store
from gregoreo.ingest.application.config import Config, Retention
from gregoreo.ingest.application.delivery import Notifier

EPOCH = 1_800_000_000_000  # an ordinary wall time in ms, as the time-lapses use
SCRAPE = 15_000
SEGMENT_SIZE = 1 << 20
# A year: longer than any run here (40 segments of 200 series are some
# thirty hours of scrapes), so retention never deletes and N closed
# segments stay N.
TTL_MS = 365 * 24 * 3_600_000
MEASURES = (
    "start_s",
    "first_write_s",
    "rss_mib",
    "rss_before_mib",
    "read_bytes",
    "preads",
    "opens",
)


class CountingOps(FileOps):
    """The medium's system calls, counting the bytes read, the reads and the opens.

    Options were the process's I/O counters (psutil's `io_counters`, which
    macOS doesn't offer; `ru_inblock`, which counts only blocks that missed
    the page cache, so 0 on every run but the first) or this: the medium
    takes its `FileOps` injected (crash sweeps need it), so every byte a
    start reads passes here, on master as on this branch.
    """

    def __init__(self) -> None:
        self.read_bytes = 0
        self.preads = 0
        self.opens = 0

    @override
    def open(self, path: str | os.PathLike[str], flags: int, mode: int = 0o644) -> int:
        self.opens += 1
        return super().open(path, flags, mode)

    @override
    def pread(self, fd: int, n: int, offset: int) -> bytes:
        data = super().pread(fd, n, offset)
        self.preads += 1
        self.read_bytes += len(data)  # what came back: a read at the end is short
        return data


class _Nobody(Notifier):
    """The notifier: no checks run, so nothing is ever delivered."""

    @override
    def notify(self, notification: Notification) -> Sequence[Receipt]:
        raise RuntimeError("the recovery bench runs no checks")


def rss_mib(maxrss: int, platform: str = sys.platform) -> float:
    """`ru_maxrss` in MiB: getrusage(2) gives bytes on macOS, KiB on Linux."""
    return maxrss / (1 << 20) if platform == "darwin" else maxrss / (1 << 10)


def closed_segments(names: Iterable[str]) -> int:
    """How many segments in a `wal/` listing are closed: all but the newest."""
    return max(0, sum(1 for n in names if n.endswith((".seg", ".col"))) - 1)


def scrape(i: int, series: int) -> list[tuple[dict[str, str], int, float]]:
    """The `i`th scrape: one time for every series, a ramp per series at its own
    phase (values with one decimal digit, as the time-lapses write)."""
    t = EPOCH + i * SCRAPE
    return [
        ({"__name__": "cpu", "host": f"h{h}"}, t, ((i + 17 * h) % 240) * 0.5) for h in range(series)
    ]


def summary(runs: Sequence[dict[str, Any]], measures: Sequence[str]) -> dict[str, Any]:
    """Each measure's median over `runs`, and its spread as [min, max].

    The median, not the mean: one run slowed by the machine's other work
    (a run here is under a second) moves the mean, not the median. The
    spread is reported whole, so a reader sees the noise the median hides.
    """
    out: dict[str, Any] = {}
    for key in measures:
        values = [r[key] for r in runs]
        out[key] = statistics.median(values)
        out[f"{key}_spread"] = [min(values), max(values)]
    return out


def _config(segment_size: int) -> Config:
    # The same config at build and at every start: another one would make the
    # start write a ConfigApplied, and that write would be timed too.
    return Config(Retention(TTL_MS), segment_size, ())


def build(data: Path, closed: int, series: int, segment_size: int) -> int:
    """Scrapes into a new log in `data` until `closed` segments are closed; the
    number of scrapes written."""
    i = 0
    clock = lambda: EPOCH + i * SCRAPE  # noqa: E731 - the scrape's own time
    with DiskMedium(data, base_of) as medium:
        store = open_tenant_store(medium, _config(segment_size), _Nobody(), clock)
        try:
            while closed_segments(os.listdir(data / "wal")) < closed:
                store.append_batch(scrape(i, series))
                i += 1
        finally:
            store.close()
    return i


def child(data: Path, at: int, series: int, segment_size: int) -> dict[str, Any]:
    """One start of the log in `data` and one scrape written (the `at`th), measured."""
    before = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    ops = CountingOps()
    clock = lambda: EPOCH + at * SCRAPE  # noqa: E731 - the written scrape's time
    t0 = time.perf_counter()
    with DiskMedium(data, base_of, ops=ops) as medium:
        store = open_tenant_store(medium, _config(segment_size), _Nobody(), clock)
        try:
            started = time.perf_counter()
            result = store.append_batch(scrape(at, series))
            written = time.perf_counter()
        finally:
            store.close()
    return {
        "start_s": started - t0,
        "first_write_s": written - t0,
        "rss_mib": rss_mib(resource.getrusage(resource.RUSAGE_SELF).ru_maxrss),
        "rss_before_mib": rss_mib(before),
        "read_bytes": ops.read_bytes,
        "preads": ops.preads,
        "opens": ops.opens,
        "written": sum(lsn is not None for lsn in result.lsns),
        "gregoreo": gregoreo.__file__,
    }


def run(
    closed: int,
    series: int,
    repeat: int = 3,
    segment_size: int = SEGMENT_SIZE,
    scratch: Path | None = None,
) -> dict[str, Any]:
    """Builds the log, starts it `repeat` times in children; prints and returns the line."""
    with tempfile.TemporaryDirectory(dir=scratch) as d:
        data = Path(d)
        scrapes = build(data, closed, series, segment_size)
        wal_bytes = sum(p.stat().st_size for p in (data / "wal").iterdir())
        runs = []
        for r in range(repeat):
            # Each run writes one scrape more, after the last one: a scrape
            # at a time already written would be a duplicate, not a write.
            # `-m bench.recovery` from the inherited working directory, which
            # must be a checkout's root: it decides which `gregoreo` the child
            # imports (its `bench` and its package come first on sys.path),
            # and so whether master or this branch is measured. Options were
            # the parent's `__file__` on PYTHONPATH (the child would then
            # follow this file, not the checkout asked for) or this, with
            # `gregoreo.__file__` in the line to show which one it was.
            argv = [sys.executable, "-m", "bench.recovery", "--child", str(data)]
            argv += ["--at", str(scrapes + r), "--series", str(series)]
            argv += ["--segment-size", str(segment_size)]
            out = subprocess.run(argv, check=True, capture_output=True, text=True).stdout
            runs.append(json.loads(out.splitlines()[-1]))
    line = {
        "closed": closed,
        "series": series,
        **summary(runs, MEASURES),
        "scrapes": scrapes,
        "wal_bytes": wal_bytes,
        "repeat": repeat,
        "gregoreo": runs[0]["gregoreo"],
        "runs": runs,
    }
    print(json.dumps(line))
    return line


def _positive(text: str) -> int:
    value = int(text)
    if value < 1:
        raise argparse.ArgumentTypeError(f"must be at least 1, not {value}")
    return value


def parse(argv: Sequence[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(prog="python -m bench.recovery", description=__doc__)
    parser.add_argument("--closed", type=_positive, default=4, help="closed segments to build")
    parser.add_argument("--series", type=_positive, default=200)
    parser.add_argument("--repeat", type=_positive, default=3, help="starts, each a child")
    parser.add_argument("--segment-size", type=_positive, default=SEGMENT_SIZE)
    # The child's side: one start of a built log (run's subprocess).
    parser.add_argument("--child", type=Path, help=argparse.SUPPRESS)
    parser.add_argument("--at", type=int, help=argparse.SUPPRESS)
    return parser.parse_args(argv)


def main(argv: Sequence[str] | None = None) -> None:
    args = parse(argv)
    if args.child is not None:
        if args.at is None:
            raise SystemExit("--child needs --at: which scrape to write")
        print(json.dumps(child(args.child, args.at, args.series, args.segment_size)))
    else:
        run(args.closed, args.series, args.repeat, args.segment_size)


if __name__ == "__main__":
    main()
