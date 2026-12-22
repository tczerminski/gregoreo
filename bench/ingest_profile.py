"""Where `ingest`'s CPU goes on a remote write: a cProfile of decode and append.

`python -m bench.ingest_profile [--series N] [--scrapes S] [--per-request P] [--top K]`

Encodes S scrapes of N series (4 labels each, one float sample per series
per scrape) as remote write 1.0 bodies of P series each, snappy compressed,
as Prometheus sends them (bench/remote_write_client.py). Then, under
cProfile, does what `ingest`'s handler does with each body, minus HTTP:
`decode_write_request` (snappy, the protobuf decoded by hand, the labels
normalized) and `append_batch` on a store over a `DiskMedium` in a
temporary directory, with no checks.

Prints the wall time, the top K functions by their own time, and the share
of the profiled time spent under each of: `decode_write_request` whole,
`snappy.decompress`, `remote_write.decode` (the protobuf),
`to_samples` (label normalization) and `append_batch`.

Why cProfile, and its caveat: it is in the standard library and names
every Python function, which a sampling profiler from outside (py-spy)
would need installing for. But it adds a fixed cost to every Python call,
so code made of many small calls (the hand-written protobuf decoder is
exactly that) looks heavier than it is: the shares are a map of where
the calls go, not a stopwatch. The wall time printed is under the
profiler too.

Why no HTTP and no checks: the question is how ingest's CPU splits between
reading the bytes and storing them; the HTTP server's share is the same
whatever the decoder does, and alerting's cost is measured on its own by
the stack run (its K=0 rows; ADR 0014).
"""

import argparse
import cProfile
import pstats
import sys
import tempfile
import time
from collections.abc import Sequence
from email.message import Message
from pathlib import Path
from typing import override

from bench.remote_write_client import HEADERS, encode_write_request
from gregoreo.facts.domain.checks.base import Notification
from gregoreo.facts.domain.delivery import Receipt
from gregoreo.facts.infrastructure.disk_medium import DiskMedium
from gregoreo.facts.infrastructure.tenant_log import base_of
from gregoreo.ingest import open_tenant_store
from gregoreo.ingest.adapters.remote_write.http_ingest import decode_write_request
from gregoreo.ingest.adapters.remote_write.remote_write import TimeSeries
from gregoreo.ingest.application.config import (
    DEFAULT_SEGMENT_SIZE,
    DEFAULT_TTL_MS,
    Config,
    Retention,
)
from gregoreo.ingest.application.delivery import Notifier

EPOCH = 1_800_000_000_000  # an ordinary wall time in ms, as the other benches use
SCRAPE = 10_000  # 10 s between scrapes

# The functions whose share is reported: (label, file name, function name).
# Matched by the file's name and the function's, not by line, so an edit
# elsewhere in the file does not lose them.
SHARES = (
    ("decode_write_request", "http_ingest.py", "decode_write_request"),
    ("snappy", "snappy.py", "decompress"),
    ("protobuf", "remote_write.py", "decode"),
    ("labels", "http_ingest.py", "to_samples"),
    ("append_batch", "store.py", "append_batch"),
)


def series_labels(n: int) -> list[tuple[tuple[str, str], ...]]:
    """`n` series of 4 labels, shaped like node_exporter's: 50 metric names per
    host, a `cpu` label among 8 values."""
    return [
        (
            ("__name__", f"node_metric_{i % 50}"),
            ("instance", f"host-{i // 50}"),
            ("job", "node"),
            ("cpu", str(i % 8)),
        )
        for i in range(n)
    ]


def bodies(series: int, scrapes: int, per_request: int) -> list[bytes]:
    """The remote write bodies: each scrape split into requests of `per_request` series."""
    labels = series_labels(series)
    out = []
    for s in range(scrapes):
        ts = EPOCH + s * SCRAPE
        for start in range(0, series, per_request):
            chunk = range(start, min(start + per_request, series))
            out.append(
                encode_write_request(
                    [TimeSeries(labels[i], ((ts, float(i + s)),), 0) for i in chunk]
                )
            )
    return out


def headers() -> Message:
    """The request headers as `ingest`'s handler gets them."""
    message = Message()
    for name, value in HEADERS.items():
        message[name] = value
    return message


class _Nobody(Notifier):
    """The notifier: no checks run, so nothing is ever delivered."""

    @override
    def notify(self, notification: Notification) -> Sequence[Receipt]:
        raise RuntimeError("the ingest profile runs no checks")


def profile(
    requests: Sequence[bytes], scratch: Path | None = None
) -> tuple[pstats.Stats, float, int]:
    """Decodes and appends every body under cProfile; (stats, wall seconds, samples written)."""
    message = headers()
    profiler = cProfile.Profile()
    written = 0
    # A clock past every scrape, not the wall clock: samples stamped at EPOCH
    # (in 2027) would be refused as from the future, and a refusal costs less
    # than a write. Within the TTL of every scrape, so none is refused as old.
    now = EPOCH + SCRAPE * len(requests)
    with tempfile.TemporaryDirectory(dir=scratch) as d, DiskMedium(Path(d), base_of) as medium:
        config = Config(Retention(DEFAULT_TTL_MS), DEFAULT_SEGMENT_SIZE, ())
        store = open_tenant_store(medium, config, _Nobody(), lambda: now)
        try:
            t0 = time.perf_counter()
            profiler.enable()
            for body in requests:
                samples, _ = decode_write_request(message, body)
                result = store.append_batch(samples)
                written += sum(lsn is not None for lsn in result.lsns)
            profiler.disable()
            wall = time.perf_counter() - t0
        finally:
            store.close()
    return pstats.Stats(profiler), wall, written


def shares(stats: pstats.Stats) -> dict[str, float]:
    """Each of `SHARES`' functions' cumulative time, as a fraction of all profiled time.

    Cumulative: the function and everything it calls, so `decode_write_request`
    includes `snappy` and `protobuf`, and the shares do not add up to 1.
    The total is the sum of every function's own time, which is the whole
    profiled time with nothing counted twice. cProfile's attribution is not
    exact: `decode_write_request` and `append_batch`, which never call each
    other, summed to 103% in the run ADR 0014 records, so read a share to
    within a few percent.
    """
    # total_tt and stats are pstats.Stats' own attributes, left out of its stubs.
    total: float = vars(stats)["total_tt"]
    entries: dict[tuple[str, int, str], tuple[int, int, float, float, object]]
    entries = vars(stats)["stats"]
    out = {}
    for label, filename, function in SHARES:
        cumulative = sum(
            ct
            for (path, _, name), (_, _, _, ct, _) in entries.items()
            if name == function and Path(path).name == filename
        )
        out[label] = cumulative / total if total else 0.0
    return out


def _positive(text: str) -> int:
    value = int(text)
    if value < 1:
        raise argparse.ArgumentTypeError(f"must be at least 1, not {value}")
    return value


def parse(argv: Sequence[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(prog="python -m bench.ingest_profile", description=__doc__)
    parser.add_argument("--series", type=_positive, default=20_000)
    parser.add_argument("--scrapes", type=_positive, default=10)
    parser.add_argument("--per-request", type=_positive, default=2_000)
    parser.add_argument("--top", type=_positive, default=25, help="functions to list")
    return parser.parse_args(argv)


def main(argv: Sequence[str] | None = None, scratch: Path | None = None) -> dict[str, float]:
    args = parse(argv)
    requests = bodies(args.series, args.scrapes, args.per_request)
    stats, wall, written = profile(requests, scratch)
    print(f"python {sys.version.split()[0]} on {sys.platform}")
    print(
        f"{args.series} series x {args.scrapes} scrapes, {args.per_request} series per request:"
        f" {len(requests)} requests, {written} samples written, {wall:.2f} s under cProfile"
    )
    stats.sort_stats("tottime").print_stats(args.top)
    result = shares(stats)
    print("share of profiled time (cumulative, so they overlap):")
    for label, share in result.items():
        print(f"  {label:<22} {share:6.1%}")
    return result


if __name__ == "__main__":
    main()
