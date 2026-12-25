"""Where gregoreo's CPU goes on a remote write, and what the same samples cost by the port.

`python -m bench.ingest_profile [--series N] [--scrapes S] [--per-request P] [--top K]
[--per-frame F [F ...]]`

First a cProfile of the way of a request, from its body to the log.

Encodes S scrapes of N series (4 labels each, one float sample per series
per scrape) as remote write 1.0 bodies of P series each, snappy compressed,
as Prometheus sends them (bench/remote_write_client.py). Then, under
cProfile, does what the two processes do with each body, minus HTTP and
the socket. The gateway decodes it (`decode_write_request`: snappy, the
protobuf by hand) and settles its samples, which makes them frames of the
port: with labels in the first scrape, by id after it. `ingest` decodes a
frame and hands it to the store (`append_batch`), over a `DiskMedium` in a
temporary directory, with no checks.

Prints the wall time, the top K functions by their own time, and the share
of the profiled time spent under each of: `decode_write_request` whole,
`snappy.decompress`, `remote_write.decode` (the protobuf), `encode` and
`decode_reported` (a frame's bytes, on either side of the socket),
`Stream.take` whole, `normalize_labels` and `append_batch`.

Why cProfile, and its caveat: it is in the standard library and names
every Python function, which a sampling profiler from outside (py-spy)
would need installing for. But it adds a fixed cost to every Python call,
so code made of many small calls (the hand-written protobuf decoder is
exactly that) looks heavier than it is: the shares are a map of where
the calls go, not a stopwatch. The wall time printed is under the
profiler too.

Why both processes in one: the question is how the CPU splits between
reading the bytes and storing them, and one profile adds up; the sockets'
share is small calls of the kernel. Options were the decode and
`append_batch` alone (the profile of ADR 0014: nobody runs that any more) or
the way samples go now (this). Why no HTTP and no checks: the HTTP server's
share is the same whatever the decoder does, and alerting's cost is measured
on its own by the stack run (its K=0 rows; ADR 0014).

Then the same samples through the ingest port, in counts (`through_port`): one client
on a Unix socket, which reports the first scrape with labels and the others by the ids
it was told, at most F samples to a frame, each frame acknowledged before the next is
sent. For each F, of the scrape with labels (`by_labels`) and of the rest (`by_id`):

- `bytes_in`, `bytes_out`: what `ingest` received and sent, the opening and the state it
  tells a new client included;
- `receives`, `sends`: its calls on the connection that moved bytes. A round of the loop
  also waits for the sockets (`select`), which is not counted;
- `wal_writes`, `wal_syncs`: of the log's segments, counted at the medium.

Printed last, as JSON. No clock is read for them, so but for `receives` the figures hold
on any machine. A frame takes two receives, its head and the rest, as long as the kernel
can hold all of it: one larger than the socket's buffer arrives in parts.
"""

import argparse
import cProfile
import json
import pstats
import selectors
import socket
import sys
import tempfile
import time
from collections import deque
from collections.abc import Buffer, Iterator, Sequence
from contextlib import contextmanager, suppress
from pathlib import Path
from typing import Any, override

from bench.ingest_syncs import SegmentOps
from bench.remote_write_client import encode_write_request, received_headers
from gregoreo.facts.domain.checks.base import Notification
from gregoreo.facts.domain.delivery import Receipt
from gregoreo.facts.domain.port import (
    Acknowledged,
    Block,
    LabelledSamples,
    LabelledSeries,
    Samples,
)
from gregoreo.facts.infrastructure.disk_medium import DiskMedium, FileOps
from gregoreo.facts.infrastructure.port_codec import (
    OPENING,
    decode,
    decode_reported,
    decode_told,
    encode,
    head,
)
from gregoreo.facts.infrastructure.segments import base_of
from gregoreo.gateway.adapters.http.http_gateway import decode_write_request
from gregoreo.gateway.adapters.http.remote_write import TimeSeries
from gregoreo.gateway.application.ingest_stream import Accepted, IngestStream
from gregoreo.gateway.application.ports import Connection, FromIngest
from gregoreo.ingest import open_store
from gregoreo.ingest.adapters.port.port_server import PortServer
from gregoreo.ingest.application.config import (
    DEFAULT_SEGMENT_SIZE,
    DEFAULT_TTL_MS,
    Config,
    Retention,
)
from gregoreo.ingest.application.delivery import Notifier
from gregoreo.ingest.application.store import TimeSeriesStore
from gregoreo.ingest.application.stream import Stream

EPOCH = 1_800_000_000_000  # an ordinary wall time in ms, as the other benches use
SCRAPE = 10_000  # 10 s between scrapes

# The functions whose share is reported: (label, file name, function name).
# Matched by the file's name and the function's, not by line, so an edit
# elsewhere in the file does not lose them.
SHARES = (
    ("decode_write_request", "http_gateway.py", "decode_write_request"),
    ("snappy", "snappy.py", "decompress"),
    ("protobuf", "remote_write.py", "decode"),
    ("frames encoded", "port_codec.py", "encode"),
    ("frames decoded", "port_codec.py", "decode_reported"),
    ("take", "stream.py", "take"),
    ("labels", "label_rules.py", "normalize_labels"),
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


class _Nobody(Notifier):
    """The notifier: no checks run, so nothing is ever delivered."""

    @override
    def notify(self, notification: Notification) -> Sequence[Receipt]:
        raise RuntimeError("the ingest profile runs no checks")


@contextmanager
def _opened(
    scratch: Path | None, requests: int, ops: FileOps | None = None
) -> Iterator[TimeSeriesStore]:
    """A store over a `DiskMedium` in a temporary directory, for `requests` batches."""
    # A clock past every scrape, not the wall clock: samples stamped at EPOCH
    # (in 2027) would be refused as from the future, and a refusal costs less
    # than a write. Within the TTL of every scrape, so none is refused as old.
    now = EPOCH + SCRAPE * requests
    with (
        tempfile.TemporaryDirectory(dir=scratch) as d,
        DiskMedium(Path(d), base_of, ops=ops) as medium,
    ):
        config = Config(Retention(DEFAULT_TTL_MS), DEFAULT_SEGMENT_SIZE, ())
        store = open_store(medium, config, _Nobody(), lambda: now)
        try:
            yield store
        finally:
            store.close()


class _Direct(Connection):
    """The gateway's connection to an `ingest` in this same process: each frame becomes its
    bytes and is decoded again, as over the socket, and `Stream` takes it at once."""

    def __init__(self, store: TimeSeriesStore) -> None:
        self._stream = Stream(store)
        self._told: deque[bytes] = deque()

    @override
    def send(self, frame: Samples | LabelledSamples) -> bool:
        sent = encode(frame)
        reported = decode_reported(head(sent[:8]), sent[8:])
        self._told.extend(map(encode, self._stream.take(reported)))
        return True

    @override
    def receive(self) -> FromIngest | None:
        told = self._told.popleft()
        return decode_told(head(told[:8], from_ingest=True), told[8:])

    @override
    def over(self) -> bool:
        return False

    @override
    def close(self) -> None:
        pass


def profile(
    requests: Sequence[bytes], scratch: Path | None = None
) -> tuple[pstats.Stats, float, int]:
    """Takes every body to the log under cProfile; (stats, wall seconds, samples written)."""
    headers = received_headers()
    profiler = cProfile.Profile()
    written = 0
    with _opened(scratch, len(requests)) as store:
        stream = IngestStream(lambda: _Direct(store))
        t0 = time.perf_counter()
        with profiler:  # off again after an error too: a process has one at a time
            for body in requests:
                samples, _ = decode_write_request(headers, body)
                outcome = stream.settle(samples)
                if outcome != Accepted():
                    # It would cost less than a sample that is written.
                    raise RuntimeError(f"not written: {outcome}")
                written += len(samples)
        wall = time.perf_counter() - t0
    return pstats.Stats(profiler), wall, written


class _Counting(socket.socket):
    """A listener whose connections count, on it, the calls of theirs that moved bytes."""

    class Connection(socket.socket):
        """`ingest`'s side of a connection."""

        def __init__(self, accepted: socket.socket, counts: _Counting) -> None:
            super().__init__(fileno=accepted.detach())
            self._counts = counts

        @override
        def recv(self, bufsize: int, flags: int = 0, /) -> bytes:
            got = super().recv(bufsize, flags)
            self._counts.receives += bool(got)
            self._counts.bytes_in += len(got)
            return got

        @override
        def send(self, data: Buffer, flags: int = 0, /) -> int:
            sent = super().send(data, flags)
            self._counts.sends += bool(sent)
            self._counts.bytes_out += sent
            return sent

    def __init__(self) -> None:
        super().__init__(socket.AF_UNIX)
        self.receives = self.sends = self.bytes_in = self.bytes_out = 0

    @override
    def accept(self) -> tuple[socket.socket, Any]:
        client, address = super().accept()
        return self.Connection(client, self), address


def first_scrape(series: int, per_frame: int) -> list[LabelledSamples]:
    """The frames of the first scrape through the port: one sample a series, with labels."""
    reported = [
        LabelledSeries(labels, ((EPOCH, float(i)),))
        for i, labels in enumerate(series_labels(series))
    ]
    return [
        LabelledSamples(tuple(reported[start : start + per_frame]))
        for start in range(0, series, per_frame)
    ]


def through_port(
    series: int, scrapes: int, per_frame: int, scratch: Path | None = None
) -> dict[str, Any]:
    """The samples of `bodies` through the ingest port, in counts: see the module docstring."""
    chunks = [range(start, min(start + per_frame, series)) for start in range(0, series, per_frame)]
    ops = SegmentOps()
    with (
        _Counting() as listener,
        socket.socket(socket.AF_UNIX) as client,
        selectors.DefaultSelector() as selector,
        _opened(scratch, len(chunks) * scrapes, ops) as store,
    ):
        # An empty name has the kernel choose one, which is no file. Options were a file
        # (a path has room for 107 bytes, and `scratch` may be longer) or this.
        listener.bind("")
        listener.listen()
        listener.settimeout(0)
        server = PortServer(store, listener)
        server.register(selector)
        client.connect(listener.getsockname())
        client.settimeout(0)
        unsent, received = OPENING, b""

        def report(frame: Samples | LabelledSamples) -> Acknowledged:
            """Send one frame, and turn `ingest`'s loop here until it is settled."""
            nonlocal unsent, received
            unsent += encode(frame)
            while True:
                if unsent:
                    with suppress(BlockingIOError):  # full: `ingest` has to read first
                        unsent = unsent[client.send(unsent) :]
                for key, mask in selector.select(0):
                    server.serve(key, mask)
                with suppress(BlockingIOError):
                    got = client.recv(1 << 16)
                    if not got:
                        raise RuntimeError("`ingest` ended the stream")
                    received += got
                while len(received) >= 8:
                    first = head(received[:8], from_ingest=True)
                    end = 8 + first.length + first.padding
                    if len(received) < end:
                        break
                    answer = decode(first, received[8:end])
                    received = received[end:]
                    if isinstance(answer, Acknowledged):
                        if answer.refused:
                            # It would cost less than a sample that is written.
                            raise RuntimeError(f"refused: {answer.refused[0].text}")
                        return answer

        def counted() -> dict[str, int]:
            return {
                "bytes_in": listener.bytes_in,
                "bytes_out": listener.bytes_out,
                "receives": listener.receives,
                "sends": listener.sends,
                "wal_writes": ops.writes,
                "wal_syncs": ops.syncs,
            }

        def figures(of: range, before: dict[str, int]) -> dict[str, Any]:
            """What the scrapes `of` cost: the counts now, less those `before` them."""
            samples = series * len(of)
            cost = {name: count - before[name] for name, count in counted().items()}
            ratios = {
                f"{way}_per_sample": float(f"{cost[way] / samples:.4g}") if samples else 0
                for way in ("bytes_in", "bytes_out")
            }
            return {"samples": samples, "frames": len(chunks) * len(of)} | cost | ratios

        try:
            before = counted()
            ids: list[int] = []
            for frame in first_scrape(series, per_frame):
                told = report(frame)
                ids += [series_id for series_id, _ in told.series]
            by_labels = figures(range(1), before)

            before = counted()
            later = range(1, scrapes)
            for s in later:
                for chunk in chunks:
                    values = [float(i + s) for i in chunk]
                    block = Block(EPOCH + s * SCRAPE, 0, values, [ids[i] for i in chunk])
                    report(Samples((block,)))
            by_id = figures(later, before)
        finally:
            server.close()
    return {"per_frame": per_frame, "by_labels": by_labels, "by_id": by_id}


def shares(stats: pstats.Stats) -> dict[str, float]:
    """Each of `SHARES`' functions' cumulative time, as a fraction of all profiled time.

    Cumulative: the function and everything it calls, so `decode_write_request`
    includes `snappy` and `protobuf`, `take` includes `labels` and `append_batch`,
    and the shares do not add up to 1.
    The total is the sum of every function's own time, which is the whole
    profiled time with nothing counted twice. cProfile's attribution is not
    exact: the decode and the append, which never called each
    other, summed to 103% in the first run ADR 0014 records, so read a share to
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
    parser.add_argument(
        "--per-frame",
        type=_positive,
        nargs="+",
        default=[100, 2_000],
        help="samples to a frame of the port, a run for each size; a frame holds 256 KiB, "
        "which about 2,950 of these series fill in the first scrape, sent with labels",
    )
    args = parser.parse_args(argv)
    for size in args.per_frame:
        # Encoded, not compared with a constant: how many series a frame holds depends on
        # the length of their labels, which grows with --series. Refused here, as the
        # profile, which runs first, takes long.
        try:
            for frame in first_scrape(args.series, size):
                encode(frame)
        except ValueError as e:
            parser.error(f"argument --per-frame: {size} series with labels: {e}")
    return args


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
    by_port = [
        through_port(args.series, args.scrapes, per_frame, scratch) for per_frame in args.per_frame
    ]
    print("counts of the same samples through the port:")
    print(json.dumps(by_port, indent=2))
    return result


if __name__ == "__main__":
    main()
