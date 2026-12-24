"""What a sync per request costs: the WAL's syncs and bytes, by senders and request size.

`uv run python -m bench.ingest_syncs`

`ingest` serves one request at a time and writes each as a batch of its own,
synced before the answer. The design before it had a writer thread that merged
the requests waiting in its queue into one batch. This compares the two, for
SENDERS x SAMPLES_PER_REQUEST, on the same store and series:

- `one_by_one`: `ingest` as it is. Every sender sends one request, and each
  is a batch.
- `merged`: the old design's best case, every sender's request of the round
  in one batch. It merged what happened to wait, so it was between the two
  columns, and with one sender at a time it was the first.

Of each, over the round's samples:

- `syncs`: the WAL's fdatasyncs, counted at the medium's `FileOps`, where the
  store makes them. A batch is one record and one sync, or more when it does
  not fit one record (64 KiB), so a merged round is not always one sync;
- `wal_bytes`: the bytes written to the WAL's segments, counted there too;
- `syncs_per_sample`, `wal_bytes_per_sample`: both over `samples`, to four
  significant figures.

How to read them: one by one, the syncs per sample depend on the request's
size alone, never on how many send. What merging saved is the ratio of the two
`syncs`: up to the number of senders for small requests, little or nothing for
ones of 2000 samples, which nearly fill a record each.
In bytes it saved one record header (17 bytes) per sync, no more.

Prints the rows as JSON. No clock is read, so the figures hold on any machine;
what a sync takes is the disk's, and is not here. One round is enough: every
round of the same requests has the same counts.

Left out: what is written once per series or per segment, not per request. So
every series is defined before the count, no check runs, no segment rolls, and
the catalog's and the audit's files are not counted.
"""

import json
import os
import tempfile
from typing import Any, override

from gregoreo.facts.infrastructure.disk_medium import DiskMedium, FileOps
from gregoreo.facts.infrastructure.segments import base_of
from gregoreo.ingest import open_store
from gregoreo.ingest.application.config import Config, Retention
from gregoreo.ingest.application.delivery import Refusing

SENDERS = (1, 4, 16, 64)
# 2000 is the most samples Prometheus puts in one request by default.
SAMPLES_PER_REQUEST = (10, 100, 2000)

_EPOCH = 1_800_000_000_000  # an ordinary wall time in ms
_SCRAPE = 15_000
_TTL_MS = 24 * 3_600_000
# Larger than any run here: the largest cell writes some 14 MiB, its series'
# definitions included, and a roll would count a new segment's snapshot.
_SEGMENT_SIZE = 1 << 30


class SegmentOps(FileOps):
    """The medium's system calls, counting the writes to, the bytes written to and the
    syncs of `.seg` files. `bench.ingest_profile` counts with it too."""

    def __init__(self) -> None:
        self.syncs = 0
        self.writes = 0
        self.written = 0
        self._segments: set[int] = set()

    @override
    def open(self, path: str | os.PathLike[str], flags: int, mode: int = 0o644) -> int:
        fd = super().open(path, flags, mode)
        if os.fspath(path).endswith(".seg"):
            self._segments.add(fd)
        return fd

    @override
    def write(self, fd: int, data: bytes) -> int:
        written = super().write(fd, data)
        if fd in self._segments:
            self.writes += 1
            self.written += written
        return written

    @override
    def fsync(self, fd: int) -> None:
        super().fsync(fd)
        if fd in self._segments:
            self.syncs += 1

    @override
    def close(self, fd: int) -> None:
        self._segments.discard(fd)  # the kernel gives the number to the next file
        super().close(fd)


def measure(senders: int, samples_per_request: int) -> dict[str, Any]:
    """One cell: a round of requests written one by one, and the next round merged."""
    samples = senders * samples_per_request
    ops = SegmentOps()

    def _requests(scrape: int) -> list[list[tuple[dict[str, str], int, float]]]:
        """Each sender's request: one sample of each of its own series."""
        at = _EPOCH + scrape * _SCRAPE
        return [
            [
                ({"__name__": "m", "sender": str(sender), "series": str(n)}, at, float(n))
                for n in range(samples_per_request)
            ]
            for sender in range(senders)
        ]

    def _figures(batches: list[list[tuple[dict[str, str], int, float]]]) -> dict[str, Any]:
        syncs, written = ops.syncs, ops.written
        for batch in batches:
            store.append_batch(batch)
        syncs, written = ops.syncs - syncs, ops.written - written
        return {
            "syncs": syncs,
            "wal_bytes": written,
            "syncs_per_sample": float(f"{syncs / samples:.4g}"),
            "wal_bytes_per_sample": float(f"{written / samples:.4g}"),
        }

    config = Config(Retention(_TTL_MS), _SEGMENT_SIZE, ())
    with (
        tempfile.TemporaryDirectory() as data,
        DiskMedium(data, base_of, ops=ops) as medium,
        open_store(medium, config, Refusing(), lambda: _EPOCH) as store,
    ):
        for request in _requests(0):
            store.append_batch(request)  # defines the series
        return {
            "senders": senders,
            "samples_per_request": samples_per_request,
            "requests": senders,
            "samples": samples,
            "one_by_one": _figures(_requests(1)),
            "merged": _figures([[sample for request in _requests(2) for sample in request]]),
        }


def main() -> None:
    rows = [measure(senders, size) for senders in SENDERS for size in SAMPLES_PER_REQUEST]
    print(json.dumps(rows, indent=2))


if __name__ == "__main__":
    main()
