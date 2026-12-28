"""What many checks cost a shard: the snapshot at a roll, a restart, and a bundle that defines
them.

`python -m bench checks-cost` (docs/bench/checks-cost.md has the numbers of the full sizes)

The rows, for each shard:

- `S <count>x<bytes>`: the snapshot a roll writes with that many checks in force, each
  defined in that many bytes, whose one series all of them match;
- `R <count>x<bytes>`: a restart of that same shard.

And one bundle, reported to a running store whose series have a sample each:

- `D1`: it defines one check, which takes every series;
- `D257`: 257 checks, which take one series each. As many as one record holds at 250 bytes a
  definition; these are shorter;
- `D-all`: 257 checks, each of which takes every series; of more than 3,891 series fewer checks,
  as many as one bundle may bring the pairs of (`MAX_NEW_PAIRS`).

And what a bundle of definitions of 250 bytes writes to the log, on a shard without a series:

- `W1`, `W10`, `W257`: it defines so many checks. 257 are the most that one record holds.

Of a bundle: `pairs`, of a new check and a series it takes, worked out and not measured;
`apply_calls`, how often the checks were given anything; and the reads of the log.

Reads and writes are those of the log's segments alone, counted at the medium's `FileOps`:
bytes, calls and records. A start also reads the whole of `audit.log` and the series catalog,
which no row has. A snapshot's bytes and payloads are those in its file;
`definitions_section_bytes` is not read there, but is what the same snapshot, decoded, is
shorter by when it is encoded without its definitions. Every figure but `seconds` holds on
any machine; `seconds` is that of the machine it ran on, with the files in the page cache
(docs/adr/0046).

A shard here has no segment older than its hot tail, so the rows cannot show that none is
read: `bench.recovery` measures a start by the closed segments there are.
"""

import itertools
import tempfile
import time
from collections.abc import Callable, Mapping, Sequence
from dataclasses import replace
from pathlib import Path
from typing import Any, override

from bench.defining import define
from bench.ingest_syncs import SegmentOps
from bench.recovery import EPOCH, TTL_MS
from gregoreo.facts.domain import DomainEvent, Recorded
from gregoreo.facts.domain.bundle import Bundle
from gregoreo.facts.domain.checks import Check, canonical, check_of
from gregoreo.facts.domain.snapshot import Snapshot
from gregoreo.facts.infrastructure import snapshot_codec
from gregoreo.facts.infrastructure.disk_medium import DiskMedium
from gregoreo.facts.infrastructure.event_log import RecordType
from gregoreo.facts.infrastructure.segments import base_of
from gregoreo.facts.infrastructure.wal import HEADER_SIZE, parse_records
from gregoreo.ingest import open_store, open_store_over
from gregoreo.ingest.application.bundles import MAX_NEW_PAIRS
from gregoreo.ingest.application.config import Config, Retention
from gregoreo.ingest.infrastructure.log_writer import LogWriter

SEGMENT_SIZE = 64 << 20  # the config's default
# The most checks there may be; the greatest definitions, 32 MiB of them; and as many bytes in
# the most checks.
SHARDS = ((100_000, 250), (2_048, 16_384), (100_000, 335))
# How many series a bundle's shard has. Not 100,000, a large shard's: D-all would be ten checks.
SERIES = 10_000
_BUNDLED = 257
_CPU = {"__name__": "cpu"}

_MAX_LABEL_VALUE = 255
_NEWEST_END, _COUNT = 8, 4  # bytes a snapshot's definitions begin with


class SegmentReads(SegmentOps):
    """`SegmentOps`, counting what is read of the segments too."""

    def __init__(self) -> None:
        super().__init__()
        self.bytes_read = 0
        self.reads = 0
        self.records = 0

    @override
    def pread(self, fd: int, n: int, offset: int) -> bytes:
        data = super().pread(fd, n, offset)
        if fd in self._segments:
            self.bytes_read += len(data)
            self.reads += 1
            # A record is read as its header, then its payload. No payload here is as long
            # as a header; one that was would show as more than one record in two reads.
            self.records += n == HEADER_SIZE
        return data


def _cost(ops: SegmentReads, work: Callable[[], object]) -> dict[str, Any]:
    """What `work` reads of the segments, and how long it takes."""
    before = ops.bytes_read, ops.reads, ops.records
    started = time.perf_counter()
    work()
    seconds = time.perf_counter() - started
    return {
        "bytes_read": ops.bytes_read - before[0],
        "reads": ops.reads - before[1],
        "records": ops.records - before[2],
        "seconds": seconds,
    }


def _config(segment_size: int) -> Config:
    return Config(Retention(TTL_MS), segment_size)


def _matcher(size: int) -> dict[str, str]:
    """A matcher with which a check of `_checks` is defined in exactly `size` bytes: as few
    labels as hold the padding."""
    for count in itertools.count(1):
        labels = {f"l{n:03}": "" for n in range(count)}
        [check] = _checks(1, {"__name__": "up", **labels})
        room = size - len(canonical(check))
        if room < 0:
            raise ValueError(f"no definition here is as short as {size} bytes")
        if room <= count * _MAX_LABEL_VALUE:
            each, over = divmod(room, count)
            padded = {label: "x" * (each + (n < over)) for n, label in enumerate(labels)}
            return {"__name__": "up", **padded}
    raise AssertionError("unreachable")


def _checks(count: int, matcher: Mapping[str, str]) -> list[Check]:
    return [Check(f"c{n:05}", matcher, 0.5) for n in range(count)]


def snapshot_and_restart(count: int, size: int) -> tuple[dict[str, Any], dict[str, Any]]:
    """The rows S and R."""
    matcher = _matcher(size)
    config = _config(1)

    def _snapshot_sizes(file: Path) -> dict[str, int]:
        """Of the snapshot this segment begins with, as it is in the file."""
        payloads = [
            payload
            for _, kind, payload in parse_records(file.read_bytes(), base_of(f"wal/{file.name}"))
            if kind == RecordType.SNAPSHOT
        ]

        def _encoded(snapshot: Snapshot) -> int:
            return sum(map(len, snapshot_codec.encode(snapshot)))

        # The definitions are what the snapshot is shorter by without them. The checks' states
        # go from both sides: a snapshot may not hold the state of a check it does not define.
        stateless = replace(snapshot_codec.decode(payloads), checks={})
        definitions = _encoded(stateless) - _encoded(replace(stateless, definitions={}))
        return {
            "definitions_section_bytes": _NEWEST_END + _COUNT + definitions,
            "snapshot_bytes": sum(map(len, payloads)),
            "payloads": len(payloads),
        }

    with tempfile.TemporaryDirectory() as data:
        # The sample first, then the checks, which follow its series from there on. So the roll
        # is alone in what is timed; a sample that came last would roll in its own write.
        with (
            DiskMedium(data, base_of) as medium,
            open_store(medium, _config(SEGMENT_SIZE), lambda: EPOCH) as store,
        ):
            store.append_batch([(matcher, EPOCH, 0.0)])
            define(store, _checks(count, matcher))
        ops = SegmentReads()
        with (
            DiskMedium(data, base_of, ops=ops) as medium,
            open_store(medium, config, lambda: EPOCH) as store,
        ):
            before = ops.writes
            seconds = _cost(ops, store.roll_and_retain)["seconds"]
            writes = ops.writes - before
        snapshot = {
            "checks": count,
            "definition_bytes": size,
            **_snapshot_sizes(max(Path(data, "wal").iterdir())),
            "writes": writes,
            "seconds": seconds,
        }
        ops = SegmentReads()
        with DiskMedium(data, base_of, ops=ops) as medium:
            restart = _cost(ops, lambda: open_store(medium, config, lambda: EPOCH).close())
        restart["writes"] = ops.writes
    return snapshot, restart


def bundle(series: int, matchers: Sequence[Mapping[str, str]]) -> dict[str, Any]:
    """What a bundle of a check for each matcher costs, on a shard with `series` series."""
    calls = itertools.count()

    class _Counted(Check):
        @override
        def apply(self, entry: Recorded[DomainEvent]) -> None:
            next(calls)
            super().apply(entry)

    def _counted(definition: bytes) -> Check:
        check = check_of(definition)
        return _Counted(check.name, check.matcher, check.threshold)

    reports = tuple(
        Bundle.Report(Bundle.FactKind.CHECK_DEFINED, 0, canonical(Check(f"c{n:03}", matcher, 0.5)))
        for n, matcher in enumerate(matchers)
    )
    ops = SegmentReads()
    with tempfile.TemporaryDirectory() as data, DiskMedium(data, base_of, ops=ops) as medium:
        log = LogWriter(medium, SEGMENT_SIZE)
        with open_store_over(
            log,
            (),
            lambda: EPOCH,
            retention=Retention(TTL_MS),
            scrapers=None,
            check_of=_counted,
        ) as store:
            store.append_batch([({**_CPU, "host": f"h{n}"}, EPOCH, 0.0) for n in range(series)])
            cost = _cost(ops, lambda: store.report_bundle(Bundle(log.log_id, log.end(), reports)))
            if len(store.defined()) != len(reports):
                raise AssertionError("the bundle was refused")
    return {"apply_calls": next(calls), "reads": cost["reads"], "seconds": cost["seconds"]}


def bundle_written(count: int) -> dict[str, Any]:
    """What a bundle that defines `count` checks, each in 250 bytes, writes to the log."""
    size = 250
    reports = tuple(
        Bundle.Report(Bundle.FactKind.CHECK_DEFINED, 0, canonical(check))
        for check in _checks(count, _matcher(size))
    )
    ops = SegmentReads()
    with (
        tempfile.TemporaryDirectory() as data,
        DiskMedium(data, base_of, ops=ops) as medium,
        open_store(medium, _config(SEGMENT_SIZE), lambda: EPOCH) as store,
    ):
        before = ops.written, ops.writes, ops.syncs
        cost = _cost(ops, lambda: store.report_bundle(Bundle(store.log_id, 0, reports)))
        if len(store.defined()) != count:
            raise AssertionError("the bundle was refused")
        return {
            "definitions": count,
            "definition_bytes": size,
            "bytes_written": ops.written - before[0],
            "writes": ops.writes - before[1],
            "syncs": ops.syncs - before[2],
            "seconds": cost["seconds"],
        }


def run(shards: Sequence[tuple[int, int]], series: int) -> dict[str, dict[str, Any]]:
    """Every row, by its name."""
    rows = {}
    for count, size in shards:
        name = f"{count}x{size}"
        rows[f"S {name}"], rows[f"R {name}"] = snapshot_and_restart(count, size)
    # Spread over the shard, or the series they take would all be of the first ids.
    one_each = [{**_CPU, "host": f"h{n * series // _BUNDLED}"} for n in range(_BUNDLED)]
    rows["D1"] = {"pairs": series, **bundle(series, [_CPU])}
    rows["D257"] = {"pairs": _BUNDLED, **bundle(series, one_each)}
    many = min(_BUNDLED, MAX_NEW_PAIRS // series)
    rows["D-all"] = {"pairs": many * series, **bundle(series, [_CPU] * many)}
    for count in (1, 10, _BUNDLED):
        rows[f"W{count}"] = bundle_written(count)
    return rows
