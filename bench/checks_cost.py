"""What many checks cost a shard: warm-ups, the snapshot at a roll, and a restart.

`python -m bench checks-cost` (docs/bench/checks-cost.md has the numbers of the full sizes)

A check that comes to a running shard warms up: one pass over the hot tail, the newest
closed segment and the active one. The rows:

- `W<n>`: n passes over a full hot tail, a check that matches every series and decides
  nothing coming at each. Full is just before a roll, when a pass takes the longest. The
  shard has no check in force: with some, a pass also reads their part of each segment's
  snapshot, which it does not decode;
- `W1 none`: one such pass of a check that matches no series;
- `F<n>`: n bundles of definitions on a shard with no sample, and a pass after each. The
  definitions are written by starts whose config has more checks each time, and neither
  those starts nor the writes are counted;
- `S <count>x<bytes>`: the snapshot a roll writes with that many checks in force, each
  defined in that many bytes, whose one series all of them match;
- `R <count>x<bytes>`: a restart of that same shard.

Reads and writes are those of the log's segments alone, counted at the medium's `FileOps`:
bytes, calls and records. A start also reads the whole of `audit.log` and the series catalog,
which no row has. A snapshot's bytes and payloads are those in its file;
`definitions_section_bytes` is not read there, but is what the same snapshot, decoded, is
shorter by when it is encoded without its definitions. Every figure but `seconds` holds on
any machine; `seconds` is that of the machine it ran on, with the files in the page cache
(docs/adr/0046).

A shard here has no segment older than its hot tail, so the rows cannot show that none is
read: tests/test_checks_cost.py holds that for a pass, and `bench.recovery` measures a start
by the closed segments there are.
"""

import itertools
import tempfile
import time
from collections.abc import Callable, Mapping, Sequence
from dataclasses import replace
from functools import partial
from pathlib import Path
from typing import Any, override

from bench.ingest_syncs import SegmentOps
from bench.recovery import EPOCH, SCRAPE, TTL_MS, build, scrape
from gregoreo.facts.domain import CheckDefined, DomainEvent, Recorded
from gregoreo.facts.domain.checks import Check, canonical
from gregoreo.facts.domain.checks.decisions import Decision
from gregoreo.facts.domain.snapshot import Snapshot
from gregoreo.facts.infrastructure import snapshot_codec
from gregoreo.facts.infrastructure.disk_medium import DiskMedium
from gregoreo.facts.infrastructure.event_log import RecordType
from gregoreo.facts.infrastructure.segments import base_of
from gregoreo.facts.infrastructure.wal import HEADER_SIZE, parse_records
from gregoreo.ingest import open_store
from gregoreo.ingest.application.config import Config, Retention

SEGMENT_SIZE = 64 << 20  # the config's default
SERIES = 1_000
PASSES = (1, 10)
BUNDLES = 20
PER_BUNDLE = 257  # of DEFINITION bytes: as many as one record of 64 KiB holds
DEFINITION = 250
# The most checks there may be; the greatest definitions, 32 MiB of them; and as many bytes in
# the most checks.
SHARDS = ((100_000, 250), (2_048, 16_384), (100_000, 335))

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


def _config(segment_size: int, checks: Sequence[Check] = ()) -> Config:
    return Config(Retention(TTL_MS), segment_size, tuple(checks))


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
    # New ones for each store: a check holds the state of the store it runs in.
    return [Check(f"c{n:05}", matcher, 0.5) for n in range(count)]


def warm_ups(segment_size: int, series: int, passes: Sequence[int]) -> dict[str, dict[str, Any]]:
    """The rows W."""

    class CountingCheck(Check):
        """A check that counts its decisions: a warm-up takes them from it, and drops them."""

        made = 0

        @override
        def decided(self) -> list[Decision]:
            decisions = super().decided()
            self.made += len(decisions)
            return decisions

    with tempfile.TemporaryDirectory() as directory:
        data = Path(directory)
        at = build(data, 1, series, segment_size)
        ops = SegmentReads()
        with (
            DiskMedium(data, base_of, ops=ops) as medium,
            open_store(medium, _config(segment_size), lambda: EPOCH + at * SCRAPE) as store,
        ):
            # One scrape short of the size, so that the active segment does not roll.
            active = max((data / "wal").iterdir())
            size, grown = active.stat().st_size, 0
            while size + grown < segment_size:
                store.append_batch(scrape(at, series))
                at += 1
                grown = active.stat().st_size - size
                size += grown
            hot_tail = sum(file.stat().st_size for file in (data / "wal").iterdir())

            def _row(name: str, count: int, metric: str) -> dict[str, Any]:
                """`count` passes, a check that wants the series of `metric` coming at each."""
                # Over every value (`scrape`), so that no check decides: decisions cost too.
                checks = [
                    CountingCheck(f"{name}-{n}", {"__name__": metric}, 1_000.0)
                    for n in range(count)
                ]

                def _passes() -> None:
                    for check in checks:
                        store.subscribe(check)

                return {
                    "passes": count,
                    "hot_tail_bytes": hot_tail,
                    **_cost(ops, _passes),
                    "series_held": min(len(check.states()) for check in checks),
                    "decisions": sum(check.made for check in checks),
                }

            return {
                "W1 none": _row("none", 1, "none"),
                **{f"W{count}": _row(f"w{count}", count, "cpu") for count in passes},
            }


def first_definitions(segment_size: int, bundles: int, per_bundle: int) -> dict[str, Any]:
    """The row F."""

    class DefinitionsMet:
        """A projection that counts the definitions it is given, each decoded by then.

        Not a check, which a warm-up tells of none, though it reads and decodes the same."""

        def __init__(self) -> None:
            self.count = 0

        def apply(self, entry: Recorded[DomainEvent]) -> None:
            self.count += isinstance(entry.event, CheckDefined)

    matcher, met = _matcher(DEFINITION), DefinitionsMet()
    costs = []
    with tempfile.TemporaryDirectory() as data:
        for bundle in range(1, bundles + 1):
            ops = SegmentReads()
            config = _config(segment_size, _checks(bundle * per_bundle, matcher))
            with (
                DiskMedium(data, base_of, ops=ops) as medium,
                open_store(medium, config, lambda: EPOCH) as store,
            ):
                costs.append(_cost(ops, partial(store.subscribe, met)))
    return {
        "passes": bundles,
        "definitions": bundles * per_bundle,
        **{key: sum(cost[key] for cost in costs) for key in costs[0]},
        "definitions_decoded": met.count,
    }


def snapshot_and_restart(count: int, size: int) -> tuple[dict[str, Any], dict[str, Any]]:
    """The rows S and R."""
    matcher = _matcher(size)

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
        # The sample first, then the checks, which meet it as they warm up. So the roll is
        # alone in what is timed; a sample that came last would roll in its own write.
        with (
            DiskMedium(data, base_of) as medium,
            open_store(medium, _config(SEGMENT_SIZE), lambda: EPOCH) as store,
        ):
            store.append_batch([(matcher, EPOCH, 0.0)])
        ops = SegmentReads()
        with (
            DiskMedium(data, base_of, ops=ops) as medium,
            open_store(medium, _config(1, _checks(count, matcher)), lambda: EPOCH) as store,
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
        config = _config(1, _checks(count, matcher))
        with DiskMedium(data, base_of, ops=ops) as medium:
            restart = _cost(ops, lambda: open_store(medium, config, lambda: EPOCH).close())
        restart["writes"] = ops.writes
    return snapshot, restart


def run(
    segment_size: int,
    series: int,
    passes: Sequence[int],
    bundles: int,
    per_bundle: int,
    shards: Sequence[tuple[int, int]],
) -> dict[str, dict[str, Any]]:
    """Every row, by its name."""
    rows = warm_ups(segment_size, series, passes)
    rows[f"F{bundles}"] = first_definitions(segment_size, bundles, per_bundle)
    for count, size in shards:
        name = f"{count}x{size}"
        rows[f"S {name}"], rows[f"R {name}"] = snapshot_and_restart(count, size)
    return rows
