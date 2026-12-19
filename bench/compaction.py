"""What a compaction costs the writer thread: its fsyncs per roll (docs/adr/0040).

`python -m bench compaction DATA [--target BYTES ...]`

DATA is a data directory that has segments in it, `.seg` or `.col` (one a
container run kept: `tests/containers/test_compacted_size.py` with
pytest's `--basetemp`). For every closed segment (every segment but the
active one, so the newest closed one included, which a store's compactor
would leave in the hot tail), for each `COL_RECORD_TARGET` asked for
(64 KiB, the format's, by default):

1. its logical records are read: a `.seg` parsed, a `.col` expanded (the
   same records, byte for byte; that is what compaction promises);
2. `compacted.build` makes its `.col` records with that target, as the
   child does (not timed: the child's CPU, not the writer's);
3. the records are appended, one by one, to a new `.col` on a
   `DiskMedium` in a temporary directory beside DATA (the same disk), as
   `TenantLog.write_compaction` appends them on the writer thread: each
   append written, checked by `fstat` and synced (`F_FULLFSYNC` on macOS,
   `fdatasync` on Linux). That time is what the writer spends per roll on
   the `.col`, split into slices between batches.

The commit adds two more synced appends that don't depend on the target
(the `SegmentCompacted` fact and its audit record), and the `.seg`'s
unlink with a directory sync: not measured here.

Also printed: the COL_BLOCK records' sizes, which bound what a selective
read reads to decode one block (the record it sits in; a record is the
unit of the CRC, so it is read whole).

A different target only matters for writing: a `.col` built with one can
be read only with the same one (the streams' cut is part of the format),
so this patches the module's constant for the run and puts it back.
"""

import statistics
import tempfile
import time
from collections.abc import Iterator
from pathlib import Path
from typing import Any

from gregoreo.facts.domain import SampleAppended
from gregoreo.facts.infrastructure import compacted
from gregoreo.facts.infrastructure import wal as wal_module
from gregoreo.facts.infrastructure.disk_medium import DiskMedium
from gregoreo.facts.infrastructure.event_log import RecordType, decode_record, decode_segment_header
from gregoreo.facts.infrastructure.tenant_log import base_of, compacted_name
from gregoreo.facts.infrastructure.wal import parse_records

DEFAULT_TARGETS = (compacted.COL_RECORD_TARGET,)


def _segments(wal: Path) -> list[tuple[int, list[tuple[int, int, bytes]]]]:
    """(start, logical records) of every segment in `wal/` but the newest (the active
    one at the run's end, never closed), oldest first."""
    found: dict[int, Path] = {}
    for path in wal.iterdir():
        if path.suffix in (".seg", ".col") and path.stem.isdigit():
            # A `.col` beside its `.seg` is an uncommitted job: the `.seg` is the segment.
            found.setdefault(int(path.stem), path)
            if path.suffix == ".seg":
                found[int(path.stem)] = path
    out = []
    for start in sorted(found)[:-1]:
        path = found[start]
        if path.suffix == ".seg":
            records = parse_records(path.read_bytes(), start)
        else:
            records = list(compacted.expand(parse_records(path.read_bytes(), 0)))
        out.append((start, records))
    return out


def _log_id(records: list[tuple[int, int, bytes]]) -> bytes:
    _, rtype, payload = records[0]
    return decode_segment_header(rtype, payload).log_id


def _measure(
    start: int, records: list[tuple[int, int, bytes]], target: int, scratch: Path
) -> dict[str, Any]:
    compacted.COL_RECORD_TARGET = target
    built = compacted.build(_log_id(records), start, records)
    syncs: list[int] = []
    original = wal_module.sync

    def timed(fd: int) -> None:
        t0 = time.perf_counter_ns()
        try:
            original(fd)
        finally:
            syncs.append(time.perf_counter_ns() - t0)

    with tempfile.TemporaryDirectory(dir=scratch) as d, DiskMedium(d, base_of) as medium:
        file = medium.open(compacted_name(start))
        list(file.recover())
        # Timed from here only: the create's own syncs (the file's and wal/'s
        # entries) happen before, untimed, as they are not per record.
        wal_module.sync = timed
        t0 = time.perf_counter_ns()
        try:
            for rtype, payload in built.records:
                file.append(rtype, payload)
        finally:
            wal_module.sync = original
        appending = time.perf_counter_ns() - t0
        size = file.end
    blocks = [len(p) for t, p in built.records if t == RecordType.COL_BLOCK]
    # Where the `.col`'s bytes go, records' headers included: the blocks
    # (the samples), the streams (every non-sample record, the frame, the
    # index) and the rest (COL_HEADER, the segment's head with its
    # snapshot, COL_END).
    parts = {"blocks": 0, "streams": 0, "head": 0}
    for t, p in built.records:
        part = (
            "blocks"
            if t == RecordType.COL_BLOCK
            else "streams"
            if t in (RecordType.COL_RECORDS, RecordType.COL_FRAME, RecordType.COL_INDEX)
            else "head"
        )
        parts[part] += wal_module.HEADER_SIZE + len(p)
    samples = sum(1 for _ in _samples(records))
    return {
        "start": start,
        "seg": records[-1][0] - start + wal_module.HEADER_SIZE + len(records[-1][2]),
        "col": size,
        "samples": samples,
        "records": len(built.records),
        "syncs": len(syncs),
        "sync_ms": sum(syncs) / 1e6,
        "append_ms": appending / 1e6,
        **parts,
        "block_records": len(blocks),
        "block_mean": statistics.fmean(blocks) if blocks else 0.0,
        "block_max": max(blocks, default=0),
    }


def _samples(records: list[tuple[int, int, bytes]]) -> Iterator[SampleAppended]:
    """Every sample of the segment's EVENTS records."""
    for lsn, rtype, payload in records:
        if rtype == RecordType.EVENTS:
            for recorded in decode_record(lsn, rtype, payload):
                if isinstance(recorded.event, SampleAppended):
                    yield recorded.event


def run(data: Path, targets: tuple[int, ...] = DEFAULT_TARGETS) -> list[dict[str, Any]]:
    segments = _segments(data / "wal")
    original = compacted.COL_RECORD_TARGET
    rows = []
    try:
        for target in targets:
            for start, records in segments:
                rows.append({"target": target, **_measure(start, records, target, data.parent)})
    finally:
        compacted.COL_RECORD_TARGET = original
    print(
        f"{'target':>7} {'segment':>10} {'.seg B':>9} {'.col B':>8} {'samples':>8} "
        f"{'records':>7} {'syncs':>5} {'sync ms':>8} {'append ms':>9} "
        f"{'ms/sync':>7} {'block rec':>9} {'mean B':>7} {'max B':>6} "
        f"{'blocks B':>8} {'streams B':>9} {'head B':>7} {'blocks B/sample':>15}"
    )
    for r in rows:
        print(
            f"{r['target']:>7} {r['start']:>10} {r['seg']:>9} {r['col']:>8} {r['samples']:>8} "
            f"{r['records']:>7} {r['syncs']:>5} {r['sync_ms']:>8.1f} {r['append_ms']:>9.1f} "
            f"{r['sync_ms'] / max(r['syncs'], 1):>7.2f} {r['block_records']:>9} "
            f"{r['block_mean']:>7.0f} {r['block_max']:>6} "
            f"{r['blocks']:>8} {r['streams']:>9} {r['head']:>7} "
            f"{r['blocks'] / max(r['samples'], 1):>15.3f}"
        )
    return rows
