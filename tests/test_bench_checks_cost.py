"""`python -m bench checks-cost`: what the snapshots and restarts of many checks cost, and the
bundles that define them.

Run here at sizes that a test affords. The full sizes are its defaults, for a run by hand.
What is expected is worked out from the layouts, never from what gregoreo writes: a record is
a header of 17 bytes and its payload, and is read in two reads, the header and the payload.

The rows, by name: `S <count>x<bytes>`, the snapshot of a shard with that many checks, each
defined in that many bytes, whose one series all of them match and whose one sample is under
every threshold; `R <count>x<bytes>`, a restart of that shard. And one bundle reported to a store
that has `--series` series, each with a sample: `D1`, one check that takes them all; `D257`, 257
checks that take one series each; `D-all`, 257 checks that each take them all. And `W1`, `W10` and `W257`:
what a bundle of that many definitions of 250 bytes writes to the log.
"""

import json
import re
import sys
import tempfile
from pathlib import Path
from typing import Any

import pytest

import bench.__main__ as cli
from bench import checks_cost
from tests.bundling import at_most_pairs

RECORD = 17
SEGMENT_HEADER = RECORD + 16 + 8 + 32
SNAPSHOT_END = RECORD
EMPTY_SECTION = 8 + 4  # as in tests/test_checks_cost.py, and so the next one
EMPTY_SNAPSHOT = (1 + 8 + 4) + 8 + 4 * 4 + 1 + 3 * 4 + EMPTY_SECTION
EMPTY_SEGMENT = SEGMENT_HEADER + (RECORD + EMPTY_SNAPSHOT) + SNAPSHOT_END
MANIFEST_ENTRY = 8 + 8 + 32 + 1 + 32 + 1 + 8 + 8
DEFINED = 1 + 8 + 2  # SIGNATURE, AT and LENGTH, before a definition in a snapshot
# Of a record, AT and the COUNT of its facts; of a definition in it KIND, SIGNATURE and LENGTH.
BUNDLE = 8 + 4
FACT = 1 + 1 + 2
SERIES_TIME = 8 + 8 + 1 + 8 + 8  # a series' id, time and flag, its newest value and that LSN
# A check in a snapshot: its identity (`c00000@` and 16 digits) and its state, each with its
# LENGTH. The state: a COUNT, then the one series' id, LENGTH and phase.
CHECK = (2 + 7 + 16) + 4 + 4 + (8 + 4) + (1 + 1 + 8 + 4 + 1 + 8)
SAMPLE = 25
PAYLOAD = 65_536

# By name: the checks, the bytes of each definition, and how many records hold them: 3 of the
# greatest fit one, 12 + 3 * 16,388 bytes, and 4 do not.
SHARDS = {"10x250": (10, 250, 1), "5x16384": (5, 16_384, 2)}

SERIES = 300
# By name: the pairs of a new check and a series it takes. A check that begins is told of each
# of them once, and of nothing else; and nothing of the log is read for it.
BUNDLES = {"D1": SERIES, "D257": 257, "D-all": 257 * SERIES}
# By name: the definitions of a bundle, and the bytes that it writes.
WRITTEN = {"W1": (1, 283), "W10": (10, 2_569), "W257": (257, 65_307)}


def _series_and_sample(size: int) -> int:
    """The record of a shard's series and its one sample. The series has the labels a definition
    of `size` bytes has in its matcher: `__name__`, `up`, then as few as hold the padding,
    named `l000` and on, with values of at most 255 bytes."""
    # `UP` (tests/check_facts.py) is 145 bytes; this name has 4 more. In the definition a label
    # is `"l000":"",` and its value, in the record a LENGTH u8 before each of the two.
    padding = size - (145 + 4)
    labels = -(-padding // (10 + 255))
    pairs = (1 + 8 + 1 + 2) + padding - labels * (10 - (1 + 4 + 1))
    # TYPE, the series' id and a COUNT of its labels; then the sample.
    return RECORD + (1 + 8 + 1) + pairs + SAMPLE


def _rows(monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]) -> dict[str, Any]:
    """What a small run prints, without its times."""
    monkeypatch.setattr(sys, "argv", ["bench", "checks-cost", "--help"])
    with pytest.raises(SystemExit):
        cli.main()
    assert set(re.findall(r"--[a-z-]+", capsys.readouterr().out)) == {
        "--help",
        "--shards",
        "--series",
    }
    small = ["--series", str(SERIES), "--shards", *SHARDS]
    monkeypatch.setattr(sys, "argv", ["bench", "checks-cost", *small])
    cli.main()
    rows: dict[str, dict[str, Any]] = json.loads(capsys.readouterr().out)
    # Beside the counts, and only there: a time holds on one machine alone.
    assert all(row.pop("seconds") >= 0 for row in rows.values())
    return rows


def test_a_small_run_prints_every_row(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str], tmp_path: Path
) -> None:
    monkeypatch.setattr(tempfile, "tempdir", str(tmp_path))
    rows = _rows(monkeypatch, capsys)
    assert not list(tmp_path.iterdir())  # the shards are gone
    shards = {"S 10x250", "R 10x250", "S 5x16384", "R 5x16384"}
    assert set(rows) == shards | BUNDLES.keys() | WRITTEN.keys()
    for name, pairs in BUNDLES.items():
        assert rows[name] == {"pairs": pairs, "apply_calls": pairs, "reads": 0}
    for name, (count, written) in WRITTEN.items():
        assert written == RECORD + BUNDLE + count * (FACT + 250)
        # One record whatever it holds, so one write and one sync.
        assert rows[name] == {
            "definitions": count,
            "definition_bytes": 250,
            "bytes_written": written,
            "writes": 1,
            "syncs": 1,
        }

    for name, (count, size, bundles) in SHARDS.items():
        section = EMPTY_SECTION + count * (8 + 4 + DEFINED + size)
        rest = EMPTY_SNAPSHOT - EMPTY_SECTION + SERIES_TIME + MANIFEST_ENTRY
        snapshot = rest + count * CHECK + section
        payloads = -(-snapshot // PAYLOAD)
        assert rows[f"S {name}"] == {
            "checks": count,
            "definition_bytes": size,
            "definitions_section_bytes": section,
            "snapshot_bytes": snapshot,
            "payloads": payloads,
            "writes": 1 + payloads + 1,  # the segment's header, and the snapshot's end
        }
        # A restart reads each segment of the hot tail twice, and its head, up to the end of its
        # snapshot, once more. The first has the series and its sample, then the definitions;
        # the second is a head alone.
        records = 3 + 1 + bundles
        head = 1 + payloads + 1
        in_first = _series_and_sample(size) + bundles * (RECORD + BUNDLE) + count * (FACT + size)
        second = SEGMENT_HEADER + payloads * RECORD + snapshot + SNAPSHOT_END
        assert rows[f"R {name}"] == {
            "bytes_read": 3 * EMPTY_SEGMENT + 2 * in_first + 3 * second,
            "reads": 2 * (2 * records + 3 + 3 * head),
            "records": 2 * records + 3 + 3 * head,
            # Nothing: the checks are those the log defines. Other ones, or fewer, would be read
            # for the same bytes, and written.
            "writes": 0,
        }


def test_the_checks_of_every_series_are_as_many_as_a_bundle_may_bring(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """At the 10,000 series of a run by hand, 257 would be refused, and the run would end there. Here
    3,100 pairs may come: ten checks of 300 series, and not eleven."""
    at_most_pairs(monkeypatch, 3_100)
    monkeypatch.setattr(checks_cost, "MAX_NEW_PAIRS", 3_100)
    rows = checks_cost.run([], SERIES)
    counts = {name: rows["D-all"][name] for name in ("pairs", "apply_calls", "reads")}
    assert counts == {"pairs": 3_000, "apply_calls": 3_000, "reads": 0}


def test_every_count_is_the_same_in_another_run(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    assert _rows(monkeypatch, capsys) == _rows(monkeypatch, capsys)
