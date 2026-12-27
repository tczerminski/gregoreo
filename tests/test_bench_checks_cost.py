"""`python -m bench checks-cost`: what warm-ups, snapshots and restarts cost with many checks.

Run here at sizes that a test affords. The full sizes are its defaults, for a run by hand.
What is expected is worked out from the layouts, never from what gregoreo writes: a record is
a header of 17 bytes and its payload, and is read in two reads, the header and the payload.

The rows, by name: `W<n>`, n warm-ups on a full hot tail, each of a check that matches every
series and decides nothing; `W1 none`, one of a check that matches no series; `F<n>`, n bundles of definitions on
a shard with no sample and a warm-up after each; `S <count>x<bytes>`, the snapshot of a shard
with that many checks, each defined in that many bytes, whose one series all of them match and
whose one sample is under every threshold; `R <count>x<bytes>`, a restart of that shard.
"""

import json
import sys
import tempfile
from pathlib import Path
from typing import Any

import pytest

import bench.__main__ as cli

RECORD = 17
SEGMENT_HEADER = RECORD + 16 + 8 + 32
SNAPSHOT_END = RECORD
EMPTY_SECTION = 8 + 4  # as in tests/test_checks_cost.py, and so the next one
EMPTY_SNAPSHOT = (1 + 8 + 4) + 8 + 5 * 4 + 1 + 3 * 4 + EMPTY_SECTION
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

SEGMENT = 65_536
SERIES = 10
# By name: the checks, the bytes of each definition, and how many records hold them: 3 of the
# greatest fit one, 12 + 3 * 16,388 bytes, and 4 do not.
SHARDS = {"10x250": (10, 250, 1), "5x16384": (5, 16_384, 2)}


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
    argv = ["bench", "checks-cost", "--segment-size", str(SEGMENT), "--series", str(SERIES)]
    argv += ["--passes", "1", "3", "--bundles", "3", "--per-bundle", "2", "--shards", *SHARDS]
    monkeypatch.setattr(sys, "argv", argv)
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
    assert set(rows) == {"W1", "W3", "W1 none", "F3"} | shards

    # Two full segments: the closed one passed its size by a scrape at most, the active one is
    # a scrape or two short of it. Their snapshots are under 1,000 bytes each.
    scrape = RECORD + SERIES * SAMPLE
    once = rows["W1"]
    assert 2 * (SEGMENT - scrape) <= once["hot_tail_bytes"] <= 2 * SEGMENT + scrape + 2_000
    # What a check matches changes none of the reads, and the time threefold. So a row says how
    # many series its last check holds a state of, and how many decisions its checks made: both
    # counted, of the checks that warmed up.
    for name, passes, held in (("W1", 1, SERIES), ("W3", 3, SERIES), ("W1 none", 1, 0)):
        assert rows[name] == {
            "passes": passes,
            "hot_tail_bytes": once["hot_tail_bytes"],
            "bytes_read": passes * once["hot_tail_bytes"],
            "reads": passes * once["reads"],
            "records": passes * once["records"],
            "series_held": held,
            "decisions": 0,
        }
    assert once["reads"] == 2 * once["records"]

    # Each start defines two checks more, in one record: the warm-ups meet 1, 2 and 3 of them.
    bundles = 1 + 2 + 3
    records = 3 * 3 + bundles
    assert rows["F3"] == {
        "passes": 3,
        "definitions": 6,
        "bytes_read": 3 * EMPTY_SEGMENT + bundles * (RECORD + BUNDLE + 2 * (FACT + 250)),
        "reads": 2 * records,
        "records": records,
        "definitions_decoded": 2 * bundles,
    }
    assert rows["F3"]["bytes_read"] == 3_741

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


def test_every_count_is_the_same_in_another_run(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    assert _rows(monkeypatch, capsys) == _rows(monkeypatch, capsys)
