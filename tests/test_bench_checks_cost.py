"""`python -m bench checks-cost`: what warm-ups, snapshots and restarts cost with many checks.

Run here at sizes that a test affords. The full sizes are its defaults, for a run by hand.
What is expected is worked out from the layouts, never from what gregoreo writes: a record is
a header of 17 bytes and its payload, and is read in two reads, the header and the payload.

The rows, by name: `W<n>`, n warm-ups on a full hot tail; `F<n>`, n bundles of definitions on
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
EMPTY_SNAPSHOT = (1 + 8 + 4) + 8 + 5 * 4 + 1 + 4 * 4  # as in tests/test_checks_cost.py
EMPTY_SEGMENT = SEGMENT_HEADER + (RECORD + EMPTY_SNAPSHOT) + SNAPSHOT_END
MANIFEST_ENTRY = 8 + 8 + 32 + 1 + 32 + 1 + 8 + 8
DEFINED = 1 + 8 + 2  # SIGNATURE, AT and LENGTH, before a definition
SERIES_TIME = 8 + 8 + 1 + 8 + 8  # a series' id, time and flag, its newest value and that LSN
# A check in a snapshot: its identity (`c00000@` and 16 digits) and its state, each with its
# LENGTH. The state: a COUNT, then the one series' id, LENGTH and phase.
CHECK = (2 + 7 + 16) + 4 + 4 + (8 + 4) + (1 + 1 + 8 + 4 + 1 + 8)
SAMPLE = 25
PAYLOAD = 65_536

SEGMENT = 65_536
SERIES = 10
SHARDS = {"10x250": (10, 250), "5x16384": (5, 16_384)}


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
    assert set(rows) == {"W1", "W3", "F3", "S 10x250", "R 10x250", "S 5x16384", "R 5x16384"}

    # Two full segments: the closed one passed its size by a scrape at most, the active one is
    # a scrape or two short of it. Their snapshots are under 1,000 bytes each.
    scrape = RECORD + SERIES * SAMPLE
    once = rows["W1"]
    assert 2 * (SEGMENT - scrape) <= once["hot_tail_bytes"] <= 2 * SEGMENT + scrape + 2_000
    for passes in (1, 3):
        assert rows[f"W{passes}"] == {
            "passes": passes,
            "hot_tail_bytes": once["hot_tail_bytes"],
            "bytes_read": passes * once["hot_tail_bytes"],
            "reads": passes * once["reads"],
            "records": passes * once["records"],
        }
    assert once["reads"] == 2 * once["records"]

    # The warm-ups meet 2, 4 and 6 definitions, each in a record of its own.
    met = 2 + 4 + 6
    records = 3 * 3 + met
    assert rows["F3"] == {
        "passes": 3,
        "definitions": 6,
        "bytes_read": 3 * EMPTY_SEGMENT + met * (RECORD + DEFINED + 250),
        "reads": 2 * records,
        "records": records,
        "definitions_decoded": met,
    }

    for name, (count, size) in SHARDS.items():
        section = 4 + count * (8 + 4 + DEFINED + size)
        snapshot = EMPTY_SNAPSHOT - 4 + count * CHECK + SERIES_TIME + MANIFEST_ENTRY + section
        payloads = -(-snapshot // PAYLOAD)
        assert rows[f"S {name}"] == {
            "checks": count,
            "definition_bytes": size,
            "definitions_section_bytes": section,
            "snapshot_bytes": snapshot,
            "payloads": payloads,
            "writes": 1 + payloads + 1,  # the segment's header, and the snapshot's end
        }
        # A restart reads the hot tail: here the segment that has every definition, and the
        # one that begins with the snapshot. Each at least once and, with its head read again,
        # under four times: how often is what the row is there to say.
        first = EMPTY_SEGMENT + count * (RECORD + DEFINED + size)
        # The series' record: its labels are in every definition.
        series = size + 200
        second = SEGMENT_HEADER + payloads * RECORD + snapshot + SNAPSHOT_END
        restart = rows[f"R {name}"]
        assert set(restart) == {"bytes_read", "reads", "records"}
        assert first + second <= restart["bytes_read"] < 4 * (first + series + second)
        assert restart["reads"] == 2 * restart["records"]


def test_every_count_is_the_same_in_another_run(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    assert _rows(monkeypatch, capsys) == _rows(monkeypatch, capsys)
