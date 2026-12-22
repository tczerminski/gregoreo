"""bench/ingest_syncs.py: what a sync per request costs, by senders and request size.

`ingest` writes each request as a batch of its own. The other design merges
the requests that wait into one batch; its best case is every sender's request
of a round in one.

The expected figures are derived here from the layouts the codecs document,
never from what gregoreo writes. A sample of a series already defined is one
entry of 25 bytes: TYPE u8 | SERIES_ID u64 | TIMESTAMP u64 | VALUE f64. A
record is a header of 17 bytes (LENGTH u32 | CRC u32 | LSN u64 | TYPE u8) and
at most 64 KiB of entries, and has one sync. So the figures hold what the
samples cost and nothing else: the series are defined before the count
starts, no check decides, and no segment rolls.
"""

import json
from typing import Any

import pytest

from bench import ingest_syncs

SAMPLE = 1 + 8 + 8 + 8
RECORD = 4 + 4 + 8 + 1
PER_RECORD = (64 << 10) // SAMPLE
assert (SAMPLE, RECORD, PER_RECORD) == (25, 17, 2621)

# (senders, samples per request, records of one round merged): more senders,
# larger requests, and a merged round of one record, of two and of four.
CASES = [
    (1, 10, 1),
    (64, 10, 1),
    (1, 100, 1),
    (4, 100, 1),
    (1, 2000, 1),
    (2, 2000, 2),
    (4, 2000, 4),
]


def _figures(syncs: int, samples: int) -> dict[str, Any]:
    wal_bytes = samples * SAMPLE + syncs * RECORD
    # The ratios as published: rounded, but to three figures at least.
    return {
        "syncs": syncs,
        "wal_bytes": wal_bytes,
        "syncs_per_sample": pytest.approx(syncs / samples, rel=0.01),
        "wal_bytes_per_sample": pytest.approx(wal_bytes / samples, rel=0.001),
    }


@pytest.mark.parametrize(("senders", "per_request", "merged_records"), CASES)
def test_the_figures_are_the_codecs(senders: int, per_request: int, merged_records: int) -> None:
    row = ingest_syncs.measure(senders, per_request)
    requests = row["requests"]
    rounds, rest = divmod(requests, senders)
    assert rounds >= 1
    assert rest == 0  # each sender sends as many
    samples = requests * per_request
    assert row == {
        "senders": senders,
        "samples_per_request": per_request,
        "requests": requests,
        "samples": samples,
        # Every request here fits a record: one sync each, however many send.
        "one_by_one": _figures(requests, samples),
        "merged": _figures(rounds * merged_records, samples),
    }


def test_a_request_larger_than_a_record_is_more_than_one_sync() -> None:
    row = ingest_syncs.measure(1, PER_RECORD + 1)
    assert row["one_by_one"]["syncs"] == 2 * row["requests"]


def test_the_grid_is_the_published_one() -> None:
    assert ingest_syncs.SENDERS == (1, 4, 16, 64)
    assert ingest_syncs.SAMPLES_PER_REQUEST == (10, 100, 2000)


def test_main_prints_a_row_for_each_cell_of_the_grid(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    # A small grid: the published one writes some hundred thousand samples.
    # No clock is read, so a second run prints the same bytes.
    monkeypatch.setattr(ingest_syncs, "SENDERS", (1, 2))
    monkeypatch.setattr(ingest_syncs, "SAMPLES_PER_REQUEST", (10, 20))
    ingest_syncs.main()
    out = capsys.readouterr().out
    rows = json.loads(out)
    assert out == json.dumps(rows, indent=2) + "\n"
    cells = [(row["senders"], row["samples_per_request"]) for row in rows]
    assert cells == [(1, 10), (1, 20), (2, 10), (2, 20)]
    assert rows[-1] == ingest_syncs.measure(2, 20)
    ingest_syncs.main()
    assert capsys.readouterr().out == out
