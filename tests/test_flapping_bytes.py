"""What a flapping series costs, in bytes: the WAL and the audit, per edge
and per flap (a flap is a cancelled window, PENDING_ENTERED then
PENDING_CANCELLED).

Every expected size is derived here, field by field, from the layouts the
codecs document; never from what gregoreo writes. Record framing is the
same for any payload, so it cancels in the differences below: two stores
that differ only in the check, or two writes of the same store that differ
only in how many flaps they hold.
"""

import json
from collections.abc import Mapping
from pathlib import Path
from typing import Any

import pytest

from gregoreo.facts.domain import SampleAppended
from gregoreo.facts.domain.checks import Check, Samples, SeriesPhaseChanged
from gregoreo.facts.domain.checks.phases import PhaseEdge
from gregoreo.facts.infrastructure.audit_log import AUDIT
from gregoreo.facts.infrastructure.disk_medium import DiskMedium
from gregoreo.facts.infrastructure.medium import MemoryMedium
from gregoreo.facts.infrastructure.segments import base_of
from gregoreo.ingest.infrastructure.log_writer import LogWriter
from tests.stores import memory_events
from tests.test_drop_series import store_on
from tests.test_retention import Clock

NAME = "flapping"  # 8 bytes of UTF-8: n
SERIES = {"__name__": "cpu", "host": "web-1", "dc": "eu-1"}  # three labels
VERSION = 16  # a check's version: 16 hex digits

# str: u16 length | UTF-8 bytes.
STR = 2

# WAL, SERIES_PHASE_CHANGED: TYPE u8 | BACK u16 | SERIES_ID u64 | FROM u8 | TO u8
# | SINCE u64 | COUNT u32 | CHECK str | VERSION str.
WAL_EDGE = 1 + 2 + 8 + 1 + 1 + 8 + 4 + (STR + len(NAME)) + (STR + VERSION)
assert WAL_EDGE == 45 + 8

# Labels: COUNT u32, then each pair's NAME and VALUE as str.
L = 4 + sum(STR + len(k) + STR + len(v) for k, v in SERIES.items())
assert L == 4 + (2 + 8 + 2 + 3) + (2 + 4 + 2 + 5) + (2 + 2 + 2 + 4) == 42

# Audit, a sample's phase entry: the entry head SOURCE_LSN u64 | KIND u8 |
# LENGTH u32, then CHECK str | VERSION str | FROM u8 | TO u8 | CAUSE u8 |
# HAS_WINDOW u8 | TIMESTAMP u64 | SINCE u64 | COUNT u32 | LABELS | VALUE f64.
AUDIT_EDGE = (8 + 1 + 4) + (STR + len(NAME)) + (STR + VERSION) + 1 + 1 + 1 + 1 + 8 + 8 + 4 + L + 8
assert AUDIT_EDGE == 65 + 8 + L

FLAPS = 100  # 2 * 100 * (25 + 53) bytes of WAL, 2 * 100 * 115 of audit: one record each


def _check() -> Check:
    # A debounce of 3 samples: a sample above enters PENDING, the next one
    # below cancels it, so every sample is an edge and no alert ever opens.
    return Check(NAME, {"__name__": "cpu"}, 50.0, debounce=Samples(3))


class _Flapping:
    """A store fed alternating samples, one write per call, and what each
    write grew the WAL and the audit by."""

    def __init__(self, checks: list[Check]) -> None:
        self.medium = MemoryMedium()
        self.store = store_on(self.medium, Clock(1_000), checks)
        self.t = 0

    def _sizes(self) -> tuple[int, int]:
        names = self.medium.names()
        log = sum(self.medium.size(n) for n in names if n.endswith(".seg"))
        audit = self.medium.size(AUDIT) if AUDIT in names else 0
        return log, audit

    def write(self, flaps: int) -> tuple[int, int]:
        before = self._sizes()
        batch = []
        for _ in range(flaps):
            for value in (99.0, 10.0):
                self.t += 1
                batch.append((SERIES, self.t, value))
        self.store.append_batch(batch)
        after = self._sizes()
        return after[0] - before[0], after[1] - before[1]


def test_a_flap_costs_what_the_codec_says() -> None:
    flapping, quiet = _Flapping([_check()]), _Flapping([])
    try:
        # The first write defines the series: kept out of the measure.
        flapping.write(1), quiet.write(1)
        log, audit = flapping.write(FLAPS)
        quiet_log, quiet_audit = quiet.write(FLAPS)
        log2, audit2 = flapping.write(2 * FLAPS)
        # The WAL: the same samples, with and without the check, differ by
        # two phase entries a flap.
        assert log - quiet_log == FLAPS * 2 * (45 + 8) == FLAPS * 2 * WAL_EDGE
        # Twice the flaps in one write, one record's framing either way.
        assert log2 - log == FLAPS * 2 * (25 + WAL_EDGE)
        # The audit: no sample is audited, so a quiet store's stays as it is;
        # a flapping one's grows by two phase entries a flap.
        assert quiet_audit == 0
        assert audit2 - audit == FLAPS * 2 * (65 + 8 + L) == FLAPS * 2 * AUDIT_EDGE
        events = memory_events(flapping.medium)
    finally:
        flapping.store.close()
        quiet.store.close()
    # Counted from the WAL, not through any fold: an edge for every sample,
    # alternating entered and cancelled.
    samples = [e for e in events if isinstance(e.event, SampleAppended)]
    edges = [e.event for e in events if isinstance(e.event, SeriesPhaseChanged)]
    assert len(samples) == 2 * (1 + FLAPS + 2 * FLAPS)
    assert len(edges) == len(samples)
    assert [e.edge for e in edges[:2]] == [PhaseEdge.PENDING_ENTERED, PhaseEdge.PENDING_CANCELLED]
    assert {e.edge for e in edges} == {PhaseEdge.PENDING_ENTERED, PhaseEdge.PENDING_CANCELLED}


def test_the_bench_counts_an_edge_for_every_sample_of_every_series(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    # `python -m bench.flapping --series N --samples S`: pretty JSON, with
    # one edge per sample of every series (each sample alternates).
    from bench import flapping

    flapping.main(["--series", "2", "--samples", "40", "--data", str(tmp_path)])
    out = capsys.readouterr().out
    report = json.loads(out)
    assert out == json.dumps(report, indent=2) + "\n"
    assert report["edges"] == 2 * 40


# --- the bench's own figures --------------------------------------------------------

# An audit write of one sample's edge is one record: the WAL's record header
# (LENGTH u32 | CRC u32 | TYPE u8 | LSN u64: 17 bytes), then the audit's FLAG
# u8, then the entry. The bench writes one scrape a write, so with one series
# that is one edge a record.
AUDIT_RECORD = 17 + 1


def _bench(
    directory: Path, series: int, samples: int, capsys: pytest.CaptureFixture[str]
) -> dict[str, Any]:
    from bench import flapping

    flapping.main(["--series", str(series), "--samples", str(samples), "--data", str(directory)])
    report: dict[str, Any] = json.loads(capsys.readouterr().out)
    return report


def _segments(directory: Path) -> list[int]:
    """The starts of a store's segments, from their file names."""
    return sorted(int(p.name.removesuffix(".seg")) for p in (directory / "wal").glob("*.seg"))


def _per_flap_is_two_edges(figures: Mapping[str, Any]) -> None:
    # Both rounded to 3 places from the same total: at most a unit apart.
    assert figures["per_flap"] == pytest.approx(2 * figures["per_edge"], abs=0.0011)


def test_the_bench_s_seg_and_audit_bytes_per_edge_are_the_codec_s(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    # One series, no roll: two runs that differ only by 40 scrapes differ by
    # 40 edges of 53 B in the log (beyond the same samples) and by 40 audit
    # records of 115 + 18 B. Whatever both runs hold alike (the config the
    # check store records, the audit's header) cancels.
    short = _bench(tmp_path / "short", 1, 40, capsys)
    long = _bench(tmp_path / "long", 1, 80, capsys)
    for run in ("short", "long"):
        for store in ("with-check", "without-check"):
            assert len(_segments(tmp_path / run / store)) == 1  # no roll
    seg = {r: r_["seg_bytes"] for r, r_ in (("short", short), ("long", long))}
    extra = {r: seg[r]["with_check"] - seg[r]["without_check"] for r in seg}
    assert extra["long"] - extra["short"] == 40 * WAL_EDGE == 40 * 53
    audit_short, audit_long = short["audit_bytes"], long["audit_bytes"]
    assert audit_short["without_check"] == audit_long["without_check"]
    assert audit_long["with_check"] - audit_short["with_check"] == 40 * (AUDIT_EDGE + AUDIT_RECORD)
    assert AUDIT_EDGE + AUDIT_RECORD == 133
    for report in (short, long):
        assert report["edges"] == report["samples_per_series"]
        _per_flap_is_two_edges(report["seg_bytes"])
        _per_flap_is_two_edges(report["audit_bytes"])


def test_the_bench_compacts_the_closed_segments_alone(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    # 200 series a scrape: the check's store rolls every ~34 scrapes, the
    # other every ~105. Runs of 110 and 120 scrapes have the same closed
    # segments in both stores; the last 10 scrapes stay in the active one,
    # which is never compacted, so the .col figures can't change.
    first = _bench(tmp_path / "first", 200, 110, capsys)
    second = _bench(tmp_path / "second", 200, 120, capsys)
    for store in ("with-check", "without-check"):
        a, b = _segments(tmp_path / "first" / store), _segments(tmp_path / "second" / store)
        assert a == b
        assert len(a) >= 2
    assert first["col_bytes"]["with_check"] == second["col_bytes"]["with_check"]
    assert first["col_bytes"]["without_check"] == second["col_bytes"]["without_check"]
    # Its edges: those the WAL holds before the active segment, counted here.
    directory = tmp_path / "second" / "with-check"
    active = _segments(directory)[-1]
    with DiskMedium(directory, base_of, read_only=True) as medium:
        log = LogWriter(medium, full_read=True, read_only=True)
        try:
            events = list(log.recover()[1])
        finally:
            log.close()
    before = sum(isinstance(e.event, SeriesPhaseChanged) and e.lsn < active for e in events)
    col = second["col_bytes"]
    assert col["edges"] == before > 0
    # Per sample, scaled to those edges: the stores' closed segments hold
    # different numbers of samples, so raw bytes would compare unlike things.
    fs, qs = col["samples_with_check"], col["samples_without_check"]
    assert fs != qs
    extra = (col["with_check"] / fs - col["without_check"] / qs) * fs
    assert col["per_edge"] == round(extra / before, 3)
    _per_flap_is_two_edges(col)


def test_the_bench_refuses_a_data_directory_that_holds_something(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    # Kept runs never mix: a directory with anything in it is refused as a
    # usage error, before anything is written.
    (tmp_path / "note").write_text("kept")
    from bench import flapping

    with pytest.raises(SystemExit) as exit_:
        flapping.main(["--series", "1", "--samples", "4", "--data", str(tmp_path)])
    assert exit_.value.code == 2
    err = capsys.readouterr().err
    assert err.startswith("usage: python -m bench.flapping")
    assert "error:" in err
    assert "Traceback" not in err
    assert sorted(p.name for p in tmp_path.iterdir()) == ["note"]
    assert (tmp_path / "note").read_text() == "kept"


def test_the_bench_has_no_segment_size_option(capsys: pytest.CaptureFixture[str]) -> None:
    # Every published figure uses the default segments; an option nothing
    # uses is not offered.
    from bench import flapping

    with pytest.raises(SystemExit) as exit_:
        flapping.main(["--series", "1", "--samples", "4", "--segment-size", "4096"])
    assert exit_.value.code == 2
    assert "unrecognized arguments: --segment-size" in capsys.readouterr().err
