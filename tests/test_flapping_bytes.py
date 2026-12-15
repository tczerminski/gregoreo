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

from gregoreo.domain import SampleAppended
from gregoreo.domain.checks import Samples, SeriesPhaseChanged, ThresholdCheck
from gregoreo.domain.checks.phases import PhaseEdge
from gregoreo.infrastructure.audit_log import AUDIT
from gregoreo.infrastructure.medium import MemoryMedium
from tests.stores import memory_events
from tests.test_drop_series import _store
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


def _check() -> ThresholdCheck:
    # A debounce of 3 samples: a sample above enters PENDING, the next one
    # below cancels it, so every sample is an edge and no alert ever opens.
    return ThresholdCheck(NAME, {"__name__": "cpu"}, 50.0, debounce=Samples(3))


class _Flapping:
    """A store fed alternating samples, one write per call, and what each
    write grew the WAL and the audit by."""

    def __init__(self, checks) -> None:
        self.medium = MemoryMedium()
        self.store = _store(self.medium, Clock(1_000), checks)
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


def test_a_flap_costs_what_the_codec_says():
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


def test_the_bench_counts_an_edge_for_every_sample_of_every_series(tmp_path, capsys):
    # `python -m bench.flapping --series N --samples S`: pretty JSON, with
    # one edge per sample of every series (each sample alternates).
    from bench import flapping

    flapping.main(["--series", "2", "--samples", "40", "--data", str(tmp_path)])
    out = capsys.readouterr().out
    report = json.loads(out)
    assert out == json.dumps(report, indent=2) + "\n"
    assert report["edges"] == 2 * 40
