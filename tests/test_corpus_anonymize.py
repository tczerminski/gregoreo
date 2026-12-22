"""The corpus anonymizer: every label rule, the time shift, and that nothing else moves.

The synthetic corpus holds every leaking series node_exporter has and the
wall-clock gauges, so each rule has an input that would fail without it.
"""

import json
import math
import subprocess
import sys
from decimal import Decimal
from pathlib import Path

import pytest

from bench.corpus import Corpus, CorpusSeries, bits_of, read_corpus, value_of, write_corpus
from bench.corpus_anonymize import (
    EPOCH,
    EPOCH_MS,
    INSTANCE,
    REDACTED,
    anonymize,
    anonymize_file,
    round_file,
    round_series,
)
from bench.corpus_collect import series_key

REAL = "host.containers.internal:37857"
START = 1_797_109_151_376
STALE = 0x7FF0000000000002


def labels(name: str, **rest: str) -> tuple[tuple[str, str], ...]:
    return tuple(sorted({"__name__": name, "instance": REAL, "job": "node", **rest}.items()))


def make(name: str, times: list[int], values: list[float], **rest: str) -> CorpusSeries:
    return CorpusSeries(labels(name, **rest), tuple(times), tuple(bits_of(v) for v in values))


def raw() -> Corpus:
    t = [START, START + 15_000, START + 30_001, START + 45_000]
    clock = [(START + x) / 1000 for x in (0, 15_000, 30_001, 45_000)]
    series = [
        make("up", t, [1.0, 1.0, 0.0, -0.0]),
        make("node_time_seconds", t, clock),
        make("node_boot_time_seconds", t, [1.79e9] * 4),
        make("go_memstats_last_gc_time_seconds", t, [0.0, 1.797e9, 1.797e9, 1.797e9]),
        make("process_start_time_seconds", t, [1.797e9, 1.797e9, 1.797e9, 1.797e9]),
        make(
            "node_uname_info",
            t,
            [1.0] * 4,
            domainname="(none)",
            machine="aarch64",
            nodename="7e17680e0ff8",
            release="6.12.13-200.fc41.aarch64",
            sysname="Linux",
            version="#1 SMP PREEMPT_DYNAMIC Sat Feb  8 20:30:50 UTC 2025",
        ),
        make(
            "node_dmi_info",
            t,
            [1.0] * 4,
            bios_vendor="Apple",
            product_name="Apple Virtualization Generic Platform",
            system_vendor="Apple Inc.",
        ),
        make("node_network_info", t, [1.0] * 4, address="4a:0d:f4:d4:bb:5d", device="eth0"),
        make("node_network_info", t, [1.0] * 4, address="3a:00:00:00:00:09", device="eth1"),
        make("node_network_info", t, [1.0] * 4, address="00:00:00:00:00:00", device="lo"),
        # A wall-clock gauge that ended in a stale marker.
        CorpusSeries(
            labels("node_time_seconds", device="x"),
            (START, START + 15_000),
            (bits_of(1.797e9), STALE),
        ),
    ]
    series.sort(key=lambda s: s.labels)
    gap_key = series_key(next(s for s in series if dict(s.labels)["__name__"] == "up").labels)
    meta = {
        "interval_s": 15,
        "collected_at": "2026-12-12T20:59:00+00:00",
        "node_exporter_image": "docker.io/prom/node-exporter:v1.13.1@sha256:abc",
        "duplicates": 0,
        "gaps": [[gap_key, START + 15_000, START + 30_001]],
        "ragged_edges": [[gap_key, "starts late", 123_456]],
    }
    return Corpus(meta, tuple(series))


def by_name(corpus: Corpus, name: str) -> list[CorpusSeries]:
    return [s for s in corpus.series if dict(s.labels)["__name__"] == name]


def test_instance_is_replaced_on_every_series() -> None:
    out = anonymize(raw())
    assert {dict(s.labels)["instance"] for s in out.series} == {INSTANCE}


def test_uname_keeps_what_is_public_and_hides_the_rest() -> None:
    (uname,) = by_name(anonymize(raw()), "node_uname_info")
    assert dict(uname.labels) == {
        "__name__": "node_uname_info",
        "domainname": "(none)",
        "instance": INSTANCE,
        "job": "node",
        "machine": "aarch64",
        "nodename": "node",
        "release": REDACTED,
        "sysname": "Linux",
        "version": REDACTED,
    }


def test_dmi_keeps_only_name_job_and_instance() -> None:
    (dmi,) = by_name(anonymize(raw()), "node_dmi_info")
    assert dict(dmi.labels) == {
        "__name__": "node_dmi_info",
        "bios_vendor": REDACTED,
        "instance": INSTANCE,
        "job": "node",
        "product_name": REDACTED,
        "system_vendor": REDACTED,
    }


def test_macs_are_numbered_in_the_order_of_the_originals_and_zero_stays() -> None:
    out = anonymize(raw())
    addresses = {
        dict(s.labels)["device"]: dict(s.labels)["address"]
        for s in by_name(out, "node_network_info")
    }
    # 3a:... sorts before 4a:..., so eth1 is number 1 and eth0 number 2.
    assert addresses == {
        "eth1": "02:00:00:00:00:01",
        "eth0": "02:00:00:00:00:02",
        "lo": "00:00:00:00:00:00",
    }


def test_only_the_named_series_have_their_labels_touched() -> None:
    before = {dict(s.labels)["__name__"] for s in raw().series}
    (up,) = by_name(anonymize(raw()), "up")
    assert dict(up.labels) == {"__name__": "up", "instance": INSTANCE, "job": "node"}
    assert before == {dict(s.labels)["__name__"] for s in anonymize(raw()).series}


def test_first_sample_is_at_the_epoch_and_every_delta_is_kept() -> None:
    before, after = raw(), anonymize(raw())
    assert min(s.timestamps[0] for s in after.series) == EPOCH_MS == 1_767_225_600_000
    offset = EPOCH_MS - START
    originals = {s.labels: s for s in before.series}
    for s in after.series:
        assert len(s.timestamps) == len(s.bits)
    got = sorted(t for s in after.series for t in s.timestamps)
    want = sorted(t + offset for s in before.series for t in s.timestamps)
    assert got == want
    assert originals  # the corpus was not empty


def test_series_and_sample_counts_are_unchanged() -> None:
    before, after = raw(), anonymize(raw())
    assert len(after.series) == len(before.series)
    assert after.samples() == before.samples()


def test_ordinary_values_are_bit_identical() -> None:
    before, after = raw(), anonymize(raw())
    (up_before,) = by_name(before, "up")
    (up_after,) = by_name(after, "up")
    assert up_after.bits == up_before.bits
    assert up_after.bits[-1] == bits_of(-0.0)


def test_wall_clock_gauges_shift_by_the_offset_in_seconds() -> None:
    offset = Decimal(EPOCH_MS - START) / 1000
    after = anonymize(raw())
    for name, first in (
        ("node_boot_time_seconds", 1.79e9),
        ("process_start_time_seconds", 1.797e9),
    ):
        (s,) = by_name(after, name)
        assert [value_of(b) for b in s.bits] == [float(Decimal(repr(first)) + offset)] * 4
    node_time = next(s for s in by_name(after, "node_time_seconds") if len(s.timestamps) == 4)
    # node_time_seconds tracks the sample timestamp, so it still does after the shift.
    for t, bits in zip(node_time.timestamps, node_time.bits, strict=True):
        assert value_of(bits) == pytest.approx(t / 1000, abs=1e-3)


def shifted_boot_time(bits: int, offset_ms: int) -> int:
    """The bits of a wall-clock gauge's value once a corpus whose first sample
    is `offset_ms` before the epoch is anonymized."""
    gauge = CorpusSeries(labels("node_boot_time_seconds"), (EPOCH_MS - offset_ms,), (bits,))
    [series] = anonymize(Corpus({}, (gauge,))).series
    assert series.timestamps == (EPOCH_MS,)
    [moved] = series.bits
    return moved


def test_a_wall_clock_shift_keeps_a_short_decimal_short() -> None:
    # Seconds with three decimals (a start time: boot time in ms plus jiffies).
    # A binary float add gives 1767225592.5640001; the exact sum is .564.
    value, offset_ms = 1797177592.564, -29_951_992_000 + 1
    shifted = value_of(shifted_boot_time(bits_of(value), offset_ms))
    assert repr(shifted) == "1767225600.565"
    assert repr(value + offset_ms / 1000) != repr(shifted)  # what the binary add would do
    # Deterministic: the same inputs, the same bits.
    assert shifted_boot_time(bits_of(value), offset_ms) == bits_of(shifted)


def test_a_wall_clock_shift_takes_its_offset_as_an_exact_decimal() -> None:
    # The offset in seconds, rounded to binary before a decimal sum, is off by
    # up to 2e-9: enough here, where .574 lies that near the middle of two
    # doubles, to round to the next one, 1767225600.5740001.
    value, offset_ms = 1797177592.564, -29_951_991_990
    assert float(Decimal(repr(value)) + Decimal(offset_ms / 1000)) == 1767225600.5740001
    assert repr(value_of(shifted_boot_time(bits_of(value), offset_ms))) == "1767225600.574"


@pytest.mark.parametrize("value", [math.nan, math.inf, -math.inf, 0.0, -0.0])
def test_a_wall_clock_shift_leaves_nan_infinities_and_zero_alone(value: float) -> None:
    assert shifted_boot_time(bits_of(value), 123_456) == bits_of(value)
    assert shifted_boot_time(STALE, 123_456) == STALE


def test_a_zero_wall_clock_gauge_means_never_and_stays_zero() -> None:
    (gc,) = by_name(anonymize(raw()), "go_memstats_last_gc_time_seconds")
    assert value_of(gc.bits[0]) == 0.0
    assert value_of(gc.bits[1]) == pytest.approx(1.797e9 + (EPOCH_MS - START) / 1000)


def test_a_stale_marker_in_a_wall_clock_gauge_keeps_its_bits() -> None:
    stale = next(s for s in by_name(anonymize(raw()), "node_time_seconds") if len(s.bits) == 2)
    assert stale.bits[1] == STALE


def test_meta_times_and_selectors_follow() -> None:
    before, after = raw(), anonymize(raw())
    offset = EPOCH_MS - START
    (up,) = by_name(after, "up")
    assert after.meta["collected_at"] == EPOCH == "2026-01-01T00:00:00+00:00"
    assert after.meta["gaps"] == [
        [series_key(up.labels), START + 15_000 + offset, START + 30_001 + offset]
    ]
    # A ragged edge's last item is a distance, not a time: it is not shifted.
    assert after.meta["ragged_edges"] == [[series_key(up.labels), "starts late", 123_456]]
    for key in ("interval_s", "node_exporter_image", "duplicates"):
        assert after.meta[key] == before.meta[key]


def test_meta_without_gaps_or_times_passes_through() -> None:
    corpus = Corpus({"interval_s": 1, "extra": [1, 2]}, raw().series)
    assert anonymize(corpus).meta == {"interval_s": 1, "extra": [1, 2]}


def test_nothing_identifying_is_left_in_the_serialized_corpus(tmp_path: Path) -> None:
    out = tmp_path / "out.jsonl.zst"
    write_corpus(out, anonymize(raw()))
    text = json.dumps(read_corpus(out).meta) + repr(read_corpus(out).series)
    for secret in (
        "host.containers",
        "37857",
        "7e17680e0ff8",
        "fc41",
        "4a:0d:f4",
        "Apple",
        "2025",
        "2026-12-12",
    ):
        assert secret not in text


def test_deterministic_and_idempotent(tmp_path: Path) -> None:
    once = anonymize(raw())
    assert anonymize(raw()) == once
    assert anonymize(once) == once
    a, b = tmp_path / "a", tmp_path / "b"
    write_corpus(a, once)
    write_corpus(b, anonymize(raw()))
    assert a.read_bytes() == b.read_bytes()


def test_the_output_passes_read_corpus(tmp_path: Path) -> None:
    path = tmp_path / "out"
    write_corpus(path, anonymize(raw()))
    assert read_corpus(path) == anonymize(raw())


def test_series_that_would_merge_are_refused() -> None:
    # Two series that differ only in `instance` become one.
    a = make("up", [START], [1.0])
    b = CorpusSeries(
        (*labels("up")[:1], ("instance", "other:1"), *labels("up")[2:]), (START,), (0,)
    )
    with pytest.raises(ValueError, match="merge"):
        anonymize(Corpus({}, tuple(sorted((a, b), key=lambda s: s.labels))))


def test_a_corpus_without_samples_is_refused() -> None:
    with pytest.raises(ValueError, match="no samples"):
        anonymize(Corpus({}, ()))


def test_anonymize_file_refuses_to_overwrite_its_input(tmp_path: Path) -> None:
    path = tmp_path / "in"
    write_corpus(path, raw())
    with pytest.raises(ValueError, match="overwrite"):
        anonymize_file(path, path)


def test_cli(tmp_path: Path) -> None:
    source, target = tmp_path / "in", tmp_path / "out"
    write_corpus(source, raw())
    run = subprocess.run(
        [sys.executable, "-m", "bench", "corpus", "anonymize", str(source), str(target)],
        capture_output=True,
        text=True,
        check=False,
    )
    assert run.returncode == 0
    assert "11 series, 42 samples" in run.stdout
    assert read_corpus(target) == anonymize(raw())
    bad = subprocess.run(
        [sys.executable, "-m", "bench", "corpus", "anonymize", str(tmp_path / "none"), str(target)],
        capture_output=True,
        text=True,
        check=False,
    )
    assert bad.returncode == 2


# --- The repair: a named series rounded back to the decimals its exporter wrote ---------


def start_corpus(values: list[float]) -> Corpus:
    t = [START + 15_000 * i for i in range(len(values))]
    return Corpus(
        {"interval_s": 15},
        (
            make("process_start_time_seconds", t, values),
            make("up", t, [1.0] * len(values)),
        ),
    )


def test_round_series_takes_a_binary_shifted_value_back_to_its_decimals() -> None:
    # 1767225592.5640001 is what the committed corpora hold: one ulp above .564.
    damaged = 1767225592.5640001
    assert damaged == value_of(bits_of(1767225592.564) + 1)
    repaired = round_series(
        start_corpus([damaged, 1767225592.564]), "process_start_time_seconds", 3
    )
    (s,) = by_name(repaired, "process_start_time_seconds")
    assert [repr(value_of(b)) for b in s.bits] == ["1767225592.564", "1767225592.564"]


def test_round_series_changes_nothing_but_the_named_series() -> None:
    before = start_corpus([1767225592.5640001, 1767225593.7450001])
    after = round_series(before, "process_start_time_seconds", 3)
    assert by_name(after, "up") == by_name(before, "up")
    (a,), (b,) = (
        by_name(after, "process_start_time_seconds"),
        by_name(before, "process_start_time_seconds"),
    )
    assert (a.labels, a.timestamps) == (b.labels, b.timestamps)


def test_round_series_records_what_it_did_in_meta_once() -> None:
    once = round_series(start_corpus([1767225592.5640001]), "process_start_time_seconds", 3)
    assert once.meta["rounded"] == [{"metric": "process_start_time_seconds", "decimals": 3}]
    assert once.meta["interval_s"] == 15
    # Idempotent: a second run finds every value already short and the entry already there.
    assert round_series(once, "process_start_time_seconds", 3) == once


def test_round_series_refuses_a_value_further_than_two_ulp_from_its_rounded_decimal() -> None:
    # 1767225592.5641 is 0.0001 from .564: a real value, not a shift's error.
    with pytest.raises(ValueError, match=r"1767225592\.5641.*ulp"):
        round_series(start_corpus([1767225592.5641]), "process_start_time_seconds", 3)


def test_round_series_accepts_two_ulp_and_refuses_three() -> None:
    base = bits_of(1767225592.564)
    two, three = value_of(base + 2), value_of(base + 3)
    (s,) = by_name(
        round_series(start_corpus([two]), "process_start_time_seconds", 3),
        "process_start_time_seconds",
    )
    assert value_of(s.bits[0]) == 1767225592.564
    with pytest.raises(ValueError, match="3 ulp"):
        round_series(start_corpus([three]), "process_start_time_seconds", 3)


def test_round_series_measures_ulps_below_zero_and_across_it() -> None:
    # Negative values order their bits the other way round; the distance is still in ulps.
    below = value_of(bits_of(-0.001) + 1)  # one ulp further from zero than -0.001
    (s,) = by_name(
        round_series(start_corpus([below]), "process_start_time_seconds", 3),
        "process_start_time_seconds",
    )
    assert value_of(s.bits[0]) == -0.001
    # The smallest subnormal rounds to 0.0: one ulp away, across nothing.
    tiny = value_of(1)
    (s,) = by_name(
        round_series(start_corpus([tiny, -tiny]), "process_start_time_seconds", 3),
        "process_start_time_seconds",
    )
    assert [value_of(b) for b in s.bits] == [0.0, 0.0]


@pytest.mark.parametrize("value", [math.nan, math.inf, -math.inf, 0.0, -0.0])
def test_round_series_leaves_nan_infinities_and_zeros_alone(value: float) -> None:
    (s,) = by_name(
        round_series(start_corpus([value]), "process_start_time_seconds", 3),
        "process_start_time_seconds",
    )
    assert s.bits == (bits_of(value),)
    (s,) = by_name(
        round_series(
            Corpus({}, (CorpusSeries(labels("process_start_time_seconds"), (START,), (STALE,)),)),
            "process_start_time_seconds",
            3,
        ),
        "process_start_time_seconds",
    )
    assert s.bits == (STALE,)


def test_round_series_refuses_a_metric_the_corpus_does_not_hold() -> None:
    # A typo would otherwise "repair" nothing and say nothing.
    with pytest.raises(ValueError, match="no series named process_start_time"):
        round_series(start_corpus([1.5]), "process_start_time", 3)


@pytest.mark.parametrize("decimals", [-1, 16])
def test_round_series_refuses_decimals_outside_what_a_double_can_hold(decimals: int) -> None:
    with pytest.raises(ValueError, match="decimals"):
        round_series(start_corpus([1.5]), "process_start_time_seconds", decimals)


def test_round_file_refuses_to_overwrite_its_input(tmp_path: Path) -> None:
    path = tmp_path / "in"
    write_corpus(path, start_corpus([1.5]))
    with pytest.raises(ValueError, match="overwrite"):
        round_file(path, path, "process_start_time_seconds", 3)


def test_round_cli(tmp_path: Path) -> None:
    source, target = tmp_path / "in", tmp_path / "out"
    write_corpus(source, start_corpus([1767225592.5640001]))
    argv = [sys.executable, "-m", "bench", "corpus", "round", str(source), str(target)]
    run = subprocess.run(
        [*argv, "--metric", "process_start_time_seconds", "--decimals", "3"],
        capture_output=True,
        text=True,
        check=False,
    )
    assert run.returncode == 0, run.stderr
    assert "1 values of process_start_time_seconds changed" in run.stdout
    expected = round_series(start_corpus([1767225592.5640001]), "process_start_time_seconds", 3)
    assert read_corpus(target) == expected
    bad = subprocess.run(
        [*argv, "--metric", "no_such_metric", "--decimals", "3"],
        capture_output=True,
        text=True,
        check=False,
    )
    assert bad.returncode == 2
    assert "no series named no_such_metric" in bad.stderr
