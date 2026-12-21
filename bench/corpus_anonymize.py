"""Anonymizes a corpus (bench/corpus.py) so it can be committed to a public repository.

A corpus recorded on a laptop says things about the laptop: its host name,
kernel, firmware and hardware vendor, a MAC address, the port a test ran on,
and (through every timestamp) when the machine was awake and when it slept.
`anonymize` replaces the identifiers and moves every absolute time, and
changes nothing the codec comparison measures: sample counts, gaps, every
delta between timestamps and every value except four wall-clock gauges
(below).

What it cannot remove: a committed file has a date outside itself. The
repository's history dates the commit that added a corpus, so the recording
ended before that, and with the recorded span and the gaps' offsets from the
first sample (both kept: they are data) the wall-clock times of the gaps can
be bounded from the history. The file carries no identifier and no absolute
time; the repository around it does carry a date.

Labels (what is replaced, and with what):
- `instance` on every series: `node-exporter:9100`. It held the address and an
  ephemeral port of the recording machine.
- `node_uname_info`: `nodename` becomes `node`, `release` and `version`
  become `redacted` (kernel build and date). `sysname`, `machine` and
  `domainname` say only "Linux on aarch64" and stay.
- `node_dmi_info`: every label except `__name__`, `job` and `instance`
  becomes `redacted` (BIOS, chassis, product and vendor strings).
- `node_network_info`: a real `address` becomes a locally administered MAC
  `02:00:00:00:00:NN`, numbered in the order of the sorted original
  addresses. The all-zero address (loopback and virtual devices) stays: it
  identifies nothing.

Why replace and not hash: a MAC has 48 bits, less in practice (the vendor
prefix is public), so a hash of it is brute-forced in seconds. A host name
or kernel string is guessable from a short list. A constant carries no
information at all. The cost of constants is that two series that differed
only in such a label would merge; `anonymize` refuses that (the series count
must not change) instead of producing a quieter, smaller corpus.

Time (what is shifted, and by how much):
- Every timestamp moves by one constant so the first sample of the corpus is
  at `EPOCH_MS` (2026-01-01T00:00:00Z). Every delta, and so every
  delta-of-delta, is exactly what was recorded. Options: keep the real times
  (they tell when the laptop slept), randomize each timestamp (destroys the
  deltas, the very thing the codecs are measured on), or one constant (this).
  The comparison's own replay (`corpus_compare.shift`) moves a corpus to
  "now" before use, so which fixed epoch is chosen here cannot change a
  measurement.
- `meta.collected_at` becomes `EPOCH` as an ISO string. `meta.gaps` entries
  are `[series, from_ms, to_ms]`: the two times shift by the same constant
  and the series selector is rewritten with the labels. `meta.ragged_edges`
  entries are `[series, kind, distance_ms]`: the third item is a distance,
  not a time, so it is kept as it is and only the selector is rewritten.
- The values of `node_time_seconds`, `node_boot_time_seconds`,
  `process_start_time_seconds` and `go_memstats_last_gc_time_seconds` are
  wall-clock seconds, so they shift by the same offset in seconds. (The
  last one was found by scanning the real corpora for values that look like
  an epoch time; the list is the set seen there, and a new exporter version
  may add another.) A value of 0 means "never" (no GC yet) and is kept.
  The shift is decimal (`_shift_value`), so a value keeps its number of
  decimals. The committed corpora were shifted in binary float before that,
  which left `process_start_time_seconds` one ulp off its three decimals
  (1767225592.5640001 for 1767225592.564; docs/gotchas.md). They were then
  repaired with `round_series` (below): that series is back on its three
  decimals. `node_time_seconds`, `node_boot_time_seconds` and
  `go_memstats_last_gc_time_seconds` keep the binary shift's bits, which can
  differ from what a decimal shift of the raw capture would give. A NaN (a
  stale marker) and the infinities are left alone.

The repair (`round_series`, `python -m bench corpus round`): one named series
rounded to N decimals, refused if any value is more than `MAX_REPAIR_ULPS`
from its rounded decimal, recorded in `meta.rounded`. Applied once to both
committed corpora, `process_start_time_seconds` to 3 decimals (its raw value
has at most two decimals, boot time plus jiffies; the shift by whole
milliseconds adds the third).

Everything else in `meta` (image digests are public, counts and the
interval describe the recording, not the machine) stays. A `meta` key this
module does not know is kept; `anonymize` does not guess.

Idempotent: a second run finds `instance` already replaced, the redacted
labels already constant, the MACs already numbered (02:00:00:00:00:01 sorts
and numbers to itself) and the first sample already at `EPOCH_MS`, so it
changes nothing.
"""

import math
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path

from bench.corpus import Corpus, CorpusSeries, bits_of, read_corpus, value_of, write_corpus
from bench.corpus_collect import Labels, series_key

EPOCH_MS = 1_767_225_600_000  # 2026-01-01T00:00:00Z
EPOCH = datetime.fromtimestamp(EPOCH_MS / 1000, UTC).isoformat(timespec="seconds")
INSTANCE = "node-exporter:9100"
REDACTED = "redacted"
_ZERO_MAC = "00:00:00:00:00:00"
WALL_CLOCK_SECONDS = frozenset(
    {
        "node_time_seconds",
        "node_boot_time_seconds",
        "process_start_time_seconds",
        "go_memstats_last_gc_time_seconds",
    }
)
_REDACTED_UNAME = frozenset({("node_uname_info", "release"), ("node_uname_info", "version")})
_DMI_KEPT = frozenset({"__name__", "job", "instance"})


def _first_timestamp(corpus: Corpus) -> int:
    return min(s.timestamps[0] for s in corpus.series)


def _macs(corpus: Corpus) -> dict[str, str]:
    """Each distinct real MAC address -> `02:00:00:00:00:NN`, in sorted order of the originals."""
    found = sorted(
        {
            value
            for s in corpus.series
            for name, value in s.labels
            if dict(s.labels).get("__name__") == "node_network_info"
            and name == "address"
            and value != _ZERO_MAC
        }
    )
    # Two bytes would hold 65535; node_exporter on one host has a handful.
    return {mac: f"02:00:00:00:{n >> 8:02x}:{n & 0xFF:02x}" for n, mac in enumerate(found, 1)}


def _relabel(labels: Labels, macs: dict[str, str]) -> Labels:
    name = dict(labels).get("__name__")
    out = []
    for key, value in labels:
        written = value
        if key == "instance":
            written = INSTANCE
        elif name == "node_uname_info" and key == "nodename":
            written = "node"
        elif (name, key) in _REDACTED_UNAME or (name == "node_dmi_info" and key not in _DMI_KEPT):
            written = REDACTED
        elif name == "node_network_info" and key == "address":
            written = macs.get(value, value)
        out.append((key, written))
    return tuple(out)


def _shift_value(bits: int, offset_ms: int) -> int:
    """A wall-clock value in seconds moved by `offset_ms`, as the correctly rounded exact sum.

    NaN (a stale marker), the infinities and 0 ("never") keep their bits.

    Options for the arithmetic:
    - a binary float add, `value + offset_ms / 1000` (what the committed
      corpora got): the offset in seconds is itself rounded to binary, and
      the sum of two binary fractions is rounded again, so a value with three
      decimals (1767225592.564) comes out with seventeen (1767225592.5640001).
      That adds digits a real capture never has, makes the value harder to
      compress, and in the read-back of the corpus comparison it shows up as
      a database "losing" digits the anonymizer invented;
    - a whole-second offset, so a binary add moves only the integer part:
      exact for these magnitudes, but the epoch could then only be reached
      to the second, and the timestamp shift would have to drop its
      milliseconds too;
    - decimal arithmetic (this): `repr` is the shortest decimal that reads
      back as the same double, the offset in milliseconds is an exact
      decimal, their sum is exact (fewer than 28 digits, `decimal`'s default
      precision, at these magnitudes), and `float` rounds it correctly once.
      A value with a short decimal stays short, and the result depends on
      the inputs only.
    """
    value = value_of(bits)
    if math.isnan(value) or math.isinf(value) or value == 0:
        return bits
    return bits_of(float(Decimal(repr(value)) + Decimal(offset_ms) / 1000))


def _meta(meta: dict[str, object], offset: int, keys: dict[str, str]) -> dict[str, object]:
    out = dict(meta)
    if "collected_at" in out:
        out["collected_at"] = EPOCH
    # meta is JSON (object): the recorder writes these two as lists of triples.
    if "gaps" in out:
        gaps = out["gaps"]
        assert isinstance(gaps, list)
        out["gaps"] = [[keys[key], a + offset, b + offset] for key, a, b in gaps]
    if "ragged_edges" in out:
        edges = out["ragged_edges"]
        assert isinstance(edges, list)
        out["ragged_edges"] = [[keys[key], kind, ms] for key, kind, ms in edges]
    return out


def anonymize(corpus: Corpus) -> Corpus:
    """The corpus with host-identifying labels and absolute times replaced (module docstring)."""
    if not corpus.samples():
        raise ValueError("a corpus with no samples has nothing to anonymize")
    offset = EPOCH_MS - _first_timestamp(corpus)
    macs = _macs(corpus)
    keys = {}  # old selector -> new selector, for meta
    series = []
    for s in corpus.series:
        labels = _relabel(s.labels, macs)
        keys[series_key(s.labels)] = series_key(labels)
        bits = s.bits
        if dict(s.labels).get("__name__") in WALL_CLOCK_SECONDS:
            bits = tuple(_shift_value(b, offset) for b in bits)
        series.append(CorpusSeries(labels, tuple(t + offset for t in s.timestamps), bits))
    series.sort(key=lambda s: s.labels)
    if len(set(s.labels for s in series)) != len(corpus.series):
        raise ValueError("anonymizing would merge two series into one")
    return Corpus(_meta(corpus.meta, offset, keys), tuple(series))


def anonymize_file(source: Path, target: Path) -> Corpus:
    """Read `source`, write its anonymized form to `target` (never over `source`)."""
    if target.resolve() == source.resolve():
        raise ValueError("the output must not overwrite the input")
    anonymized = anonymize(read_corpus(source))
    write_corpus(target, anonymized)
    return anonymized


# --- The repair: a series rounded back to the decimals its exporter wrote -------------
#
# The committed corpora were anonymized before `_shift_value` was decimal: the
# binary add left `process_start_time_seconds` one ulp off a three-decimal value
# (1767225592.5640001 for 1767225592.564), digits no exporter wrote. The raw
# captures are gone, so the shift cannot be redone; but the damage has a
# recognisable shape, and undoing exactly that shape is safe.
#
# Options for the repair:
# - leave the corpora as they are and count the series apart in the read-back
#   (what was done first): the comparison stays fair, but whether
#   VictoriaMetrics keeps a short decimal exactly stays an inference;
# - round every shifted series to some number of decimals: `node_time_seconds`
#   and `go_memstats_last_gc_time_seconds` carry nanoseconds, so rounding them
#   would invent a different error;
# - round one NAMED series to N decimals, and refuse if any value is further
#   than `MAX_REPAIR_ULPS` from its rounded decimal (this). A binary add of two
#   doubles rounds at most twice, so a value it damaged is within a couple of
#   ulp of the exact decimal sum; a real value that happens to have more digits
#   is nowhere near that close, and is refused instead of quietly rewritten.
MAX_REPAIR_ULPS = 2
_SIGN = 1 << 63
# Places after the point that the repair accepts. A double holds 15 to 17
# significant digits; for the wall-clock seconds this exists for (ten digits
# before the point) anything past 15 places is below one ulp already, and a
# bound keeps `Decimal.quantize` from being asked for a grid it cannot express.
_MAX_DECIMALS = 15


def _ordered(bits: int) -> int:
    """A double's bits as an integer that orders like the value (-0.0 and 0.0 both 0).

    The bit patterns of positive doubles count up with the value; negative
    ones count up with the magnitude, so they are negated. Adjacent doubles
    are then adjacent integers, and a distance in ulp is a subtraction.
    """
    return -(bits & ~_SIGN) if bits & _SIGN else bits


def _round_bits(bits: int, decimals: int) -> int:
    """The double nearest to `bits`' shortest decimal rounded to `decimals` places.

    NaN (a stale marker), the infinities and both zeros keep their bits.
    """
    value = value_of(bits)
    if math.isnan(value) or math.isinf(value) or value == 0:
        return bits
    return bits_of(float(Decimal(repr(value)).quantize(Decimal(1).scaleb(-decimals))))


def round_series(corpus: Corpus, metric: str, decimals: int) -> Corpus:
    """`corpus` with every value of the series named `metric` rounded to `decimals` places.

    Refuses (ValueError) when no series has that `__name__`, when `decimals`
    is outside 0..15, and when any value is more than `MAX_REPAIR_ULPS` from
    its rounded decimal: that value was not damaged by a binary shift, it is
    data. Nothing else changes; `meta.rounded` gains one entry, pretty-printed:

        {
          "metric": "process_start_time_seconds",
          "decimals": 3
        }

    so the file itself says it was repaired, and how. Idempotent: a rounded
    value rounds to itself, and an entry already there is not repeated.
    """
    if not 0 <= decimals <= _MAX_DECIMALS:
        raise ValueError(f"decimals must be 0 to {_MAX_DECIMALS}, not {decimals}")
    if not any(dict(s.labels).get("__name__") == metric for s in corpus.series):
        raise ValueError(f"the corpus has no series named {metric}")
    series = []
    for s in corpus.series:
        if dict(s.labels).get("__name__") != metric:
            series.append(s)
            continue
        bits = []
        for t, old in zip(s.timestamps, s.bits, strict=True):
            new = _round_bits(old, decimals)
            ulps = abs(_ordered(old) - _ordered(new))
            if ulps > MAX_REPAIR_ULPS:
                raise ValueError(
                    f"{series_key(s.labels)} at {t}: {value_of(old)!r} is {ulps} ulp from "
                    f"{value_of(new)!r}, more than {MAX_REPAIR_ULPS} ulp: a real value, "
                    "not a shift's rounding error, so it is not rounded"
                )
            bits.append(new)
        series.append(CorpusSeries(s.labels, s.timestamps, tuple(bits)))
    entry = {"metric": metric, "decimals": decimals}
    meta = dict(corpus.meta)
    earlier = meta.get("rounded", [])
    assert isinstance(earlier, list)  # meta is JSON (object); this one is a list
    rounded = list(earlier)
    if entry not in rounded:
        rounded.append(entry)
    meta["rounded"] = rounded
    return Corpus(meta, tuple(series))


def round_file(source: Path, target: Path, metric: str, decimals: int) -> tuple[Corpus, int]:
    """Read `source`, write it with `metric` rounded to `target`; (the result, values changed).

    Never over `source`: a refused or interrupted repair must leave the
    input as it was, and the caller moves the result into place.
    """
    if target.resolve() == source.resolve():
        raise ValueError("the output must not overwrite the input")
    before = read_corpus(source)
    after = round_series(before, metric, decimals)
    changed = sum(
        a != b
        for old, new in zip(before.series, after.series, strict=True)
        for a, b in zip(old.bits, new.bits, strict=True)
    )
    write_corpus(target, after)
    return after, changed
