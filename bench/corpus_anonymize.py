"""Anonymizes a corpus (bench/corpus.py) so it can be committed to a public repository.

A corpus recorded on a laptop says things about the laptop: its host name,
kernel, firmware and hardware vendor, a MAC address, the port a test ran on,
and (through every timestamp) when the machine was awake and when it slept.
`anonymize` removes those and changes nothing the codec comparison measures:
sample counts, gaps, every delta between timestamps and every value except
four wall-clock gauges (below).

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
  decimals; the committed corpora were shifted in binary float before that,
  which gave `process_start_time_seconds` seventeen digits it never had
  (see docs/gotchas.md). Their float bits therefore differ from a raw
  capture. A NaN (a stale marker) and the infinities are left alone.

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
        if key == "instance":
            value = INSTANCE
        elif name == "node_uname_info" and key == "nodename":
            value = "node"
        elif (name, key) in _REDACTED_UNAME or (name == "node_dmi_info" and key not in _DMI_KEPT):
            value = REDACTED
        elif name == "node_network_info" and key == "address":
            value = macs.get(value, value)
        out.append((key, value))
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
    if "gaps" in out:
        out["gaps"] = [[keys[key], a + offset, b + offset] for key, a, b in out["gaps"]]
    if "ragged_edges" in out:
        out["ragged_edges"] = [[keys[key], kind, ms] for key, kind, ms in out["ragged_edges"]]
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
