"""The corpus: real samples in a neutral, bit-exact file, for codec comparisons.

A corpus is what a Prometheus sent over some hours, kept so the same samples
can be replayed into gregoreo and into VictoriaMetrics and the compressed
sizes compared on identical input (docs/adr/0041-codec-corpus.md).
This module is only the file format: no recording, no replay.

Layout: one zstd frame of UTF-8 JSON lines.

    {"corpus": 1, "meta": {...}}
    {"labels": {"__name__": "up", ...}, "t": [1000, 16000], "v": ["3ff0000000000000", ...]}

Those two lines are the wire format: one JSON object per line, as written.
The same two records, pretty-printed only for reading here:

    {
      "corpus": 1,
      "meta": {
        "interval_s": 15
      }
    }
    {
      "labels": {
        "__name__": "up",
        "instance": "node-exporter:9100",
        "job": "node"
      },
      "t": [
        1000,
        16000
      ],
      "v": [
        "3ff0000000000000",
        "3ff0000000000000"
      ]
    }

Line 1 is the header; every other line is one series, labels sorted by
name, series sorted by their labels. `t` are int64 milliseconds, strictly
increasing. `v` are the float64 bit patterns as 16 lowercase hex digits.

Why hex bit patterns and not JSON numbers: a stale marker is a NaN with one
exact payload (0x7FF0000000000002), and Prometheus tells it from an
ordinary NaN by those bits. JSON has no NaN, and a decimal float would
round-trip the value but could lose the payload or the sign of -0.0. A
codec comparison that quietly rewrote the input would measure the wrong
thing, so the bits are the data.

Options considered for the container:
- JSON lines in zstd (this): neutral (no gregoreo format in the way of
  VictoriaMetrics' side), readable with the standard library alone
  (`compression.zstd` and `json`), readable by the Rust port with two
  common crates, and `zstd -dc corpus | head` shows it to a human. Costs
  size: hex doubles the value bytes before zstd, and zstd claws most of
  that back. The corpus is input, not something whose size is measured.
- A binary layout (varints, fixed 8-byte values): smaller and faster to
  read, but it is a second format to specify, port and fuzz, and a hex
  dump is the only way to look inside. Speed of reading is not what the
  comparison is about.
- gregoreo's own WAL or `.col` format: rejected on principle. The corpus
  is the input of the comparison and the codec under test is a party to
  it; feeding the codec its own output format would let a codec bug hide
  in the corpus. It would also tie the file to a format that is allowed to
  change (ADR 0040).

Meant to be read from Rust too (the Rust port of gregoreo takes this
corpus as the input of its codec and as the shared input of the
Rust-against-Python differential tests): zstd and JSON lines are a
`zstd` crate and `serde_json` away, with no format of ours to port first.
That is part of why JSON lines won over a binary layout: the second reader
is about thirty lines, not a specification. A label is therefore a str that
UTF-8 can encode (a Rust `String` cannot hold a lone surrogate), and the
reader refuses any other.

`corpus_digest` is how two readers show they read the same corpus: each
computes the sha256 of this byte layout over what it parsed and the
digests must be equal. All integers are little-endian. The series are
taken in file order, `meta` is left out (it describes the recording, not
the samples), and for each series the layout is

    u32 label count, then per label (in sorted order):
        u32 name byte length, name UTF-8 bytes,
        u32 value byte length, value UTF-8 bytes
    u32 sample count
    sample count times i64  timestamp
    sample count times u64  value bits

with no separators and no framing beyond that; the digest is the lowercase
hex of the sha256.

`meta` holds JSON-native values only (what was recorded, when, from where).
JSON has no tuples, so a tuple in `meta` comes back as a list; that is the
caller's to know, and the tests draw JSON-native meta.

The rules a reader in any language must enforce (this one does, and
refuses with `CorpusError`; a reader that is laxer reads a corpus this one
would refuse, and the digests then stop meaning "the same corpus"):
- one complete zstd frame and nothing after it; every line, the last too,
  ends with "\n"; the file holds at least the header line;
- the header has exactly the keys `corpus` (the integer 1) and `meta` (an
  object); a series line has exactly `labels`, `t` and `v`;
- no JSON object repeats a key (serde_json's `Value` silently keeps the
  last one, so a Rust reader needs its own check, for example a
  deserializer that errors on duplicates); no NaN or Infinity;
- label names are strictly increasing in byte order (so no name repeats);
  series are strictly increasing by their sorted (name, value) pairs,
  compared pair by pair and byte-wise, so a series with no labels sorts
  first and no series repeats. Byte order and Python's code point order
  agree because strings with lone surrogates are refused, which is a second
  reason for refusing them;
- every string, in labels and in `meta` (keys too), is valid Unicode text
  (no lone surrogate escape: serde_json rejects them, so a header with one
  would be unreadable from Rust); `meta` nests at most `_META_DEPTH` deep
  (serde_json's own limit is 128);
- a series has at least one sample, `t` and `v` equal in length, `t`
  strictly increasing int64 (JSON integers, not floats), `v` strings of
  exactly 16 lowercase hex digits;
- the digest of a corpus without series is the sha256 of no bytes
  (e3b0c442...b855): the layout has no header and no series count.

The reader refuses every deviation with `CorpusError`, and the writer
refuses exactly what the reader would refuse (it also refuses a little
more: the writer takes Python objects, and what JSON would silently turn
into something else, such as an int key into a string, is refused rather
than rewritten). A bad corpus is therefore never written: it would
otherwise be found hours later, at replay, far from the recorder that made
it. Which exceptions can still escape the reader: `OSError` for a path
that cannot be read (a missing file is a caller's mistake, not a damaged
corpus) and `MemoryError` on a machine too small for a corpus of at most
`_MAX_EXPANDED` bytes. The expanded size is capped because a few
kilobytes of zstd can expand to gigabytes; the cap is generous (real
corpora are hundreds of megabytes) and is an upper bound on memory, not a
promise that a corpus that size fits. The fuzz tests hold the reader to
"a Corpus or CorpusError" for everything else.
"""

import hashlib
import json
import math
import struct
from compression import zstd
from dataclasses import dataclass
from itertools import pairwise
from pathlib import Path

CORPUS_VERSION = 1

_INT64_MIN = -(1 << 63)
_INT64_MAX = (1 << 63) - 1
_U64_MAX = (1 << 64) - 1
_HEX_DIGITS = frozenset("0123456789abcdef")
_VALUE_WIDTH = 16  # hex digits of one u64
# Options for bounding what a frame may expand to: none (a zstd bomb takes
# the machine), a small cap (refuses real corpora, which are hundreds of MB),
# or a generous one (this): it still stops the bomb before it is allocated
# and is a number to raise on the day a corpus outgrows it.
_MAX_EXPANDED = 4 << 30
# serde_json's recursion limit is 128; a meta nested deeper than this is
# refused so that every reader can read it (and Python's json never reaches
# its own recursion limit).
_META_DEPTH = 100


class CorpusError(ValueError):
    """A corpus file (or a corpus about to be written) breaks the format."""


@dataclass(frozen=True)
class CorpusSeries:
    """One series: sorted labels, and its samples as parallel tuples.

    `bits` are float64 bit patterns as u64 integers, not floats, so NaN
    payloads and the sign of zero survive (see the module docstring).
    """

    labels: tuple[tuple[str, str], ...]
    timestamps: tuple[int, ...]
    bits: tuple[int, ...]


@dataclass(frozen=True)
class Corpus:
    meta: dict[str, object]
    series: tuple[CorpusSeries, ...]

    def samples(self) -> int:
        return sum(len(s.timestamps) for s in self.series)


def value_of(bits: int) -> float:
    """The float64 whose IEEE 754 bit pattern is `bits`."""
    value: float = struct.unpack("<d", struct.pack("<Q", bits))[0]
    return value


def bits_of(value: float) -> int:
    """The IEEE 754 bit pattern of a float64, as a u64."""
    bits: int = struct.unpack("<Q", struct.pack("<d", value))[0]
    return bits


def corpus_digest(corpus: Corpus) -> str:
    """The sha256 (hex) of the canonical layout in the module docstring.

    Why: the corpus is read by Python and by Rust, and "both read it
    correctly" is only a claim until something compares them. Two readers
    that parsed the same samples produce the same digest, so one short
    string in a test on each side replaces shipping the whole corpus
    through both languages' assertions. The layout is explicit bytes, not
    a hash of Python objects or of the JSON text, because neither survives
    leaving Python (JSON text varies in whitespace and key order).
    """
    h = hashlib.sha256()
    for series in corpus.series:
        h.update(struct.pack("<I", len(series.labels)))
        for name, value in series.labels:
            for text in (name, value):
                raw = text.encode("utf-8")
                h.update(struct.pack("<I", len(raw)))
                h.update(raw)
        n = len(series.timestamps)
        h.update(struct.pack("<I", n))
        h.update(struct.pack(f"<{n}q", *series.timestamps))
        h.update(struct.pack(f"<{n}Q", *series.bits))
    return h.hexdigest()


def _check_series(series: CorpusSeries, previous: CorpusSeries | None) -> None:
    """Raise CorpusError if `series` breaks the format, given the series before it.

    One function for the reader and the writer: the two may never disagree
    about what a valid series is.
    """
    names = [name for name, _ in series.labels]
    for text in (x for pair in series.labels for x in pair):
        _check_text(text, "label")
    if names != sorted(set(names)):
        raise CorpusError(f"labels are not sorted by name, or a name repeats: {names!r}")
    if previous is not None and not previous.labels < series.labels:
        raise CorpusError(f"series out of order or duplicated at {series.labels!r}")
    if len(series.timestamps) != len(series.bits):
        raise CorpusError(
            f"t and v differ in length ({len(series.timestamps)} and {len(series.bits)}) "
            f"in {series.labels!r}"
        )
    if not series.timestamps:
        raise CorpusError(f"empty series {series.labels!r}")
    for t in series.timestamps:
        if type(t) is not int or not _INT64_MIN <= t <= _INT64_MAX:
            raise CorpusError(f"timestamp {t!r} is not an int64 in {series.labels!r}")
    if any(b <= a for a, b in pairwise(series.timestamps)):
        raise CorpusError(f"timestamps must strictly increase in {series.labels!r}")
    for bits in series.bits:
        if type(bits) is not int or not 0 <= bits <= _U64_MAX:
            raise CorpusError(f"value {bits!r} is not a u64 in {series.labels!r}")


def _check_meta(meta: object) -> None:
    """Raise CorpusError unless `meta` is what every reader can read back unchanged.

    Shared by the writer and the reader. Iterative on purpose: a recursive
    walk would hit Python's recursion limit on exactly the input it exists
    to refuse.
    """
    if not isinstance(meta, dict):
        raise CorpusError("meta must be an object")
    stack: list[tuple[object, int]] = [(meta, 1)]
    while stack:
        node, depth = stack.pop()
        if depth > _META_DEPTH:
            raise CorpusError(f"meta is nested deeper than {_META_DEPTH}")
        if isinstance(node, dict):
            for key, child in node.items():
                _check_text(key, "meta key")
                stack.append((child, depth + 1))
        elif isinstance(node, (list, tuple)):
            stack.extend((child, depth + 1) for child in node)
        elif isinstance(node, str):
            _check_text(node, "meta string")
        elif type(node) is float:
            if not math.isfinite(node):
                raise CorpusError("meta holds NaN or Infinity, which is not JSON")
        elif node is not None and type(node) not in (bool, int):
            raise CorpusError(f"meta holds a {type(node).__name__}, which is not JSON-native")


def _check_text(text: object, what: str) -> None:
    if not isinstance(text, str):
        raise CorpusError(f"a {what} must be a string, not {type(text).__name__}: {text!r}")
    try:
        text.encode("utf-8")
    except UnicodeEncodeError as e:  # a lone surrogate
        raise CorpusError(f"a {what} is not valid UTF-8 text: {e}") from e


def _dumps(obj: object) -> str:
    # ensure_ascii: every non-ASCII character goes out as a \uXXXX escape,
    # so the file is ASCII, which is valid UTF-8 for the readers of other
    # languages whatever a label holds. It does not make a lone surrogate
    # writable: `_check_text` has refused one before this runs, because the
    # reader refuses it (serde_json cannot read one into a String).
    # allow_nan=False: the reader refuses NaN and Infinity (not JSON), so the
    # writer must too.
    try:
        return json.dumps(obj, ensure_ascii=True, allow_nan=False, separators=(",", ":"))
    except ValueError as e:  # e.g. an int with more than 4300 digits
        raise CorpusError(f"not representable as JSON: {e}") from e


def write_corpus(path: Path, corpus: Corpus) -> None:
    """Write `corpus` to `path`, refusing with CorpusError what read_corpus would refuse."""
    _check_meta(corpus.meta)
    previous = None
    for series in corpus.series:
        _check_series(series, previous)
        previous = series
    lines = [_dumps({"corpus": CORPUS_VERSION, "meta": corpus.meta})]
    for series in corpus.series:
        lines.append(
            _dumps(
                {
                    "labels": dict(series.labels),
                    "t": list(series.timestamps),
                    "v": [f"{bits:016x}" for bits in series.bits],
                }
            )
        )
    path.write_bytes(zstd.compress(("\n".join(lines) + "\n").encode("ascii")))


def _object(pairs: list[tuple[str, object]]) -> dict[str, object]:
    # json.loads keeps the last of two equal keys; for a labels object that
    # would silently drop a label, so a repeated key is refused.
    keys = [k for k, _ in pairs]
    if len(set(keys)) != len(keys):
        raise CorpusError(f"a JSON object repeats a key: {keys!r}")
    return dict(pairs)


def _refuse_constant(name: str) -> object:
    raise CorpusError(f"{name} is not JSON")


def _parse(line: bytes) -> object:
    try:
        return json.loads(
            line.decode("utf-8"), object_pairs_hook=_object, parse_constant=_refuse_constant
        )
    except UnicodeDecodeError as e:
        raise CorpusError(f"a line is not UTF-8: {e}") from e
    except (ValueError, RecursionError) as e:  # JSONDecodeError is a ValueError
        if isinstance(e, CorpusError):
            raise
        raise CorpusError(f"a line is not JSON: {e}") from e


def _decompress(data: bytes) -> bytes:
    # One frame, all of it: a truncated frame or bytes after the end of the
    # frame mean the file was cut or appended to, and a half-read corpus
    # would make a codec comparison quietly smaller than it should be.
    decompressor = zstd.ZstdDecompressor()
    try:
        out = decompressor.decompress(data, max_length=_MAX_EXPANDED + 1)
    except zstd.ZstdError as e:
        raise CorpusError(f"not a zstd frame: {e}") from e
    if len(out) > _MAX_EXPANDED:
        raise CorpusError(f"the frame expands to more than {_MAX_EXPANDED} bytes")
    if not decompressor.eof or decompressor.unused_data:
        raise CorpusError("zstd frame is truncated or followed by other bytes")
    return out


def _series_from(obj: object) -> CorpusSeries:
    if not isinstance(obj, dict) or set(obj) != {"labels", "t", "v"}:
        raise CorpusError("a series line must be an object with exactly labels, t and v")
    labels, timestamps, values = obj["labels"], obj["t"], obj["v"]
    if not isinstance(labels, dict):
        raise CorpusError("labels must be an object")
    if not isinstance(timestamps, list) or not isinstance(values, list):
        raise CorpusError("t and v must be arrays")
    bits = []
    for text in values:
        # Exactly 16 lowercase digits: one spelling per value, so the same
        # corpus is the same bytes, and int(x, 16) leniency (spaces, "0x",
        # underscores, signs) can never let a malformed value in.
        if (
            not isinstance(text, str)
            or len(text) != _VALUE_WIDTH
            or not _HEX_DIGITS.issuperset(text)
        ):
            raise CorpusError(f"value {text!r} is not 16 lowercase hex digits")
        bits.append(int(text, 16))
    return CorpusSeries(tuple(labels.items()), tuple(timestamps), tuple(bits))


def read_corpus(path: Path) -> Corpus:
    """Read a corpus; raise CorpusError on anything that is not a valid one."""
    lines = _decompress(path.read_bytes()).split(b"\n")
    if lines[-1] != b"":
        raise CorpusError("the last line is not ended by a newline (truncated?)")
    lines.pop()
    if not lines:
        raise CorpusError("the corpus is empty: no header line")
    header = _parse(lines[0])
    if not isinstance(header, dict) or set(header) != {"corpus", "meta"}:
        raise CorpusError("the header must be an object with exactly corpus and meta")
    version = header["corpus"]
    if type(version) is not int or version != CORPUS_VERSION:
        raise CorpusError(f"unsupported corpus version {version!r}, this reads {CORPUS_VERSION}")
    meta = header["meta"]
    _check_meta(meta)
    series: list[CorpusSeries] = []
    previous = None
    for line in lines[1:]:
        current = _series_from(_parse(line))
        _check_series(current, previous)
        series.append(current)
        previous = current
    return Corpus(meta=meta, series=tuple(series))
