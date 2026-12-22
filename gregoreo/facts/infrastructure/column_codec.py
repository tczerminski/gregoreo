"""The column codec: one series' timestamps and values as compact streams (segment compaction).

A closed WAL segment holds about 25 bytes per sample. A compacted segment
(docs/adr/0040) holds each series' samples as a block of two columns, and this
module encodes them. It is pure encoding: no medium, no records. The `.col`
file format builds on it.

Why the VictoriaMetrics style, and not the alternatives (docs/adr/0040,
"The codec: VictoriaMetrics' style, chosen"):
- **Decimal floats, deltas, zigzag, byte-aligned varints, then zstd**
  (chosen). Each step is a few lines with a plain rule, so it is simple to
  get right in Python and to port 1:1 to Rust (ADR 0036), and zstd comes
  from the standard library (`compression.zstd`, Python 3.14).
- **Gorilla** (Facebook's XOR of float bits, packed bit by bit): bit-level
  packing is slow and error-prone in Python, and zstd over it gains little.
- **OpenZL**: a young C library without a stdlib binding. A native
  dependency, and its format an external contract for data kept for years.
  It can be measured later against these streams.

Layouts (every VARINT is LEB128: 7 bits per byte, low first, high bit =
more; at most 10 bytes, never overlong; ZIGZAG maps int64 to uint64 so
small negatives stay small):

    INTS(n)    = VARINT(ZIGZAG(x0)) VARINT(ZIGZAG(x1 - x0))
                 VARINT(ZIGZAG((x[i] - x[i-1]) - (x[i-1] - x[i-2])))  for i >= 2
                 all arithmetic wrapping in int64
    TIMESTAMPS = INTS(count)
    VALUES     = nothing, for no values; else
                 VARINT(ZIGZAG(EXPONENT)) RAW_BITMAP MANTISSAS RAW*
                 RAW_BITMAP: ceil(count / 8) bytes, bit i (low bit first) set
                             = value i is raw; padding bits 0
                 MANTISSAS:  INTS over the decimal values, in order
                 RAW:        8 bytes, the double little-endian, per raw value
    BLOCK      = one zstd frame of VARINT(count) TIMESTAMPS VALUES

Canonical: every input has exactly one encoding, and every decoder refuses
anything else with WALCorrupted. So decoding is exact (what comes out
re-encodes to the same bytes, the fuzz property of docs/adr/0024), and a
damaged stream can't be read as other data. The uncompressed streams are
the canonical bytes; zstd frames are not (levels and versions differ).
"""

import decimal
import math
import struct
from collections.abc import Sequence
from compression import zstd

from gregoreo.facts.infrastructure.wal import WALCorrupted

_INT64_MIN, _INT64_MAX = -(2**63), 2**63 - 1
_UINT64 = 2**64
_MAX_VARINT_BYTES = 10  # 64 bits at 7 per byte
_DOUBLE = struct.Struct("<d")

# The largest uncompressed BLOCK, a guard against a zstd bomb: a few bytes of
# frame can decode to gigabytes, and the decoder stops one byte past this.
# 16 MiB: far above a block's real size (the `.col` format keeps a block's
# record within MAX_PAYLOAD_SIZE, 64 KiB compressed, and bounds its count),
# and small enough that a damaged frame costs little memory. The encoder
# refuses a larger block, so it never writes what the decoder refuses.
MAX_BLOCK_STREAMS = 2**24


def _wrap(x: int) -> int:
    """x modulo 2**64, as an int64.

    Why wrapping: a delta of two int64 needs 65 bits, a delta of deltas 66.
    In two's complement modulo 2**64 every delta fits a 64-bit word and still
    decodes exactly (wrapping addition undoes wrapping subtraction), so each
    word is one varint of at most 10 bytes, and Rust ports it as
    `wrapping_sub`/`wrapping_add` on i64. The option was unbounded integers
    (Python has them; Rust would need i128 and longer varints) for nothing:
    real timestamps and mantissas never come near the wrap.
    """
    return (x - _INT64_MIN) % _UINT64 + _INT64_MIN


def _zigzag(x: int) -> int:
    """int64 -> uint64: 0, -1, 1, -2, ... -> 0, 1, 2, 3, ..., so small negatives take one byte."""
    return ((x << 1) ^ (x >> 63)) % _UINT64


def _unzigzag(u: int) -> int:
    return (u >> 1) ^ -(u & 1)


def varint(u: int) -> bytes:
    out = bytearray()
    while u > 0x7F:
        out.append(u & 0x7F | 0x80)
        u >>= 7
    out.append(u)
    return bytes(out)


def read_varint(data: bytes, at: int) -> tuple[int, int]:
    """(value, position after it). Refuses all but the one encoding of a uint64.

    Overlong forms (a last byte of 0 after others, as `80 00` for 0) and
    values of 2**64 and over would decode to a number the encoder writes
    differently, so they are corruption, not numbers.
    """
    value = 0
    for index in range(_MAX_VARINT_BYTES):
        if at + index >= len(data):
            raise WALCorrupted("column stream ends inside a varint")
        byte = data[at + index]
        value |= (byte & 0x7F) << (7 * index)
        if not byte & 0x80:
            if byte == 0 and index:
                raise WALCorrupted("column varint is overlong")
            if value >= _UINT64:
                raise WALCorrupted("column varint is over 64 bits")
            return value, at + index + 1
    raise WALCorrupted("column varint is longer than 10 bytes")


def _encode_ints(ints: Sequence[int]) -> bytes:
    """INTS: the first value, the first delta, then deltas of deltas.

    Why delta-of-delta, for timestamps and mantissas both:
    - Timestamps: a regular scrape has a constant delta, so every word after
      the second is 0, one byte. Jitter of a few ms stays one or two bytes.
    - Mantissas: a counter or a steady gauge (0.1, 0.2, 0.3...) grows by a
      near-constant step, so its words are small too. A random gauge pays
      about the same as with plain deltas. Plain deltas (VictoriaMetrics'
      choice for gauges) lose on steady series: a step of 10**16 at a fine
      exponent is 8 bytes every time, its delta of deltas one.
    The option of choosing per block (VictoriaMetrics does) costs a flag and
    a heuristic; zstd already flattens repeats, so one rule for all.
    """
    out = bytearray()
    previous = previous_delta = 0
    for index, x in enumerate(ints):
        delta = _wrap(x - previous)
        out += varint(_zigzag(_wrap(delta - previous_delta)))
        # The first word is the value itself (a delta from 0), the second its
        # delta: only from the third on is there a delta to take a delta from.
        previous, previous_delta = x, (delta if index else 0)
    return bytes(out)


def _decode_ints(data: bytes, at: int, count: int) -> tuple[list[int], int]:
    ints = []
    previous = previous_delta = 0
    for index in range(count):
        word, at = read_varint(data, at)
        delta = _wrap(previous_delta + _unzigzag(word))
        previous = _wrap(previous + delta)
        previous_delta = delta if index else 0
        ints.append(previous)
    return ints, at


def _check_count(count: int) -> None:
    if count < 0:
        raise WALCorrupted(f"column count {count} is negative")


def encode_timestamps(ts: Sequence[int]) -> bytes:
    for t in ts:
        if not _INT64_MIN <= t <= _INT64_MAX:
            raise ValueError(f"timestamp {t} is not an int64")
    return _encode_ints(ts)


def decode_timestamps(data: bytes, count: int) -> list[int]:
    """`count` timestamps, which must use all of `data`.

    A codec half fuzzed on its own: the block reader decodes timestamps and
    values in one pass, so nothing in gregoreo calls this; the codec's tests
    and the decoder fuzz do, against `encode_timestamps`. The dead-code gate
    keeps it by name (vulture_whitelist.py)."""
    _check_count(count)
    timestamps, at = _decode_ints(data, 0, count)
    if at != len(data):
        raise WALCorrupted(f"{len(data) - at} bytes after {count} timestamps")
    return timestamps


def encode_values(values: Sequence[float]) -> bytes:
    """VALUES: decimals at one exponent where they fit, the rest raw.

    Why one exponent for the block (VictoriaMetrics' rule), not one per
    value: mantissas are only comparable at the same scale. 12.3 then 13.0
    are (123, -1) and (13, 0) alone, a meaningless delta; at exponent -1
    they are 123 and 130. The exponent is the smallest the values need, so
    every decimal is an integer at it.

    The cost: a mantissa scaled to that exponent may not fit in int64 (1.5
    next to 1e-300), and that value is then stored raw. It stays exact, only
    larger. Choosing a better exponent (dropping outliers) would be a search
    and a second rule for a rare case; raw is the plain fallback.

    Why a bitmap for the raw flags, not runs: one bit per value, always, and
    its zeros (no raw values, the usual case) shrink to nothing under zstd.
    Runs would be smaller before zstd and one more varint stream to get right.
    """

    def _decimal(value: float) -> tuple[int, int] | None:
        """(mantissa, exponent) with mantissa * 10**exponent == value, bit for bit; or None.

        The shortest decimal that reads back as the same double: Python's repr
        finds it (as Rust's ryu does), so 0.1 is (1, -1), not the 55 digits of
        its exact binary value. Trailing zeros go into the exponent (100.0 is
        (1, 2)), so each value has one form; 0.0 is (0, 0).

        None, so the value is stored raw, for what no decimal reads back as:
        NaN (any payload: Prometheus' staleness marker is one), ±Inf, and -0.0
        (a decimal zero has no sign). Everything finite else has a decimal form
        (repr round-trips by definition), subnormals included.
        """
        if not math.isfinite(value) or (value == 0 and math.copysign(1.0, value) < 0):
            return None
        sign, digits, exponent = decimal.Decimal(repr(value)).as_tuple()
        # A finite value (refused otherwise above): its exponent is a number,
        # never the 'n', 'N' or 'F' of a NaN or an infinity. Decimal's type
        # can't say so, so the check stays, as a raise that never runs.
        if not isinstance(exponent, int):  # pragma: no cover (finite: refused above)
            raise ValueError(f"no decimal form for {value!r}")
        mantissa = int("".join(map(str, digits)))
        if mantissa == 0:
            return 0, 0
        while mantissa % 10 == 0:
            mantissa //= 10
            exponent += 1
        return (-mantissa if sign else mantissa), exponent

    if not values:
        return b""
    decimals = [_decimal(v) for v in values]
    exponent = min((d[1] for d in decimals if d is not None), default=0)
    bitmap = bytearray((len(values) + 7) // 8)
    mantissas: list[int] = []
    raws: list[bytes] = []
    for index, (value, form) in enumerate(zip(values, decimals, strict=True)):
        if form is not None:
            mantissa = form[0] * 10 ** (form[1] - exponent)
            if _INT64_MIN <= mantissa <= _INT64_MAX:
                mantissas.append(mantissa)
                continue
        bitmap[index >> 3] |= 1 << (index & 7)
        raws.append(_DOUBLE.pack(value))
    return varint(_zigzag(exponent)) + bytes(bitmap) + _encode_ints(mantissas) + b"".join(raws)


def decode_values(data: bytes, count: int) -> list[float]:
    """`count` values, which must use all of `data`, in the one form the encoder writes."""
    _check_count(count)
    if count == 0:
        if data:
            raise WALCorrupted(f"{len(data)} bytes in a stream of no values")
        return []
    word, at = read_varint(data, 0)
    exponent = _unzigzag(word)
    bitmap = data[at : at + (count + 7) // 8]
    if len(bitmap) * 8 < count:
        raise WALCorrupted("values stream ends inside its raw bitmap")
    at += len(bitmap)
    raw = [bool(bitmap[i >> 3] >> (i & 7) & 1) for i in range(count)]
    mantissas, at = _decode_ints(data, at, raw.count(False))
    if len(data) - at != _DOUBLE.size * raw.count(True):
        raise WALCorrupted(
            f"values stream has {len(data) - at} bytes for {raw.count(True)} raw values"
        )
    decimals = iter(mantissas)
    raws = (v for (v,) in _DOUBLE.iter_unpack(data[at:]))

    def _from_decimal(mantissa: int) -> float:
        # A decimal string, read with correct rounding: the same rule as Rust's
        # `str::parse::<f64>`. The other exact way in Python, integer division
        # of mantissa by 10**-exponent, raises on overflow where this gives Inf,
        # and a corrupted exponent of 2**62 would make 10**exponent unbounded.
        return float(f"{mantissa}e{exponent}")

    values = [next(raws) if is_raw else _from_decimal(next(decimals)) for is_raw in raw]
    # The rest of canonical form is a property of the values as a whole:
    # the exponent is the smallest they need, no value is raw that has a
    # decimal at it, the bitmap's padding is 0. Checking each rule by hand
    # would restate the encoder (and drift from it); re-encoding is the
    # encoder itself, so "accepted" means "exactly what it writes".
    if encode_values(values) != data:
        raise WALCorrupted("values stream is not in canonical form")
    return values


def encode_block(timestamps: Sequence[int], values: Sequence[float]) -> bytes:
    """BLOCK: the count, both streams, one zstd frame.

    zstd at its default level (3): the child process builds blocks, never
    `ingest`'s one thread, but a higher level buys a few percent for several
    times the time, and the level can change without changing the format.
    No zstd checksum: the record holding the block has its CRC.
    """
    if len(timestamps) != len(values):
        raise ValueError(f"{len(timestamps)} timestamps, {len(values)} values")
    streams = varint(len(timestamps)) + encode_timestamps(timestamps) + encode_values(values)
    if len(streams) > MAX_BLOCK_STREAMS:
        raise ValueError(f"block streams are {len(streams)} bytes, over {MAX_BLOCK_STREAMS}")
    return zstd.compress(streams)


def unzstd(payload: bytes, limit: int = MAX_BLOCK_STREAMS) -> bytes:
    """One zstd frame -> its content, at most `limit` bytes of it; WALCorrupted otherwise.

    The same guards as remote write's zstd (`http_ingest.decode_write_request`'s `_unzstd`, which
    explains each): a window capped at the limit's log, output bounded while
    it is decoded, exactly one frame and nothing after it. Public for the
    `.col` format (compacted.py), whose other streams (RECORDS, FRAME,
    INDEX) are each one zstd frame too, cut into records: one guarded
    decoder rather than a second copy of the guards.
    """
    window_log_max = zstd.DecompressionParameter.window_log_max
    # The window a frame of at most `limit` bytes needs (a compressor that
    # knows its input's size never sets a larger one), within zstd's own
    # range of 2**10 to 2**31: below 1 KiB it takes none smaller.
    window = min(max((limit - 1).bit_length(), 10), 31)
    decompressor = zstd.ZstdDecompressor(options={window_log_max: window})
    try:
        streams = decompressor.decompress(payload, max_length=limit + 1)
    except zstd.ZstdError as e:
        raise WALCorrupted(
            f"zstd frame in a column block or .col stream can't be decoded: {e}"
        ) from e
    if len(streams) > limit:
        raise WALCorrupted(f"zstd frame decodes to more than {limit} bytes")
    if not decompressor.eof:
        raise WALCorrupted("zstd frame is cut short")
    if decompressor.unused_data:
        raise WALCorrupted(f"{len(decompressor.unused_data)} bytes after the zstd frame")
    return streams


def max_block_streams(count: int) -> int:
    """The most bytes a BLOCK's streams of `count` samples can take: the count's
    varint, a varint per timestamp, and VALUES (its exponent's varint, the
    bitmap, and per value a varint or 8 raw bytes, whichever is larger)."""
    per_value = max(_MAX_VARINT_BYTES, _DOUBLE.size)
    return _MAX_VARINT_BYTES * 2 + count * _MAX_VARINT_BYTES + (count + 7) // 8 + count * per_value


def decode_block(payload: bytes, max_count: int | None = None) -> tuple[list[int], list[float]]:
    """A BLOCK's timestamps and values; WALCorrupted for anything `encode_block`
    doesn't write, or for more than `max_count` samples.

    `max_count`, when the caller bounds a block's samples (the `.col` format's
    MAX_BLOCK_SAMPLES), bounds the inflation too, and comes first: the frame
    is inflated to at most `max_block_streams(max_count)` bytes (82 KiB for
    4096 samples, where MAX_BLOCK_STREAMS allows 16 MiB), and a count over
    it is refused as soon as it is read. Options were checking the count
    after decoding (what the `.col` reader did: a forged block of a few KiB
    of zstd could make it inflate 16 MiB and decode millions of varints
    before its count was refused) or this. None: MAX_BLOCK_STREAMS only,
    for a block of the codec alone.
    """
    limit = MAX_BLOCK_STREAMS if max_count is None else max_block_streams(max_count)
    streams = unzstd(payload, min(limit, MAX_BLOCK_STREAMS))
    count, at = read_varint(streams, 0)
    if max_count is not None and count > max_count:
        raise WALCorrupted(f"column block of {count} samples, over {max_count}")
    # A count the streams can't hold fails in the timestamps, one varint
    # per count, before anything is sized by it.
    timestamps, at = _decode_ints(streams, at, count)
    return timestamps, decode_values(streams[at:], count)
