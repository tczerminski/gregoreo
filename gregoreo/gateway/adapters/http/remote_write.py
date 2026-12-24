"""Prometheus remote write 1.0, its protobuf read by hand (docs/adr/0033).

The body of `POST /api/v1/write` is a `WriteRequest` in protobuf, after
snappy. This module reads the part of it that gregoreo uses and nothing else.

`ingest` has the same decoder until HTTP leaves it: for that time both
take remote write, and a process imports no other's modules (docs/adr/0065).

Fields read (everything else is skipped by wire type, see below):

    WriteRequest  timeseries = 1 (repeated TimeSeries)
    TimeSeries    labels = 1 (repeated Label), samples = 2 (repeated Sample),
                  histograms = 4 (repeated; only counted)
    Label         name = 1, value = 2 (strings)
    Sample        value = 1 (fixed64, a double), timestamp = 2 (varint, int64)

Why everything else is skipped, not refused: protobuf is made so that a reader
ignores fields it does not know, by their wire type, and a sender may add
fields at any time (Prometheus did: metadata = 3 on WriteRequest, exemplars = 3
on TimeSeries). Refusing them would break at the first new Prometheus. Native
histograms (4) are counted, not decoded: the caller can tell the client how
many were dropped, and decoding them would be code with no user (docs/adr/0033
lists them as not supported).

Why hand-written, and not the `protobuf` package:
- It is a runtime dependency the project does not have, and its full runtime
  would read every field of every message to use seven of them (and count
  an eighth, the histograms).
- The format is small: four wire types, and we need three of them to read.
- `protobuf` stays as a dev-only reference: the tests build the same messages
  with it, serialize, and compare (the oracle, like cramjam for snappy).

Wire format, as used here:

    MESSAGE = FIELD*
    FIELD   = VARINT(NUMBER << 3 | WIRE_TYPE) PAYLOAD
    WIRE_TYPE 0 varint: 7 bits per byte, low first, high bit = more, <= 10 bytes
    WIRE_TYPE 1 fixed64: 8 bytes, little-endian
    WIRE_TYPE 2 length-delimited: VARINT(length) then that many bytes
    WIRE_TYPE 5 fixed32: 4 bytes
    WIRE_TYPE 3, 4: start/end group, a deprecated form; refused

Field number 0 is reserved and refused, so zero padding is not an empty request.

Every damage is a ProtobufError (a ValueError), never an IndexError or a
wrong result: the body comes from the network.
"""

import struct
from dataclasses import dataclass

_VARINT = 0
_FIXED64 = 1
_LENGTH_DELIMITED = 2
_START_GROUP = 3
_END_GROUP = 4
_FIXED32 = 5

_MAX_VARINT_BYTES = 10  # a 64-bit varint; longer is not a number
_UINT64 = 2**64
_INT64_SIGN = 2**63


class ProtobufError(ValueError):
    """The bytes are not a valid remote write 1.0 WriteRequest."""


@dataclass(frozen=True)
class TimeSeries:
    # Labels as sent, in order: what makes a series of them is for `ingest` to
    # judge, and the gateway's table of ids is keyed by them (docs/adr/0080).
    labels: tuple[tuple[str, str], ...]
    samples: tuple[tuple[int, float], ...]  # (timestamp in ms, value)
    histograms: int  # native histograms seen, not decoded


class _Reader:
    """A cursor over one message's bytes.

    Options for the sub-messages: copy each slice to `bytes` (simple, one
    copy per nesting level, and a 4 MiB body would be copied ~3 times), or
    slice a `memoryview` (no copy; only the strings are copied, on decode).
    The second is the same code with a different type, so it is the one used.
    """

    def __init__(self, data: memoryview) -> None:
        self._data = data
        self._at = 0

    def at_end(self) -> bool:
        return self._at >= len(self._data)

    def varint(self) -> int:
        value = 0
        for index in range(_MAX_VARINT_BYTES):
            if self._at >= len(self._data):
                raise ProtobufError("protobuf varint is truncated")
            byte = self._data[self._at]
            self._at += 1
            value |= (byte & 0x7F) << (7 * index)
            if not byte & 0x80:
                # A 10th byte can carry bits past 64; protobuf drops them
                # (it reads into a uint64), so do we, rather than refuse.
                return value & (_UINT64 - 1)
        raise ProtobufError("protobuf varint is longer than 10 bytes")

    def _take(self, size: int) -> memoryview:
        if size > len(self._data) - self._at:
            raise ProtobufError(f"protobuf field of {size} bytes runs past the end of its message")
        chunk = self._data[self._at : self._at + size]
        self._at += size
        return chunk

    def fixed64(self) -> memoryview:
        return self._take(8)

    def length_delimited(self) -> memoryview:
        # The length is a varint up to 2**64; _take compares it to what is
        # left before slicing, so a huge length is an error, not an allocation.
        return self._take(self.varint())

    def skip(self, wire_type: int) -> None:
        if wire_type == _VARINT:
            self.varint()
        elif wire_type == _FIXED64:
            self._take(8)
        elif wire_type == _LENGTH_DELIMITED:
            self.length_delimited()
        elif wire_type == _FIXED32:
            self._take(4)
        elif wire_type in (_START_GROUP, _END_GROUP):
            # Skipping a group means matching nested start/end pairs: code for
            # a form proto3 has removed and no remote write sender emits.
            raise ProtobufError("protobuf group wire types are not supported")
        else:
            raise ProtobufError(f"protobuf wire type {wire_type} does not exist")

    def field(self) -> tuple[int, int]:
        """The next field's (number, wire type); its payload is still unread."""
        tag = self.varint()
        # Number 0 is reserved by protobuf. Without this check, zero padding or
        # garbage would be skipped as an "unknown field" and decode to [].
        if tag >> 3 == 0:
            raise ProtobufError("protobuf field number 0 is invalid")
        return tag >> 3, tag & 0b111


# Field 1 is a TimeSeries; field 3, the metadata, is skipped.
def decode(data: bytes) -> list[TimeSeries]:
    """Decode one WriteRequest (already un-snappied) into its time series."""

    def _expect(wire_type: int, expected: int, what: str) -> None:
        # A known field with the wrong wire type is not "unknown, skip it": the
        # sender and we disagree about the schema, and guessing would store junk.
        if wire_type != expected:
            raise ProtobufError(f"protobuf {what} has wire type {wire_type}, expected {expected}")

    # Field 1 is the value, a fixed64 double; field 2 the timestamp, a varint int64.
    def _sample(reader: _Reader) -> tuple[int, float]:
        timestamp = 0
        value = 0.0
        while not reader.at_end():
            number, wire_type = reader.field()
            if number == 1:
                _expect(wire_type, _FIXED64, "sample value")
                (value,) = struct.unpack("<d", reader.fixed64())
            elif number == 2:
                _expect(wire_type, _VARINT, "sample timestamp")
                timestamp = reader.varint()
                # int64 is sent as the uint64 with the same bits (two's complement)
                if timestamp >= _INT64_SIGN:
                    timestamp -= _UINT64
            else:
                reader.skip(wire_type)
        return timestamp, value

    # Field 1 is a Label, 2 a Sample; 3, an exemplar, is skipped, and 4, a histogram, counted.
    def _time_series(reader: _Reader) -> TimeSeries:
        labels: list[tuple[str, str]] = []
        samples: list[tuple[int, float]] = []
        histograms = 0
        while not reader.at_end():
            number, wire_type = reader.field()
            if number == 1:
                _expect(wire_type, _LENGTH_DELIMITED, "labels")
                labels.append(_label(_Reader(reader.length_delimited())))
            elif number == 2:
                _expect(wire_type, _LENGTH_DELIMITED, "samples")
                samples.append(_sample(_Reader(reader.length_delimited())))
            elif number == 4:
                _expect(wire_type, _LENGTH_DELIMITED, "histograms")
                reader.length_delimited()
                histograms += 1
            else:
                reader.skip(wire_type)  # exemplars (3) and anything newer
        return TimeSeries(tuple(labels), tuple(samples), histograms)

    # Field 1 is the name, field 2 the value, both strings.
    def _label(reader: _Reader) -> tuple[str, str]:
        name = value = ""  # proto3: an absent field is its default
        while not reader.at_end():
            number, wire_type = reader.field()
            if number == 1:
                _expect(wire_type, _LENGTH_DELIMITED, "label name")
                name = _string(reader.length_delimited())
            elif number == 2:
                _expect(wire_type, _LENGTH_DELIMITED, "label value")
                value = _string(reader.length_delimited())
            else:
                reader.skip(wire_type)
        return name, value

    def _string(chunk: memoryview) -> str:
        try:
            return str(chunk, "utf-8")
        except UnicodeDecodeError as error:
            raise ProtobufError("protobuf label is not valid UTF-8") from error

    reader = _Reader(memoryview(data))
    series: list[TimeSeries] = []
    while not reader.at_end():
        number, wire_type = reader.field()
        if number == 1:
            _expect(wire_type, _LENGTH_DELIMITED, "timeseries")
            series.append(_time_series(_Reader(reader.length_delimited())))
        else:
            reader.skip(wire_type)
    return series
