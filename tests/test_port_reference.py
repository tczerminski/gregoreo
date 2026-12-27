"""The codec against a reference written from the page alone (tests/port_reference.py).

Both read every shared vector (tests/vectors/port/), whole, cut at every byte and with every
bit flipped. Drawn frames, and drawn damage, are held against the reference in
tests/test_fuzz_decoders.py.

A stream is read as its peer reads it: a client's frames as `ingest` does, and those of
`ingest` as a client does, which skips a kind it does not know.
"""

import struct
from typing import Any

import pytest

from gregoreo.facts.domain import port
from gregoreo.facts.infrastructure import port_codec
from tests import port_reference
from tests.bundle_bytes import bits_flipped, cuts
from tests.test_port_codec import BAD, GOOD, OPENINGS, Vector, bits, meant

FRAMES = GOOD | BAD


def by_the_reference(data: bytes, *, from_ingest: bool) -> object:
    """What the reference reads at the start of `data`: a frame's meaning and size, the code
    that ends the stream, or None while the frame is not whole."""
    try:
        return port_reference.read(data, from_ingest=from_ingest)
    except port_reference.Ended as ended:
        return ended.args[0]


def by_the_codec(data: bytes, *, from_ingest: bool) -> object:
    """The same of the codec, with a frame in the place of its meaning, None for a skipped
    one."""
    if len(data) < 8:
        return None
    try:
        head = port_codec.head(data[:8], from_ingest=from_ingest)
        size = 8 + head.length + head.padding
        if len(data) < size:
            return None
        read = port_codec.decode_told if from_ingest else port_codec.decode_reported
        return read(head, data[8:size]), size
    except port.BadFrame as bad:
        return int(bad.code)


def agreed(data: bytes, *, from_ingest: bool) -> object:
    """What both read at the start of `data`; fails if they differ, or if a frame is not
    written back as the bytes it was read from."""
    theirs = by_the_reference(data, from_ingest=from_ingest)
    ours = by_the_codec(data, from_ingest=from_ingest)
    if not isinstance(theirs, tuple):
        assert ours == theirs, data.hex(" ")
        return theirs
    means, size = theirs
    assert isinstance(ours, tuple), (ours, means)
    frame, read = ours
    assert read == size
    if means["kind"] == "SKIPPED":
        assert frame is None
        return theirs
    assert port_reference.write(means) == data[:size]
    if means["kind"] == "PROBLEM_OPEN" and means["about"] > 1:
        # Still an open problem, though its number is not kept, so it can't be written.
        assert frame.problem.kind == "unknown"
        return theirs
    assert bits(frame) == bits(meant(means))
    assert port_codec.encode(frame) == data[:size]
    return theirs


def _with_bits(means: Any, key: str = "") -> Any:
    """`means` with each `f64` as the 16 digits the reference gives."""
    if isinstance(means, dict):
        return {name: _with_bits(value, name) for name, value in means.items()}
    if isinstance(means, list):
        return [_with_bits(value, key) for value in means]
    if key in ("value", "values") and not isinstance(means, str):
        return struct.pack(">d", means).hex()
    return means


def _bytes_of(vector: Vector) -> tuple[bytes, bool]:
    return bytes.fromhex(vector["bytes"]), vector["from"] == "ingest"


@pytest.mark.parametrize("name", FRAMES)
def test_the_reference_reads_and_writes_a_vector(name: str) -> None:
    # What the reference is worth. It says nothing of the codec.
    vector = FRAMES[name]
    data, from_ingest = _bytes_of(vector)
    read = by_the_reference(data, from_ingest=from_ingest)
    if "means" in vector:
        assert read == (_with_bits(vector["means"]), len(data))
        assert port_reference.write(vector["means"]) == data
    else:
        assert read == vector["ends_with"]


@pytest.mark.parametrize("name", FRAMES)
def test_a_vector_cut_anywhere_is_not_whole_or_ends_the_stream(name: str) -> None:
    data, from_ingest = _bytes_of(FRAMES[name])
    whole = agreed(data, from_ingest=from_ingest)
    for cut in cuts(data):
        read = agreed(cut, from_ingest=from_ingest)
        # A part of a frame is never taken for one, and ends a stream only with the code of
        # the whole.
        assert read is None or read == whole
        assert not isinstance(read, tuple)


@pytest.mark.parametrize("name", FRAMES)
def test_a_vector_with_any_bit_flipped_is_read_exactly_or_ends_the_stream(name: str) -> None:
    data, from_ingest = _bytes_of(FRAMES[name])
    # Of a frame too large to sweep, the first bytes: HEAD, the fields before what repeats,
    # and the first of that. The rest is more of the same.
    swept, rest = (data, b"") if len(data) < 10_000 else (data[:64], data[64:])
    for damaged in bits_flipped(swept):
        agreed(damaged + rest, from_ingest=from_ingest)


@pytest.mark.parametrize("name", OPENINGS)
def test_an_opening_with_any_bit_flipped_ends_the_stream(name: str) -> None:
    good = bytes.fromhex("47 52 45 47 01 00 00 00")
    for damaged in bits_flipped(bytes.fromhex(OPENINGS[name]["bytes"])):
        if damaged == good:  # a bad vector one bit away from it
            port_codec.check_opening(damaged)
            continue
        with pytest.raises(port.BadFrame) as bad:
            port_codec.check_opening(damaged)
        assert bad.value.code is port.EndCode.BAD_OPENING
