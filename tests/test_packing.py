"""How the samples of one request become frames of the port, held to the page.

The sizes are the page's arithmetic (gregoreo/facts/docs/port.md): a block is 16 bytes and
12 a sample, up to a multiple of 8; a labelled series is 8 bytes, its labels and 16 a
sample; a string is 2 bytes and its UTF-8; a BODY is 262,144 bytes at most. The codec only
says how long a frame came out.
"""

import gc
import struct
from collections.abc import Mapping, Sequence
from itertools import pairwise

import pytest
from hypothesis import event, given, settings
from hypothesis import strategies as st

from gregoreo.facts.domain.port import Block, Frame, LabelledSamples, LabelledSeries, Samples
from gregoreo.facts.infrastructure.port_codec import decode, encode, head
from gregoreo.gateway.domain.packing import ReportedSample, pack
from tests.hypothesis_profiles import examples
from tests.port_serving import LIMIT

type Pairs = tuple[tuple[str, str], ...]
# A sample as a frame holds it: whose it is (labels, or id and replica), time, value's bits.
type Report = tuple[Pairs | tuple[int, int], int, bytes]

A: Pairs = (("__name__", "cpu"), ("host", "a"))
B: Pairs = (("__name__", "cpu"), ("host", "b"))
C: Pairs = (("__replica__", "x"), ("__name__", "cpu"), ("host", ""))
KNOWN = {A: (7, 0), B: (8, 0), C: (9, 2)}
BLOCKFUL = 21_844  # samples of one time that fill a frame to its last byte: 16 + 12 * 21,844


def _sent(frame: Frame) -> Frame:
    """`frame` as `ingest` reads it: the columns are tuples whatever they were made as."""
    data = encode(frame)
    return decode(head(data[:8]), data[8:])


def _length(frame: Frame) -> int:
    """LENGTH, the frame's first four bytes."""
    return int.from_bytes(encode(frame)[:4], "little")


def _bits(value: float) -> bytes:
    return struct.pack("<d", value)


def _reports(frame: Frame) -> list[Report]:
    """The reports of a frame by place, as the page numbers them."""
    match _sent(frame):
        case Samples(blocks):
            return [
                ((series, block.replica), block.time, _bits(value))
                for block in blocks
                for series, value in zip(block.series, block.values, strict=True)
            ]
        case LabelledSamples(series):
            return [(s.labels, time, _bits(value)) for s in series for time, value in s.samples]
        case other:
            raise AssertionError(f"not a client's frame: {other}")


def _packed(
    samples: Sequence[ReportedSample], known: Mapping[Pairs, tuple[int, int]]
) -> tuple[list[tuple[Frame, tuple[int, ...]]], list[int]]:
    """The frames with their indices, and the indices refused, each with a reason."""
    packed = pack(samples, known)
    frames = [(_sent(frame), tuple(places)) for frame, places in packed.frames]
    assert all(text for _, text in packed.refused)
    return frames, [index for index, _ in packed.refused]


# --- blocks and series -------------------------------------------------------------------


def test_consecutive_samples_of_one_time_and_replica_share_a_block() -> None:
    samples = [(A, 10, 1.0), (B, 10, 2.0), (C, 10, 3.0), (A, 10, 4.0), (A, 11, 5.0), (B, 11, 6.0)]
    # The second A at 10 goes in a block of its own: in the first one it would pass C.
    blocks = (
        Block(10, 0, (1.0, 2.0), (7, 8)),
        Block(10, 2, (3.0,), (9,)),
        Block(10, 0, (4.0,), (7,)),
        Block(11, 0, (5.0, 6.0), (7, 8)),
    )
    assert _packed(samples, KNOWN) == ([(Samples(blocks), (0, 1, 2, 3, 4, 5))], [])


def test_consecutive_samples_of_one_series_share_its_labels() -> None:
    samples = [(A, 10, 1.0), (A, 11, 2.0), (B, 10, 3.0), (A, 12, 4.0)]
    series = (
        LabelledSeries(A, ((10, 1.0), (11, 2.0))),
        LabelledSeries(B, ((10, 3.0),)),
        LabelledSeries(A, ((12, 4.0),)),
    )
    assert _packed(samples, {}) == ([(LabelledSamples(series), (0, 1, 2, 3))], [])


def test_one_series_without_an_id_sends_the_whole_request_with_labels() -> None:
    # In two kinds of frames the request would lose its order, and one series can be
    # spelled in two ways, of which only one is known.
    samples = [(A, 10, 1.0), (B, 10, 2.0), (A, 11, 3.0)]
    frames, refused = _packed(samples, {A: (7, 0)})
    assert refused == []
    assert frames == [
        (
            LabelledSamples(
                (
                    LabelledSeries(A, ((10, 1.0),)),
                    LabelledSeries(B, ((10, 2.0),)),
                    LabelledSeries(A, ((11, 3.0),)),
                )
            ),
            (0, 1, 2),
        )
    ]


def test_a_refused_sample_of_an_unknown_series_costs_the_others_no_labels() -> None:
    frames, refused = _packed([(A, 10, 1.0), (B, 2**63, 2.0), (A, 10, 3.0)], {A: (7, 0)})
    assert frames == [(Samples((Block(10, 0, (1.0, 3.0), (7, 7)),)), (0, 2))]
    assert refused == [1]


def test_labels_are_sent_as_they_came() -> None:
    # `ingest` judges them, so a repeated name and an empty value must reach it. The
    # known spelling of the same series is another key.
    odd = (("host", "a"), ("__name__", "cpu"), ("zone", ""), ("host", "a"))
    [(frame, _)], refused = _packed([(odd, 1, 1.0)], KNOWN)
    assert (frame, refused) == (LabelledSamples((LabelledSeries(odd, ((1, 1.0),)),)), [])
    # No labels at all are `ingest`'s to refuse as well.
    [(frame, _)], refused = _packed([((), 1, 1.0)], KNOWN)
    assert (frame, refused) == (LabelledSamples((LabelledSeries((), ((1, 1.0),)),)), [])


def test_a_request_of_no_samples_is_no_frame() -> None:
    assert _packed([], KNOWN) == ([], [])


# --- a full frame ------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("runs", "counts"),
    [
        ([BLOCKFUL], [BLOCKFUL]),
        ([BLOCKFUL + 1], [BLOCKFUL, 1]),
        # 32 for the block of one, 4 of them padding, then 16 + 12 * 21,841 + 4.
        ([1, 21_841], [21_842]),
        ([1, 21_842], [21_842, 1]),
        # 8,192 blocks of 32 bytes. Without their padding 9,362 would seem to fit.
        ([1] * 8_192, [8_192]),
        ([1] * 8_193, [8_192, 1]),
    ],
    ids=["a block", "a block and one", "two blocks", "two and one", "small", "small and one"],
)
def test_blocks_fill_a_frame_to_its_last_byte(runs: list[int], counts: list[int]) -> None:
    # Each run is of a time of its own, so it is a block of its own.
    samples = [(A, time, 1.0) for time, run in enumerate(runs) for _ in range(run)]
    frames, _ = _packed(samples, KNOWN)
    assert [len(places) for _, places in frames] == counts
    assert _length(frames[0][0]) == LIMIT


# 24 bytes of labels: 2 + 8 and 2 + 12.
SHORT: Pairs = (("__name__", "x" * 12),)
OTHER: Pairs = (("__name__", "y" * 12),)


@pytest.mark.parametrize(
    ("samples", "counts"),
    [
        # 4 + 24 + 4 + 16 * 16,382 is a full frame.
        ([(SHORT, 16_382)], [[(SHORT, 16_382)]]),
        ([(SHORT, 16_383)], [[(SHORT, 16_382)], [(SHORT, 1)]]),
        # A series that does not fit the room left is cut there, though a frame of its own
        # would hold it whole: 48 for the first series, 32 + 16 * 16,379 for the second.
        ([(SHORT, 1), (OTHER, 16_382)], [[(SHORT, 1), (OTHER, 16_379)], [(OTHER, 3)]]),
    ],
)
def test_a_series_is_cut_where_the_frame_is_full_and_its_labels_repeated(
    samples: list[tuple[Pairs, int]], counts: list[list[tuple[Pairs, int]]]
) -> None:
    sent = [(labels, time, 1.0) for labels, count in samples for time in range(count)]
    frames, _ = _packed(sent, {})
    found = []
    for frame, _ in frames:
        assert isinstance(frame, LabelledSamples)
        found.append([(series.labels, len(series.samples)) for series in frame.series])
    assert found == counts
    assert _length(frames[0][0]) == LIMIT


def test_a_frame_one_byte_over_the_limit_is_cut() -> None:
    # 8, four pairs of 4 + 1 + VALUE, and 16 a sample: two samples end on the limit's
    # last byte, or one past it.
    room = LIMIT - 8 - 4 * 5 - 2 * 16
    for over, counts in ((0, [2]), (1, [1, 1])):
        last = "v" * (room - 3 * 65_535 + over)
        labels = (*((name, "v" * 65_535) for name in "abc"), ("d", last))
        frames, _ = _packed([(labels, 1, 1.0), (labels, 2, 1.0)], {})
        assert [len(places) for _, places in frames] == counts


@pytest.mark.parametrize("known", [{}, KNOWN], ids=["labels", "ids"])
def test_one_frame_of_a_request_is_in_memory_at_a_time(
    known: Mapping[Pairs, tuple[int, int]],
) -> None:
    def alive() -> int:
        return sum(isinstance(one, Samples | LabelledSamples) for one in gc.get_objects())

    # A frame that another test left in a reference cycle would be counted now and freed
    # later, and the count come out one too low.
    gc.collect()
    before = alive()
    packed = pack([(A, 1, 1.0)] * (3 * BLOCKFUL), known)
    counts = [alive() - before]
    for frame, _ in packed.frames:
        counts.append(alive() - before)
        del frame
    assert counts[0] == 0
    assert len(counts) > 3
    assert set(counts[1:]) == {1}


# Values whose bits a careless copy changes: NaNs with a payload, and minus zero.
_ODD = [struct.unpack("<d", bits)[0] for bits in (b"\1\0\0\0\0\0\xf8\x7f", b"\7\0\0\0\0\0\xf8\xff")]
_VALUES = st.one_of(st.sampled_from([*_ODD, -0.0, 0.0, float("inf")]), st.floats())
# Long labels, so that a few samples fill a frame and leave some room of any size in it.
_LONG = [(("__name__", "é" * n),) for n in (1, 7, 9_000, 32_767)] + [A, B, C]


@given(
    runs=st.lists(
        st.tuples(
            st.sampled_from([0, 1, 2]),
            st.sampled_from([A, B, C]),
            st.sampled_from([1, 1, 2, 3, 1_000, 5_001, 21_839, 21_840, 21_841, 21_842]),
            _VALUES,
        ),
        max_size=5,
    )
)
@settings(max_examples=examples(40), deadline=None)
def test_frames_of_ids_hold_the_request_and_no_frame_could_hold_one_more(
    runs: list[tuple[int, Pairs, int, float]],
) -> None:
    samples = [(labels, time, value) for time, labels, n, value in runs for _ in range(n)]
    reports = [(KNOWN[labels], time, _bits(value)) for labels, time, value in samples]
    frames = _hold_all(samples, KNOWN, reports)
    for (frame, _), (following, _) in pairwise(frames):
        assert isinstance(frame, Samples)
        assert isinstance(following, Samples)
        last, first = frame.blocks[-1], following.blocks[0]
        joins = (last.time, last.replica) == (first.time, first.replica)
        # An odd block has 4 bytes of padding, which one more sample takes up.
        more = (8 if len(last.values) % 2 else 16) if joins else 32
        assert LIMIT - more < _length(frame) <= LIMIT
        event("cut inside a block" if joins else "cut between blocks")


@given(
    runs=st.lists(
        st.tuples(
            st.sampled_from(_LONG), st.sampled_from([1, 2, 3, 50, 4_000, 12_300, 16_379]), _VALUES
        ),
        max_size=8,
    )
)
@settings(max_examples=examples(40), deadline=None)
def test_frames_of_labels_hold_the_request_and_no_frame_could_hold_one_more(
    runs: list[tuple[Pairs, int, float]],
) -> None:
    samples = [(labels, time, value) for labels, n, value in runs for time in range(n)]
    reports = [(labels, time, _bits(value)) for labels, time, value in samples]
    frames = _hold_all(samples, {}, reports)
    for (frame, _), (following, _) in pairwise(frames):
        assert isinstance(frame, LabelledSamples)
        assert isinstance(following, LabelledSamples)
        labels = following.series[0].labels
        joins = frame.series[-1].labels == labels
        own = sum(4 + len(n.encode()) + len(v.encode()) for n, v in labels)
        assert LIMIT - (16 if joins else 8 + own + 16) < _length(frame) <= LIMIT
        event("cut inside a series" if joins else "cut between series")


def _hold_all(
    samples: Sequence[ReportedSample],
    known: Mapping[Pairs, tuple[int, int]],
    reports: Sequence[Report],
) -> list[tuple[Frame, tuple[int, ...]]]:
    """The frames of `samples`, which hold `reports` whole and in order, indices too."""
    frames, refused = _packed(samples, known)
    assert refused == []
    assert [i for _, places in frames for i in places] == list(range(len(samples)))
    assert [report for frame, _ in frames for report in _reports(frame)] == list(reports)
    assert [len(_reports(frame)) for frame, _ in frames] == [len(places) for _, places in frames]
    return frames


# --- what no frame can carry -------------------------------------------------------------

# 4 * (4 + 1 + 65,525) bytes: with the two COUNTs and one sample, 262,144.
_FULL = tuple((name, "v" * 65_525) for name in "abcd")


@pytest.mark.parametrize(
    ("fits", "too_much"),
    [
        ((("a", "v" * 65_535),), (("a", "v" * 65_536),)),
        ((("n" * 65_535, "v"),), (("n" * 65_536, "v"),)),
        # Bytes, not characters: 32,768 of two bytes each are one too many.
        ((("a", "é" * 32_767),), (("a", "é" * 32_768),)),
        ((("é" * 32_767, "v"),), (("é" * 32_768, "v"),)),
        (_FULL, (*_FULL[:3], ("d", "v" * 65_526))),
        # The same room, with a NAME of 1 character and 2 bytes.
        ((*_FULL[:3], ("é", "v" * 65_524)), (*_FULL[:3], ("é", "v" * 65_525))),
    ],
    ids=[
        "value",
        "name",
        "value in bytes",
        "name in bytes",
        "no room for a sample",
        "no room beside a name in bytes",
    ],
)
def test_labels_that_do_not_fit_are_refused_for_each_of_their_samples(
    fits: Pairs, too_much: Pairs
) -> None:
    samples = [(too_much, 1, 1.0), (fits, 1, 2.0), (A, 1, 3.0), (too_much, 2, 4.0), (A, 2, 5.0)]
    frames, refused = _packed(samples, {})
    assert refused == [0, 3]
    assert [i for _, places in frames for i in places] == [1, 2, 4]
    assert [report for frame, _ in frames for report in _reports(frame)] == [
        (fits, 1, _bits(2.0)),
        (A, 1, _bits(3.0)),
        (A, 2, _bits(5.0)),
    ]


@pytest.mark.parametrize("known", [{}, KNOWN], ids=["labels", "ids"])
def test_a_time_outside_int64_is_refused(known: Mapping[Pairs, tuple[int, int]]) -> None:
    times = [-(2**63) - 1, -(2**63), 0, 2**63 - 1, 2**63]
    frames, refused = _packed([(A, time, 1.0) for time in times], known)
    assert refused == [0, 4]
    assert [places for _, places in frames] == [(1, 2, 3)]
    assert [time for frame, _ in frames for _, time, _ in _reports(frame)] == times[1:4]


def test_a_request_of_nothing_but_refused_samples_is_no_frame() -> None:
    assert _packed([(A, 2**63, 1.0), ((("a", "v" * 65_536),), 1, 1.0)], {}) == ([], [0, 1])
