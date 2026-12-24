"""The port on its socket: gregoreo/facts/docs/port.md, "Connection", held on the wire.

What a frame means to the store is tests/test_stream.py's, and its bytes are
tests/test_port_codec.py's. Here is what lies between a socket and a `Stream`:
where a frame ends however its bytes arrive, whose turn it is, what a client that
stops reading costs the others, and what a frame costs. How a stream ends, and how
the process does, is tests/test_port_ends.py's.

Everything is counted (receives, sends, bytes, records written), never timed: the
loop is taken a round at a time (tests/port_serving.py).
"""

import contextlib
import struct
from collections.abc import Iterator, Sequence
from pathlib import Path
from typing import Any

import pytest

from gregoreo.facts.domain.port import (
    Acknowledged,
    Block,
    EndCode,
    LabelledSamples,
    LabelledSeries,
    Owed,
    RefusalCode,
    Samples,
    StreamEnded,
)
from gregoreo.facts.domain.scraping import ScrapersConfig
from gregoreo.facts.infrastructure.medium import MemoryMedium
from gregoreo.facts.infrastructure.port_codec import OPENING, encode
from gregoreo.ingest.application.store import TimeSeriesStore
from tests.medium_tools import PortSpy, files
from tests.port_client import (
    NO_FACTS,
    Reporter,
    by_id,
    host_labels,
    labelled,
    socket_directory,
)
from tests.port_serving import (
    LIMIT,
    Loop,
    a_byte_at_a_time,
    frames_of,
    heard,
    port_store,
    received,
    seeded,
    stuck,
    up_to,
    wide,
    written,
)
from tests.stores import copied


@pytest.fixture
def path() -> Iterator[Path]:
    with socket_directory() as directory:
        yield directory / "port"


# --- where a frame ends ----------------------------------------------------------------


def _three_frames(a: int, b: int) -> list[bytes]:
    """Labels; two blocks, the first odd; no facts. The first has padding, and the second
    is a whole frame too if its last block has not come yet."""
    frames = [
        encode(labelled(2, "a", "b", "new")),
        encode(Samples((Block(3, 0, (1.0,), (a,)), Block(4, 0, (2.0, 3.0), (a, b))))),
        encode(NO_FACTS),
    ]
    (length,) = struct.unpack("<I", frames[0][:4])
    assert length % 8, "the first frame has no padding"
    return frames


def _served(path: Path, medium: MemoryMedium, pieces: Sequence[bytes]) -> tuple[bytes, Any, Any]:
    """`pieces` sent one after another to a new `ingest`, each served before the next: what
    it answered, the medium then, and the samples in the log."""
    medium = copied(medium)
    with port_store(medium) as store, Loop(store, path) as loop:
        client = loop.raw()
        for piece in pieces:
            client.sendall(piece)
            loop.settle()
        answer, ended = received(client)
        assert not ended
        return answer, files(medium), written(store)


def test_how_the_bytes_arrive_changes_nothing(path: Path) -> None:
    medium, a, b = seeded()
    stream = OPENING + b"".join(_three_frames(a, b))
    whole = _served(path, medium, [stream])
    answer, _, written = whole
    assert [type(frame) for frame in frames_of(answer)] == [Owed, *[Acknowledged] * 3]
    assert up_to(frames_of(answer)) == [3, 6, 6]
    assert written[2:] == [
        *((host, 2, 1.0) for host in ("a", "b", "new")),
        *(("a", 3, 1.0), ("a", 4, 2.0), ("b", 4, 3.0)),
    ]
    assert _served(path, medium, [bytes([byte]) for byte in stream]) == whole
    for cut in range(1, len(stream)):
        assert _served(path, medium, [stream[:cut], stream[cut:]]) == whole, f"cut at {cut}"


def test_a_frame_that_stops_at_the_end_of_a_block_is_not_whole(path: Path) -> None:
    # Its first block alone decodes. Settled then, the second block would be read as
    # the head of a frame, and the client be told of one number too few.
    medium, a, b = seeded()
    _, frame, _ = _three_frames(a, b)
    with port_store(medium) as store, Loop(store, path) as loop:
        before = files(medium)
        client = loop.raw(OPENING + frame[: 8 + 16 + 16])
        loop.settle()
        assert (received(client), files(medium)) == ((b"", False), before)
        client.sendall(frame[8 + 16 + 16 :])
        loop.settle()
        assert up_to(frames_of(received(client)[0])) == [3]


def test_a_frame_is_whole_with_its_padding_and_not_before(path: Path) -> None:
    medium, a, b = seeded()
    first, *_ = _three_frames(a, b)
    with port_store(medium) as store, Loop(store, path) as loop:
        before = files(medium)
        client = loop.raw(OPENING + first[:-1])
        loop.settle()
        assert (received(client), files(medium)) == ((b"", False), before)
        client.sendall(b"\1")  # the last byte of the padding, which must be 0
        loop.settle()
        answer, ended = received(client)
        [last] = frames_of(answer)
        assert isinstance(last, StreamEnded)
        assert (last.code, ended, files(medium)) == (EndCode.BAD_BODY, True, before)


def test_the_largest_frame_comes_in_pieces_and_is_held_once(path: Path) -> None:
    # Larger than a socket holds, so no single receive can give it.
    count = (LIMIT - 32) // 16  # the labels and the count take 32 bytes
    samples = tuple((time, 1.0) for time in range(1, count + 1))
    frame = encode(LabelledSamples((LabelledSeries(tuple(host_labels("a").items()), samples),)))
    assert LIMIT - 16 < len(frame) - 8 <= LIMIT
    with port_store() as store, Loop(store, path) as loop:
        client = loop.client()
        client.send_bytes(frame)
        loop.settle()
        [spied] = loop.listener.accepted
        assert spied.received == len(OPENING) + len(frame)
        assert max(asked for asked, _ in spied.reads) <= LIMIT + 8
        told = client.read(), client.read()
        assert up_to([f for f in told if f is not None]) == [count]
        assert len(written(store)) == count


# --- whose turn it is ------------------------------------------------------------------


def test_a_client_that_sends_half_a_frame_delays_nobody(path: Path) -> None:
    with port_store() as store, Loop(store, path) as loop:
        half = encode(labelled(1, "half"))
        silent = loop.raw(OPENING + half[:20])
        loop.settle()
        other_side = loop.listener.accepted[0]
        reads = len(other_side.reads)
        good = loop.client()
        for time in range(1, 6):
            assert good.report(labelled(time, "good")).up_to == time
        # Nor is it looked at again before it sends something.
        assert len(other_side.reads) == reads
        assert other_side.received == len(OPENING) + 20
        assert received(silent) == (b"", False)
        assert written(store) == [("good", time, 1.0) for time in range(1, 6)]
        silent.sendall(half[20:])
        loop.settle()
        assert up_to(frames_of(received(silent)[0])) == [1]


def test_clients_are_served_in_turn_one_frame_each(path: Path) -> None:
    with port_store() as store, Loop(store, path) as loop:
        names = ("a", "b", "c")
        clients = {name: loop.raw() for name in names}
        for name, client in clients.items():
            frames = [encode(labelled(time, name)) for time in (1, 2, 3)]
            client.sendall(OPENING + b"".join(frames))
        batches = _batches(store)
        while True:
            before = len(batches)
            if not loop.round():
                break
            hosts = [host for hosts in batches[before:] for host in hosts]
            assert len(set(hosts)) == len(hosts), f"two frames of one client in a round: {hosts}"
        assert [sorted(h for hosts in batches[n : n + 3] for h in hosts) for n in (0, 3, 6)] == [
            list(names)
        ] * 3


def _batches(store: TimeSeriesStore) -> list[list[str]]:
    """The hosts of each batch the store is given from now on."""
    given: list[list[str]] = []
    append_batch = store.append_batch

    def noted(samples: Any) -> Any:
        batch = list(samples)
        given.append([dict(labels)["host"] for labels, _, _ in batch])
        return append_batch(batch)

    vars(store)["append_batch"] = noted
    return given


# --- a client that does not read ----------------------------------------------------------


def test_a_client_that_never_reads_stops_alone_and_loses_nothing(path: Path) -> None:
    # The largest acknowledgements a client can ask for, and not one is read.
    count = 3
    frames = [encode(wide(time, "greedy")) for time in range(1, count + 1)]
    with port_store() as store, Loop(store, path) as loop:
        greedy, other_side = stuck(loop, frames)
        loop.settle()  # and does not spin on a socket that is readable but not wanted
        # Its first acknowledgement did not fit, so its second frame was not read.
        assert written(store) == [("greedy", 1, 1.0)]
        assert other_side.received == len(OPENING) + len(frames[0])
        reads, sends = len(other_side.reads), len(other_side.sends)
        good = loop.client()
        for time in range(1, 6):
            assert good.report(labelled(time, "good")).up_to == time
        assert (len(other_side.reads), len(other_side.sends)) == (reads, sends)
        # It reads after all, a little at a time.
        answer = b""
        with contextlib.suppress(BlockingIOError):  # until there is no more
            while True:
                answer += greedy.recv(1_000)
                loop.settle()
        assert up_to(frames_of(answer)) == [2_501, 5_002, 7_503]
        assert [time for host, time, _ in written(store) if host == "greedy"] == [1, 2, 3]


def test_an_acknowledgement_sent_a_byte_at_a_time_is_whole_before_the_next_frame_is_read(
    path: Path,
) -> None:
    # `Spied` refuses a receive while any of it is unsent.
    medium, a, b = seeded()
    frames = _three_frames(a, b)
    expected, *_ = _served(path, medium, [OPENING, *frames])
    with port_store(medium) as store, Loop(store, path) as loop:
        client = loop.raw()
        [other_side] = loop.listener.accepted
        other_side.takes = a_byte_at_a_time()
        client.sendall(OPENING + b"".join(frames))
        assert heard(loop, client) == (expected, False)
        assert sum(taken for _, taken in other_side.sends) == len(expected)
        assert max(taken for _, taken in other_side.sends) == 1


def test_a_client_that_leaves_with_its_acknowledgement_unread_is_forgotten(path: Path) -> None:
    with port_store() as store, Loop(store, path) as loop:
        greedy, _ = stuck(loop, [encode(wide(1, "greedy")), encode(wide(2, "greedy"))])
        loop.settle()
        assert loop.connections == 1
        greedy.close()
        loop.settle()
        assert loop.connections == 0
        assert written(store)[0] == ("greedy", 1, 1.0)  # and stays settled


# --- what a frame costs -----------------------------------------------------------------


def test_a_frame_costs_one_write_and_one_send(path: Path) -> None:
    spy = PortSpy(MemoryMedium())
    with port_store(spy) as store, Loop(store, path, spy.calls) as loop:
        client = loop.client()
        first = client.report(labelled(1, "a", "b"))
        ids = [series_id for series_id, _ in first.series]
        [other_side] = loop.listener.accepted
        # The state is told in the same send as the first acknowledgement.
        assert len(other_side.sends) == 1
        for time in range(2, 7):
            spy.calls.clear()
            reads = len(other_side.reads)
            client.report(by_id(time, *ids))
            made = [c for c in spy.calls if c == "send" or c.startswith("append wal/")]
            assert [c.split()[0] for c in made] == ["append", "send"]  # durable, then told
            assert len(other_side.reads) - reads <= 3
        # A frame of no facts is answered and writes nothing.
        spy.calls.clear()
        client.report(NO_FACTS)
        assert (spy.changes[-1:], spy.calls) == (spy.changes[-1:], ["send"])


# --- the store's rules, seen from a client --------------------------------------------------


def test_a_series_dropped_while_frames_name_its_id_is_code_14_for_it_alone(path: Path) -> None:
    with port_store() as store, Loop(store, path) as loop:
        client = loop.client()
        [(gone, _), (kept, _)] = client.report(labelled(1, "gone", "kept")).series
        # In flight: sent, and not read yet.
        for time in (2, 3):
            client.send(by_id(time, gone, kept))
        store.drop_series(host_labels("gone"), "a test")
        for _ in range(2):
            refused = client.acknowledged().refused
            assert [(r.place, r.code) for r in refused] == [(1, RefusalCode.SERIES_DROPPED)]
        assert written(store)[2:] == [("kept", 2, 1.0), ("kept", 3, 1.0)]


def test_two_replicas_of_a_scraper_by_id_write_once_and_still_fail_over(path: Path) -> None:
    def sent(replica: str) -> dict[str, str]:
        return {**host_labels("a"), "gregoreo_cluster": "eu", "__replica__": replica}

    with port_store(scrapers=ScrapersConfig()) as store, Loop(store, path) as loop:
        one, two = Reporter(loop.client()), Reporter(loop.client())
        for time in (1, 2, 3):
            assert one.report(time, [(sent("one"), 1.0)]) == []
            assert two.report(time, [(sent("two"), 2.0)]) == []
        [(series_id, _)] = one.series.values()
        assert [i for i, _ in two.series.values()] == [series_id]
        assert written(store) == [("a", time, 1.0) for time in (1, 2, 3)]
        # The leader falls silent for longer than its timeout.
        assert two.report(30_004, [(sent("two"), 2.0)]) == []
        assert one.report(30_004, [(sent("one"), 1.0)]) == []
        assert written(store)[3:] == [("a", 30_004, 2.0)]
