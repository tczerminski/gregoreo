"""Deliveries reported through the port: real sockets, a real store, bytes of the page.

The client's bytes are put together from gregoreo/facts/docs/port.md
(tests/port_deliveries.py), and what a restart finds is read back from the log. The loop is
taken a round at a time (tests/port_serving.py), so nothing waits and no test sleeps.
"""

import errno
import socket
import struct
from collections.abc import Iterator, Sequence
from pathlib import Path
from typing import NoReturn

import pytest

from gregoreo.facts.domain import Delivered, DeliveryFailed, Receipt, SampleAppended, port
from gregoreo.facts.domain.delivery import NotificationName
from gregoreo.facts.domain.owed import Owed
from gregoreo.facts.domain.port import Acknowledged, ProblemOpen, StreamEnded
from gregoreo.facts.infrastructure.medium import MemoryMedium, SimulatedCrash
from gregoreo.facts.infrastructure.port_codec import OPENING
from gregoreo.ingest.application import TimeSeriesStore
from tests.faults import for_each_failure
from tests.medium_tools import files
from tests.port_client import StreamOver, labelled, socket_directory
from tests.port_deliveries import (
    DELIVERED,
    DELIVERY_FAILED,
    REMOVED,
    body,
    delivered,
    failed,
    named,
    notification,
)
from tests.port_serving import LIMIT, Loop, frames_of, received, up_to
from tests.stores import events_from, log_of
from tests.test_port_codec import framed
from tests.test_reported_deliveries import (
    by_host,
    facts,
    firing,
    grouped,
    names,
    opened,
    owing,
    sent,
    to_announce,
)
from tests.test_reported_deliveries import failed as failure

ALICE = ("alice", "slack", "#oncall", "msg-1")
FULL = ("r" * 1_024, "c" * 1_024, "t" * 1_024, "f" * 1_024)  # the largest receipt


@pytest.fixture
def path() -> Iterator[Path]:
    with socket_directory() as directory:
        yield directory / "port"


@pytest.fixture
def medium() -> MemoryMedium:
    return MemoryMedium()


def frame_of(*reported: NotificationName, receipts: Sequence[Sequence[str]] = ()) -> bytes:
    """DELIVERED of these, each with `receipts`."""
    return framed(DELIVERED, body(*(delivered(named(name), receipts) for name in reported)))


def failed_frame(*reported: NotificationName) -> bytes:
    return framed(DELIVERY_FAILED, body(*(failed(named(name)) for name in reported)))


def told_whole(medium: MemoryMedium) -> list[NotificationName]:
    """Each name the log has as delivered, once for each time it is there."""
    return [
        one.name
        for fact in facts(medium)
        if isinstance(fact, Delivered)
        for one in fact.deliveries
        if one.last
    ]


def refusals(answer: bytes) -> list[tuple[int, int]]:
    """(place, code) of the refusals of the last acknowledgement."""
    *_, ack = [frame for frame in frames_of(answer) if isinstance(frame, Acknowledged)]
    return [(refusal.place, refusal.code) for refusal in ack.refused]


# --- what goes in, and what comes back ----------------------------------------------------------


def test_three_reports_the_second_not_owed(path: Path, medium: MemoryMedium) -> None:
    with opened(medium) as store, Loop(store, path) as loop:
        a, b, c = owing(store, "a", "b", "c")
        frame = framed(
            DELIVERED,
            body(
                delivered(named(a), [ALICE], at=501),
                delivered(named(firing("b", c.lsn))),
                delivered(named(c), at=503),
            ),
        )
        client = loop.raw(OPENING + frame)
        loop.settle()
        answer, ended = received(client)
        # OWED with the new count, whose bytes are the page's, and then the acknowledgement.
        owed = framed(132, struct.pack("<QQ", 1, b.lsn))
        assert answer.startswith(owed)
        length, kind, number, series, refused = struct.unpack_from("<IB3xQII", answer, len(owed))
        assert (kind, number, series, refused) == (128, 3, 0, 1)
        place, code, text = struct.unpack_from("<IHH", answer, len(owed) + 24)
        assert (place, code) == (2, 13)
        assert 0 < text <= 256
        assert length == 16 + 8 + text
        assert len(answer) == len(owed) + 8 + length + -length % 8
        assert not ended
        [told] = [fact for fact in facts(medium) if isinstance(fact, Delivered)]
        assert [(one.name, one.at, one.receipts) for one in told.deliveries] == [
            (a, 501, (Receipt(*ALICE),)),
            (c, 503, ()),
        ]
        # On a new stream it is refused whole, and writes nothing.
        before = files(medium)
        client = loop.raw(OPENING + frame)
        loop.settle()
        answer, _ = received(client)
        assert answer.startswith(owed)
        assert refusals(answer) == [(1, 13), (2, 13), (3, 13)]
        assert files(medium) == before


def test_a_failure_then_a_delivery_as_a_client_hears_them(path: Path, medium: MemoryMedium) -> None:
    with opened(medium) as store, Loop(store, path) as loop:
        first, a, b = owing(store, "first", "a", "b")
        client = loop.raw(OPENING + frame_of(first))
        loop.settle()
        received(client)
        client.sendall(failed_frame(a) + failed_frame(b) + failed_frame(first) + frame_of(a))
        loop.settle()
        answer, _ = received(client)
        [opened_, one, two, three, closed, owed, four] = frames_of(answer)
        assert isinstance(opened_, ProblemOpen)
        assert (opened_.problem.kind, opened_.problem.subject) == ("delivery_failed", "deliver")
        assert opened_.problem.error.type == "OSError"
        assert opened_.problem.error.message == "no route"
        assert up_to([one, two, three, four]) == [2, 3, 4, 5]
        assert closed == port.ProblemClosed(opened_.problem.id)
        assert owed == Owed.Summary(1, b.lsn)
        assert isinstance(three, Acknowledged)
        assert [(refusal.place, refusal.code) for refusal in three.refused] == [(1, 13)]


def test_a_sender_and_a_gateway_share_ingest(path: Path, medium: MemoryMedium) -> None:
    # What one client's sample decides, another reports; each hears of it in its own stream.
    with opened(medium) as store, Loop(store, path) as loop:
        gateway, sender = loop.client(), loop.client()
        for time, value in enumerate((1.0, 0.0, 1.0), 1):
            assert gateway.report(labelled(time, "a", value=value)).refused == ()
            assert gateway.owed is not None
            [name] = names(store)
            assert gateway.owed == Owed.Summary(1, name.lsn)
            assert len(gateway.problems) == 1  # somebody reported a failure
            assert sender.report(port.ReportedDelivered((sent(name),))).up_to == 2 * time - 1
            assert (sender.owed, sender.problems) == (Owed.Summary(0, 0), {})
            assert sender.report(port.ReportedDeliveryFailed((failure(name),))).refused
        assert len(told_whole(medium)) == 3


def test_a_delivery_too_large_for_the_log_ends_neither_ingest_nor_its_stream(
    path: Path, medium: MemoryMedium
) -> None:
    medium = to_announce(medium, wide=["w"], narrow=["a", "b"])
    with opened(medium, [grouped()]) as store, Loop(store, path) as loop:
        name = by_host(store)
        client = loop.raw(OPENING + frame_of(name["w"], name["a"], receipts=[FULL]))
        loop.settle()
        client.sendall(frame_of(name["w"], receipts=[FULL]) + frame_of(name["b"]))
        loop.settle()
        answer, ended = received(client)
        acks = [frame for frame in frames_of(answer) if isinstance(frame, Acknowledged)]
        assert [[(r.place, r.code) for r in ack.refused] for ack in acks] == [
            [(1, 12)],
            [(1, 12)],
            [],
        ]
        assert (up_to(acks), ended) == ([2, 3, 4], False)
        assert (told_whole(medium), names(store)) == ([name["a"], name["b"]], [name["w"]])


def test_a_failure_too_large_for_the_log_ends_neither_ingest_nor_its_stream(
    path: Path, medium: MemoryMedium
) -> None:
    medium = to_announce(medium, wide=["w"], narrow=["a", "b"])
    with opened(medium, [grouped()]) as store, Loop(store, path) as loop:
        name = by_host(store)
        large = framed(DELIVERY_FAILED, body(failed(named(name["w"]), "😀" * 128, "😀" * 512)))
        client = loop.raw(OPENING + frame_of(name["a"]) + large + failed_frame(name["b"]) + large)
        loop.settle()
        answer, ended = received(client)
        _, one, two, problem, three, four = frames_of(answer)
        assert (up_to([one, two, three, four]), ended) == ([1, 2, 3, 4], False)
        assert isinstance(two, Acknowledged)
        assert [(r.place, r.code) for r in two.refused] == [(1, 12)]
        assert isinstance(problem, ProblemOpen)
        assert problem.problem.error.type == "OSError"
        assert [ack.refused for ack in (one, three, four) if isinstance(ack, Acknowledged)] == [
            ()
        ] * 3
        assert names(store) == [name["b"], name["w"]]


@pytest.mark.parametrize("kind", [DELIVERED, DELIVERY_FAILED])
def test_a_full_frame_of_refusals_is_answered_in_one_frame(
    path: Path, medium: MemoryMedium, kind: int
) -> None:
    name = notification(about=REMOVED, check="", version="")
    report = delivered(name) if kind == DELIVERED else failed(name, "", "")
    most = (LIMIT - 4) // len(report)
    with opened(medium) as store, Loop(store, path) as loop:
        before = files(medium)
        client = loop.client()
        client.send_bytes(framed(kind, body(*[report] * most)))
        assert client.read() == Owed.Summary(0, 0)
        ack = client.read()
        assert isinstance(ack, Acknowledged)
        assert ack.up_to == most == len(ack.refused)
        assert {refusal.code for refusal in ack.refused} == {13}
        assert files(medium) == before


# --- the end of a stream -----------------------------------------------------------------------


@pytest.mark.parametrize("kind", [DELIVERED, DELIVERY_FAILED])
def test_nothing_of_a_bad_frame_is_written_and_nothing_after_it(
    path: Path, medium: MemoryMedium, kind: int
) -> None:
    with opened(medium) as store, Loop(store, path) as loop:
        first, a, b = owing(store, "first", "a", "b")
        report = delivered if kind == DELIVERED else failed
        bad = framed(kind, body(report(named(a)), report(notification(about=2))))
        before = facts(medium)
        client = loop.raw(OPENING + frame_of(first) + bad + frame_of(b) + failed_frame(b))
        loop.settle()
        answer, ended = received(client)
        *_, ack, last = frames_of(answer)
        assert (up_to([ack]), ended) == ([1], True)
        assert isinstance(last, StreamEnded)
        assert last.code == port.EndCode.BAD_BODY
        assert last.text
        assert told_whole(medium) == [first]
        assert len(facts(medium)) == len(before) + 2  # Delivered and DeliveryRestored
        assert names(store) == [a, b]
        # On a new stream the sender goes on without it.
        client = loop.raw(OPENING + frame_of(b))
        loop.settle()
        assert refusals(received(client)[0]) == []
        assert names(store) == [a]


@pytest.mark.parametrize("ends", [framed(1, b"\0"), framed(6, b""), bytes(4) + b"\x80" + bytes(3)])
def test_deliveries_behind_the_end_of_their_stream_are_not_read(
    path: Path, medium: MemoryMedium, ends: bytes
) -> None:
    with opened(medium) as store, Loop(store, path) as loop:
        [a] = owing(store, "a")
        before = files(medium)
        client = loop.raw(OPENING + ends + frame_of(a) + failed_frame(a))
        loop.settle()
        answer, ended = received(client)
        assert ([type(frame) for frame in frames_of(answer)], ended) == ([StreamEnded], True)
        assert (files(medium), names(store)) == (before, [a])


def test_a_sender_that_closes_its_side_has_its_whole_frames_settled(
    path: Path, medium: MemoryMedium
) -> None:
    with opened(medium) as store, Loop(store, path) as loop:
        a, b = owing(store, "a", "b")
        client = loop.raw(OPENING + frame_of(a) + frame_of(b)[:-1])
        client.shutdown(socket.SHUT_WR)
        loop.settle()
        answer, ended = received(client)
        assert (up_to(frames_of(answer)), ended) == ([1], True)
        assert (told_whole(medium), names(store)) == ([a], [b])


# --- a log that fails ----------------------------------------------------------------------------


@pytest.mark.parametrize(
    "error",
    [
        OSError(errno.EIO, "Input/output error"),
        BlockingIOError(errno.EAGAIN, "a disk that would block"),
        ValueError("a refusal the port has no code for"),
        TypeError("a bug"),
    ],
    ids=repr,
)
@pytest.mark.parametrize("command", ["report_delivered", "report_delivery_failed"])
def test_what_the_store_raises_leaves_the_server_and_nobody_is_told(
    path: Path, medium: MemoryMedium, command: str, error: Exception
) -> None:
    def fails(_reports: object) -> NoReturn:
        raise error

    with opened(medium) as store, Loop(store, path) as loop:
        [a] = owing(store, "a")
        frame = frame_of(a) if command == "report_delivered" else failed_frame(a)
        client = loop.raw(OPENING + frame)
        vars(store)[command] = fails
        with pytest.raises(type(error)) as raised:
            loop.settle()
        assert raised.value is error
        assert loop.listener.accepted[0].sends == []
        assert received(client) == (b"", False)


def crashed_at(
    path: Path, medium: MemoryMedium, write: int, frame: bytes, store: TimeSeriesStore
) -> None:
    """`ingest` dies at the `write`th write of `frame`, and nobody is told anything."""
    with Loop(store, path) as loop:
        client = loop.raw(OPENING + frame)
        medium.fail_after(write)
        with pytest.raises(SimulatedCrash):
            loop.settle()
        assert received(client) == (b"", False)


def test_a_crash_after_the_first_of_two_records_and_the_frame_again(
    path: Path, medium: MemoryMedium
) -> None:
    # Ten of the largest receipts are 41 KB, so two such deliveries take two records.
    with opened(medium) as store:
        a, b = owing(store, "a", "b")
        frame = frame_of(a, b, receipts=[FULL] * 10)
        crashed_at(path, medium, 2, frame, store)
    after = medium.crash()
    assert told_whole(after) == [a]
    with opened(after) as store, Loop(store, path) as loop:
        assert names(store) == [b]
        client = loop.raw(OPENING + frame)
        loop.settle()
        assert refusals(received(client)[0]) == [(1, 13)]
        assert store.owed == ()
    assert told_whole(after.crash()) == [a, b]


def test_a_crash_between_the_two_parts_of_one_delivery_and_the_frame_again(
    path: Path, medium: MemoryMedium
) -> None:
    # A leading part says who was told and delivers nothing: the report is taken again.
    with opened(medium) as store:
        [a] = owing(store, "a")
        frame = frame_of(a, receipts=[FULL] * 16)
        crashed_at(path, medium, 2, frame, store)
    after = medium.crash()
    parts = [one for f in facts(after) if isinstance(f, Delivered) for one in f.deliveries]
    assert [(one.name, one.last) for one in parts] == [(a, False)]
    with opened(after) as store, Loop(store, path) as loop:
        assert names(store) == [a]
        client = loop.raw(OPENING + frame)
        loop.settle()
        assert refusals(received(client)[0]) == []
    assert told_whole(after.crash()) == [a]


def test_a_crash_at_any_write_loses_and_repeats_no_delivery(path: Path) -> None:
    hosts = ("a", "b", "c", "d")
    settled: list[str] = []  # what the sender was acknowledged

    def scenario(medium: MemoryMedium) -> None:
        settled.clear()
        with opened(medium) as store, Loop(store, path) as loop:
            a, b, c, d = owing(store, *hosts)
            client = loop.client()
            for name, frame in (
                ("a", port.ReportedDelivered((sent(a),))),
                ("failure", port.ReportedDeliveryFailed((failure(c),))),
                (
                    "b c",  # in two records
                    port.ReportedDelivered(
                        tuple(sent(one, *[Receipt(*FULL)] * 10) for one in (b, c))
                    ),
                ),
                ("d", port.ReportedDelivered((sent(d),))),
            ):
                assert client.report(frame).refused == ()
                settled.append(name)

    def check(medium: MemoryMedium) -> None:
        durable = told_whole(medium)
        with opened(medium) as store, Loop(store, path) as loop:
            # Sent again, the samples are what they were: the same LSNs.
            owing_now = [firing(h, lsn) for h, lsn in zip(hosts, _lsns(store, hosts), strict=True)]
            by_host = dict(zip(hosts, owing_now, strict=True))
            for step in settled:
                if step == "failure":
                    kept = [f for f in facts(medium) if isinstance(f, DeliveryFailed)]
                    assert "SMTPServerDisconnected" in {fact.error.type for fact in kept}
                else:
                    assert {by_host[h] for h in step.split()} <= set(durable), "a delivery is gone"
            assert names(store) == [name for name in owing_now if name not in durable]
            ack = loop.client().report(port.ReportedDelivered(tuple(map(sent, owing_now))))
            assert [(r.place, r.code) for r in ack.refused] == [
                (place, 13) for place, name in enumerate(owing_now, 1) if name in durable
            ]
            assert (store.owed, store.problems()) == ((), ())
        after = medium.crash()
        assert sorted(told_whole(after), key=lambda name: name.order) == owing_now
        with opened(after) as store:
            assert store.owed == ()

    assert for_each_failure(scenario, check) > 10


def _lsns(store: TimeSeriesStore, hosts: Sequence[str]) -> list[int]:
    """The LSN of each host's first sample, which is sent here if the log lacks it."""
    owing_again = store.append_batch([({"__name__": "cpu", "host": h}, 1, 1.0) for h in hosts])
    assert owing_again.rejected == ()
    return [r.lsn for r in events_from(log_of(store)) if isinstance(r.event, SampleAppended)]


def test_a_sender_that_is_ended_learns_the_code(path: Path, medium: MemoryMedium) -> None:
    with opened(medium) as store, Loop(store, path) as loop:
        client = loop.client()
        client.send_bytes(framed(DELIVERED, body(count=1)))
        with pytest.raises(StreamOver) as over:
            client.acknowledged()
        assert over.value.ended is not None
        assert over.value.ended.code == 4
