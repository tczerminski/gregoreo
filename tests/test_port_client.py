"""The tests' own client of the port, against bytes written from the page.

Everything that is tested through it rests on it: one that let a wrong
acknowledgement pass would let a wrong server pass. Here `ingest` is the other end of
a socket pair, and says what the test wants.
"""

import socket
from collections.abc import Iterator

import pytest

from gregoreo.facts.domain import ErrorValue, bundle, port
from gregoreo.facts.domain.delivery import NotificationName, ReportedDelivery, ReportedFailure
from gregoreo.facts.domain.owed import Owed
from gregoreo.facts.domain.port import (
    Acknowledged,
    BadFrame,
    Frame,
    LabelledSamples,
    LabelledSeries,
    ProblemClosed,
    Refusal,
    Samples,
    StreamEnded,
)
from gregoreo.facts.infrastructure.port_codec import encode
from tests import port_bundles
from tests.port_client import PortClient, Reporter, StreamOver
from tests.test_port_codec import framed

ONE = LabelledSamples((LabelledSeries((("__name__", "up"),), ((1, 1.0), (2, 1.0))),))
# PROBLEM_OPEN, delivery, fact 3, at 0: written by hand from the page.
PROBLEM = bytes.fromhex(
    "25 00 00 00 82 00 00 00"
    "03 00 00 00 00 00 00 00 01 00 00 00 00 00 00 00 00"
    "08 00 6e 6f 74 69 66 69 65 72 01 00 45 00 00 00 00 00 00 00 00 00 00"
)


@pytest.fixture
def ends() -> Iterator[tuple[PortClient, socket.socket]]:
    """A client, and the socket `ingest` would hold."""
    ours, its = socket.socketpair()
    with PortClient(ours, lambda: None) as client, its:
        assert its.recv(100) == bytes.fromhex("47 52 45 47 01 00 00 00")
        yield client, its


def _answers(its: socket.socket, *frames: Frame | bytes) -> None:
    its.sendall(b"".join(f if isinstance(f, bytes) else encode(f) for f in frames))


def test_it_counts_its_reports_and_takes_what_it_is_told(
    ends: tuple[PortClient, socket.socket],
) -> None:
    client, its = ends
    _answers(its, PROBLEM, Owed.Summary(1, 3), Acknowledged(2, ((7, 0),), ()))
    client.send(ONE)
    client.send(Samples(()))
    ack = client.acknowledged()
    assert (ack.series, client.settled, client.owed) == (((7, 0),), 2, Owed.Summary(1, 3))
    assert list(client.problems) == [3]
    _answers(its, ProblemClosed(3), Acknowledged(2, (), ()))
    client.acknowledged()
    assert client.problems == {}


def test_it_counts_the_reports_of_a_sender_of_notifications(
    ends: tuple[PortClient, socket.socket],
) -> None:
    client, its = ends
    name = NotificationName("cpu", "v1", None, 3)
    one, lost = ReportedDelivery(name, 1, ()), ReportedFailure(name, 1, ErrorValue("E", ""))
    client.send(port.ReportedDelivered((one, one, one)))
    client.send(port.ReportedDeliveryFailed((lost, lost)))
    refused = (Refusal(3, 13, "not owed"),)
    _answers(its, Owed.Summary(0, 0), Acknowledged(3, (), refused), Acknowledged(5, (), ()))
    assert client.acknowledged().refused == refused
    assert client.acknowledged().up_to == client.settled == 5


@pytest.mark.parametrize(
    "wrong",
    [
        Acknowledged(1, ((7, 0),), ()),
        Acknowledged(3, ((7, 0),), ()),
        Acknowledged(2, (), ()),
        Acknowledged(2, ((7, 0),), (Refusal(3, 7, ""),)),
        Acknowledged(2, ((7, 0),), (Refusal(0, 7, ""),)),
        Acknowledged(2, ((7, 0),), (Refusal(2, 7, ""), Refusal(1, 7, ""))),
    ],
)
def test_it_refuses_an_acknowledgement_of_other_reports(
    ends: tuple[PortClient, socket.socket], wrong: Acknowledged
) -> None:
    client, its = ends
    _answers(its, Owed.Summary(0, 0), wrong)
    with pytest.raises(AssertionError):
        client.report(ONE)


def _two_removals() -> bundle.Bundle:
    kind = bundle.Bundle.FactKind.CHECK_REMOVED
    reports = tuple(bundle.Bundle.Report(kind, lsn, b"up") for lsn in (500, 600))
    return bundle.Bundle(port_bundles.LOG_ID, 900, reports)


def test_it_counts_the_reports_of_a_bundle_and_takes_either_answer(
    ends: tuple[PortClient, socket.socket],
) -> None:
    client, its = ends
    old = (2, 15, 1_200, "old")
    _answers(its, Owed.Summary(0, 0), framed(133, port_bundles.accepted(2, 900, 0)))
    assert client.report_bundle(_two_removals()) == bundle.Accepted(2, (900, 0))
    # The refused ones have their numbers too, and a frame of another kind goes on from there.
    _answers(its, framed(134, port_bundles.refused(4, old)), Acknowledged(6, ((7, 0),), ()))
    client.send(_two_removals())
    client.send(ONE)
    assert client.answered() == bundle.Refused(4, (bundle.BundleRefusal(*old),))
    assert client.acknowledged().up_to == client.settled == 6


@pytest.mark.parametrize(
    "wrong",
    [
        framed(133, port_bundles.accepted(1, 900, 901)),
        framed(133, port_bundles.accepted(2, 900)),
        framed(133, port_bundles.accepted(2, 900, 901, 902)),
        framed(134, port_bundles.refused(2, (3, 16, 0, ""))),
        framed(134, port_bundles.refused(3, (1, 16, 0, ""))),
        Acknowledged(2, (), ()),
    ],
    ids=["number", "an LSN too few", "an LSN too many", "place", "refused number", "kind"],
)
def test_it_refuses_an_answer_to_another_bundle(
    ends: tuple[PortClient, socket.socket], wrong: Frame | bytes
) -> None:
    client, its = ends
    _answers(its, Owed.Summary(0, 0), wrong)
    with pytest.raises(AssertionError):
        client.report_bundle(_two_removals())


def test_it_refuses_the_answer_of_a_bundle_to_any_other_frame(
    ends: tuple[PortClient, socket.socket],
) -> None:
    client, its = ends
    _answers(its, Owed.Summary(0, 0), framed(133, port_bundles.accepted(2, 900, 901)))
    with pytest.raises(AssertionError, match="the wrong answer"):
        client.report(ONE)


def test_it_refuses_an_acknowledgement_before_the_state_or_of_nothing(
    ends: tuple[PortClient, socket.socket],
) -> None:
    client, its = ends
    _answers(its, Acknowledged(0, (), ()), Owed.Summary(0, 0), Acknowledged(0, (), ()))
    client.send(Samples(()))
    with pytest.raises(AssertionError, match="before the state"):
        client.acknowledged()
    with pytest.raises(AssertionError, match="of nothing"):
        client.acknowledged()


def test_it_skips_a_kind_it_does_not_know(ends: tuple[PortClient, socket.socket]) -> None:
    client, its = ends
    # 9 bytes nobody can read, and padding.
    _answers(its, b"\x09\0\0\0\xc8\0\0\0" + b"\xff" * 9 + bytes(7), Owed.Summary(0, 0))
    assert client.read() == Owed.Summary(0, 0)


@pytest.mark.parametrize("bad", [b"\x01\0\0\0\x84\0\0\0" + bytes(8), b"\x01\0\x04\0\x84\0\0\0"])
def test_a_frame_that_does_not_follow_the_page_closes_its_connection(
    ends: tuple[PortClient, socket.socket], bad: bytes
) -> None:
    client, its = ends
    _answers(its, bad)
    with pytest.raises(BadFrame):
        client.read()
    assert its.recv(1) == b""


def test_it_says_how_a_stream_ended(ends: tuple[PortClient, socket.socket]) -> None:
    client, its = ends
    _answers(its, StreamEnded(4, "a reason"))
    its.close()
    with pytest.raises(StreamOver) as over:
        client.report(ONE)  # its bytes go nowhere, and what it was told is still read
    assert over.value.ended == StreamEnded(4, "a reason")
    with pytest.raises(StreamOver) as over:
        client.acknowledged()
    assert over.value.ended is None


def test_a_frame_cut_short_is_an_end_without_a_word(
    ends: tuple[PortClient, socket.socket],
) -> None:
    client, its = ends
    _answers(its, encode(Owed.Summary(0, 0))[:-1])
    its.close()
    assert client.read() is None


def test_it_does_not_wait_for_an_answer_that_will_not_come(
    ends: tuple[PortClient, socket.socket],
) -> None:
    client, _ = ends
    with pytest.raises(TimeoutError):
        client.report(ONE)


def test_a_reporter_goes_back_to_labels_for_a_dropped_series(
    ends: tuple[PortClient, socket.socket],
) -> None:
    client, its = ends
    a, b = {"__name__": "a"}, {"__name__": "b"}
    reporter = Reporter(client)
    _answers(its, Owed.Summary(0, 0), Acknowledged(2, ((7, 0), (8, 0)), ()))
    assert reporter.report(1, [(a, 1.0), (b, 1.0)]) == []
    dropped, late = Refusal(1, 14, ""), Refusal(2, 7, "late")
    _answers(its, Acknowledged(4, (), (dropped, late)), Acknowledged(5, ((9, 0),), ()))
    assert reporter.report(2, [(a, 2.0), (b, 2.0)]) == [late]
    assert [i for i, _ in reporter.series.values()] == [8, 9]
    assert reporter.dropped == 1
