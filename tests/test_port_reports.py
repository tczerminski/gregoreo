"""`PortReports`, the real `Reports`: one frame, one try, and whether `ingest` settled it.

By the page (gregoreo/facts/docs/port.md): a stream counts its reports from 1, each frame has
one acknowledgement, whose UP_TO is the number of the frame's last report, and before the first
one `ingest` tells its open problems and what is owed. The other side is a real socket
(tests/answering_port.py), and the bytes sent are held to bytes put together from the page.
"""

import contextlib
from collections.abc import Iterator
from pathlib import Path

import pytest

from gregoreo.deliver.adapters.port.reports import PortReports
from gregoreo.deliver.application.ports import Blamed
from gregoreo.facts.domain import ErrorValue, Labels, Receipt, bundle
from gregoreo.facts.domain.delivery import NotificationName, ReportedDelivery, ReportedFailure
from gregoreo.facts.domain.owed import Owed
from gregoreo.facts.domain.port import (
    ProblemClosed,
    ProblemOpen,
    Refusal,
    ReportedDelivered,
    ReportedDeliveryFailed,
    StreamEnded,
)
from gregoreo.facts.domain.problems import Problem
from gregoreo.facts.infrastructure.port_connection import PortConnection, connect
from tests.answering_port import AnsweringPort, Said, ack, ended
from tests.port_client import socket_directory
from tests.port_deliveries import body, delivered, failed, named

ALICE = Receipt("alice", "pager", "+48 600", "m-1")
NAMES = [
    NotificationName("cpu", "v1", Labels.of({"host": "a"}), 7),
    NotificationName("cpu", "v1", None, 9),
]
TWO = ReportedDelivered(
    (ReportedDelivery(NAMES[0], 500, (ALICE,)), ReportedDelivery(NAMES[1], 600, ()))
)
ONE = ReportedDeliveryFailed((ReportedFailure(NAMES[0], 700, ErrorValue("OSError", "down")),))
TOLD = Owed.Summary(2, 7)
# The answers to a BUNDLE, which `deliver` never sends, for two reports settled up to 2.
ACCEPTED = bundle.Accepted(2, (900, 929))
REFUSED = bundle.Refused(2, (bundle.BundleRefusal(1, 15, 1_200, "old"),))
DOWN = ProblemOpen(
    Problem(3, "delivery_failed", "deliver", 3, 1_000, ErrorValue("E", "down"), None), 0
)


def on_the_wire(kind: int, *reports: bytes) -> bytes:
    data = body(*reports)
    return len(data).to_bytes(4, "little") + bytes([kind, 0, 0, 0]) + data + bytes(-len(data) % 8)


TWO_BYTES = on_the_wire(
    2,
    delivered(named(NAMES[0]), [("alice", "pager", "+48 600", "m-1")], at=500),
    delivered(named(NAMES[1]), at=600),
)
ONE_BYTES = on_the_wire(3, failed(named(NAMES[0]), "OSError", "down", at=700))


@pytest.fixture
def path() -> Iterator[Path]:
    with socket_directory() as directory:
        yield directory / "port"


@pytest.fixture
def port(path: Path) -> Iterator[AnsweringPort]:
    with AnsweringPort(path) as port:
        yield port


@pytest.fixture
def reports(port: AnsweringPort) -> Iterator[PortReports]:
    reports = PortReports(port.dial)
    yield reports
    reports.close()


def test_frames_go_one_after_another_on_one_stream(
    port: AnsweringPort, reports: PortReports
) -> None:
    refusal = Refusal(1, 13, "not owed")
    port.answers += [
        Said(DOWN, TOLD, ack(2)),
        Said(ProblemClosed(3), ack(3, refusal)),
        Said(ack(5, Refusal(1, 13, "x"), Refusal(2, 99, "y"))),
    ]
    assert [reports.settle(TWO), reports.settle(ONE), reports.settle(TWO)] == [True] * 3
    assert port.frames == [(1, TWO_BYTES), (1, ONE_BYTES), (1, TWO_BYTES)]


@pytest.mark.parametrize(
    "answer",
    [
        Said(ends=True),
        Said(reset=True),
        Said(TOLD, ends=True),
        Said(TOLD, b"\x10\0\0\0\x80\0\0\0\x02", ends=True),
        Said(silent=True),
        Said(TOLD, b"\x10\0\0\0\x80\0\0\0\x02", silent=True),
        Said(ended(1, "another leader"), ends=True),
        Said(TOLD, ended(99, "a code of a later page"), ends=True),
        Said(TOLD, b"\0\0\0\0\x80\0\1\0"),
        Said(TOLD, ack(0)),
        Said(TOLD, ack(1)),
        Said(TOLD, ack(3)),
        Said(TOLD, ack(2, series=((0, 0),))),
        Said(TOLD, ack(2, Refusal(0, 13, "?"))),
        Said(TOLD, ack(2, Refusal(1, 13, "not owed"), Refusal(3, 13, "?"))),
        Said(TOLD, ACCEPTED, ack(2)),
        Said(TOLD, REFUSED, ack(2)),
    ],
    ids=[
        "the end",
        "a reset",
        "the end after its news",
        "the end inside a frame",
        "silence",
        "silence inside a frame",
        "a last word that blames nobody",
        "a last word of an unknown code",
        "bytes off the page",
        "UP_TO before the frame",
        "UP_TO inside the frame",
        "UP_TO past the frame",
        "a series learnt",
        "a refusal of report 0",
        "a refusal past the frame",
        "ACCEPTED before the acknowledgement",
        "REFUSED before the acknowledgement",
    ],
)
def test_what_is_no_acknowledgement_is_tried_again_on_a_new_stream(
    port: AnsweringPort, reports: PortReports, answer: Said
) -> None:
    port.answers += [answer, Said(TOLD, ack(2)), Said(ack(3))]
    assert reports.settle(TWO) is False
    assert reports.settle(TWO) is True
    assert reports.settle(ONE) is True
    whole = [(1, TWO_BYTES)] if not answer.reset else []  # a reset: it was never read
    assert port.frames == [*whole, (2, TWO_BYTES), (2, ONE_BYTES)]


def test_a_kind_that_deliver_does_not_know_is_skipped(
    port: AnsweringPort, reports: PortReports
) -> None:
    # Unlike an answer to a BUNDLE, which it knows and never asked for.
    later = bytes.fromhex("03 00 00 00 8c 00 00 00 01 02 03 00 00 00 00 00")  # kind 140
    port.answers += [Said(TOLD, later, ack(2)), Said(later, ack(3))]
    assert [reports.settle(TWO), reports.settle(ONE)] == [True, True]
    assert port.frames == [(1, TWO_BYTES), (1, ONE_BYTES)]


def test_a_new_stream_counts_from_1_again(port: AnsweringPort, reports: PortReports) -> None:
    port.answers += [Said(TOLD, ack(2)), Said(ends=True), Said(TOLD, ack(1)), Said(ack(3))]
    assert reports.settle(TWO) is True
    assert reports.settle(ONE) is False
    assert reports.settle(ONE) is True
    assert reports.settle(TWO) is True
    assert [number for number, _ in port.frames] == [1, 1, 2, 2]


@pytest.mark.parametrize("word", [(), (ended(1, "a stop"),)], ids=["no word", "a last word"])
def test_a_stream_that_ended_since_the_last_frame_costs_no_try(
    port: AnsweringPort, reports: PortReports, word: tuple[StreamEnded, ...]
) -> None:
    # `ingest` was started again between two portions: nothing was sent to the old one.
    port.answers += [Said(TOLD, ack(2)), Said(TOLD, ack(1))]
    assert reports.settle(TWO) is True
    port.hang_up(*word)
    assert reports.settle(ONE) is True
    assert port.frames == [(1, TWO_BYTES), (2, ONE_BYTES)]


@pytest.mark.parametrize("code", [2, 3, 4])
def test_a_last_word_that_blames_the_frame_is_raised_with_its_text(
    port: AnsweringPort, reports: PortReports, code: int
) -> None:
    port.answers.append(Said(TOLD, ended(code, "what is wrong with it"), ends=True))
    with pytest.raises(Blamed, match=rf"\b{code}\b.*what is wrong with it"):
        reports.settle(TWO)
    assert port.frames == [(1, TWO_BYTES)]


def test_where_nobody_listens_nothing_is_acknowledged_until_somebody_does(path: Path) -> None:
    dials = 0

    def dial() -> PortConnection:
        nonlocal dials
        dials += 1
        return connect(path, 10.0)

    reports = PortReports(dial)
    assert [reports.settle(TWO), reports.settle(TWO)] == [False, False]
    assert dials == 2  # one connect a try
    with AnsweringPort(path, Said(TOLD, ack(2))) as port:
        reports = PortReports(port.dial)
        assert reports.settle(TWO) is True
        reports.close()


def test_the_stream_is_opened_with_the_first_frame_and_closed_once(
    port: AnsweringPort, reports: PortReports
) -> None:
    assert port.timeouts == []
    reports.close()  # nothing to close
    port.answers.append(Said(TOLD, ack(2)))
    assert reports.settle(TWO) is True
    reports.close()
    assert port.sees_the_end()
    reports.close()


@pytest.mark.parametrize(
    "answer",
    [Said(ack(9)), Said(ended(4, "a bug")), Said(ACCEPTED, ack(2)), Said(REFUSED, ack(2))],
    ids=["odd", "blamed", "ACCEPTED", "REFUSED"],
)
def test_a_stream_that_is_given_up_is_closed(
    port: AnsweringPort, reports: PortReports, answer: Said
) -> None:
    # `ingest` would hold the connection for as long as `deliver` lives.
    port.answers.append(answer)
    with contextlib.suppress(Blamed):
        assert reports.settle(TWO) is False
    assert port.sees_the_end()
