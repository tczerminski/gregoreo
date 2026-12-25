"""The Reports contract, run on the fake (`MemoryReports`) and on the real adapter
(`PortReports` over a socket), so the fake cannot drift from it.

`settle` tries a frame once. It gives the refusals once `ingest` has settled the frame, none
of them for a frame that was accepted whole; None when that is not known, and then the same
frame may be tried again; and raises `Blamed`, with the reason, for a frame that must not be.
A frame the page has no room for is a ValueError, and is not sent.
"""

from collections.abc import Iterator

import pytest

from gregoreo.deliver.adapters.port.reports import PortReports
from gregoreo.deliver.application.ports import Blamed, Reports
from gregoreo.facts.domain import Labels, Receipt
from gregoreo.facts.domain.delivery import NotificationName, ReportedDelivery
from gregoreo.facts.domain.port import Refusal, ReportedDelivered
from tests.answering_port import AnsweringPort, Said, ack, ended
from tests.deliver_fakes import Answer, MemoryReports
from tests.port_client import socket_directory


class _Fake:
    def reports(self, *answers: Answer) -> Reports:
        self._reports = MemoryReports(*answers)
        return self._reports

    def tried(self) -> int:
        return len(self._reports.frames)


class _Real:
    def __init__(self, port: AnsweringPort) -> None:
        self._port = port
        self.opened: list[PortReports] = []

    def reports(self, *answers: Answer) -> Reports:
        up_to = 0
        for answer in answers:
            if answer is None:
                self._port.answers.append(Said(ends=True))
                up_to = 0
            elif isinstance(answer, Blamed):
                self._port.answers.append(Said(ended(4, str(answer)), ends=True))
            else:
                up_to += 2
                self._port.answers.append(Said(ack(up_to, *answer)))
        self.opened.append(PortReports(self._port.dial))
        return self.opened[-1]

    def tried(self) -> int:
        return len(self._port.frames)


@pytest.fixture(params=["fake", "real"])
def kind(request: pytest.FixtureRequest) -> Iterator[_Fake | _Real]:
    if request.param == "fake":
        yield _Fake()
        return
    with socket_directory() as directory, AnsweringPort(directory / "port") as port:
        real = _Real(port)
        yield real
        for opened in real.opened:
            opened.close()


def _frame(receipts: int = 1) -> ReportedDelivered:
    names = [NotificationName("cpu", "v1", Labels.of({"host": host}), 7) for host in "ab"]
    receipt = Receipt("alice", "pager", "+48 600")
    return ReportedDelivered(
        tuple(ReportedDelivery(name, 500, (receipt,) * receipts) for name in names)
    )


def test_each_try_has_one_answer(kind: _Fake | _Real) -> None:
    some = (Refusal(1, 13, "not owed"), Refusal(2, 99, "?"))
    reports = kind.reports((), some, None, None, some[:1], ())
    given = [reports.settle(_frame()) for _ in range(6)]
    assert [one if one is None else tuple(one) for one in given] == [
        (),
        some,
        None,
        None,
        some[:1],
        (),
    ]
    assert kind.tried() == 6


def test_a_blamed_frame_is_raised_with_the_reason(kind: _Fake | _Real) -> None:
    reports = kind.reports((), Blamed("what is wrong"))
    assert reports.settle(_frame()) is not None
    with pytest.raises(Blamed, match="what is wrong"):
        reports.settle(_frame())


def test_a_frame_the_page_has_no_room_for_is_not_sent(kind: _Fake | _Real) -> None:
    reports = kind.reports()
    with pytest.raises(ValueError, match="17 receipts"):
        reports.settle(_frame(receipts=17))
    assert kind.tried() == 0
