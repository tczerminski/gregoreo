"""What `GET /status` says of the notifications owed, and for how long: 200 while the oldest
moves, 503 once it has been the same one for 60 seconds.

An `ingest` cannot know that nobody delivers: no fact says so. The gateway sees it, as what
it is told has the same oldest. So `owed` is no row of `problems`, which are facts:

```json
{
  "status": "degraded",
  "problems": [],
  "owed": {
    "count": 3,
    "oldest_lsn": 1234,
    "waited_seconds": 75
  }
}
```

The clock is the test's. When a wait starts again is tests/test_owed_watch.py's, edge by
edge; here is what an answer makes of it, and that it outlives a stream.
"""

import inspect
import json
import time
from collections.abc import Iterator
from contextlib import closing
from pathlib import Path
from typing import override

import pytest

from gregoreo.facts.domain.checks import Check
from gregoreo.facts.domain.owed import Owed
from gregoreo.facts.domain.port import Acknowledged, ProblemOpen
from gregoreo.gateway.adapters.http.status import render_status
from gregoreo.gateway.application.ingest_stream import IngestStream, Known
from gregoreo.gateway.application.ports import FromIngest
from tests.gateway_peers import Answer, Clock, Scripted, Served, ack, delivery, says
from tests.gateway_serving import Front, scripted
from tests.port_client import socket_directory

NONE_OWED = Owed.Summary(0, 0)
THREE = Owed.Summary(3, 1234)
NOTHING = '{"status": "ok", "problems": [], "owed": {"count": 0}}\n'


def _owed(count: int, oldest: int, waited: int) -> str:
    """The body with no problem and this owed."""
    status = "degraded" if waited >= 60 else "ok"
    return (
        f'{{"status": "{status}", "problems": [], "owed": '
        f'{{"count": {count}, "oldest_lsn": {oldest}, "waited_seconds": {waited}}}}}\n'
    )


def _status(front: Front) -> tuple[int, str]:
    return front.ask("GET", "/status").said


# --- the answer -------------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("later", "waited", "status"),
    [
        *((0.0, 0, 200), (0.9, 0, 200), (12.5, 12, 200), (59.0, 59, 200)),
        *((59.9, 59, 200), (59.999, 59, 200)),
        *((60.0, 60, 503), (60.9, 60, 503), (75.0, 75, 503), (90_000.5, 90_000, 503)),
    ],
)
def test_what_is_owed_is_degraded_once_it_has_waited_for_60_seconds(
    later: float, waited: int, status: int
) -> None:
    # Whole seconds, rounded down, so the number and the word never disagree.
    clock = Clock(1_000.0)
    with scripted(Scripted(says(THREE, ack(0)), says(ack(0))), clock=clock) as front:
        assert _status(front) == (200, _owed(3, 1234, 0))
        clock.now += later
        assert _status(front) == (status, _owed(3, 1234, waited))


def test_the_body_of_an_answer_that_says_nobody_delivers() -> None:
    clock = Clock()
    with scripted(Scripted(says(THREE, ack(0)), says(ack(0))), clock=clock) as front:
        _status(front)
        clock.now = 75.0
        reply = front.ask("GET", "/status")
    assert reply.status == 503
    assert reply.body == (
        b'{"status": "degraded", "problems": [], '
        b'"owed": {"count": 3, "oldest_lsn": 1234, "waited_seconds": 75}}\n'
    )


def test_an_oldest_that_moves_is_ok_and_one_that_stands_still_is_not() -> None:
    steps = [
        # (at, told, the answer)
        (0.0, NONE_OWED, (200, NOTHING)),
        (100.0, Owed.Summary(500, 7), (200, _owed(500, 7, 0))),
        (159.0, Owed.Summary(400, 7), (200, _owed(400, 7, 59))),
        # The cost of the rule: one LSN's notifications go out in portions, for a minute.
        (160.0, Owed.Summary(300, 7), (503, _owed(300, 7, 60))),
        (161.0, Owed.Summary(300, 9), (200, _owed(300, 9, 0))),
        (220.0, Owed.Summary(301, 9), (200, _owed(301, 9, 59))),
        (221.0, Owed.Summary(302, 9), (503, _owed(302, 9, 60))),
        (243.0, None, (503, _owed(302, 9, 82))),  # `ingest` does not repeat what stands
        (244.0, Owed.Summary(202, 9), (503, _owed(202, 9, 83))),
        (245.0, Owed.Summary(202, 11), (200, _owed(202, 11, 0))),
        (246.0, NONE_OWED, (200, NOTHING)),
        (400.0, None, (200, NOTHING)),
        (401.0, Owed.Summary(202, 11), (200, _owed(202, 11, 0))),
    ]
    ingest = Scripted(*(says(*([told] if told else []), ack(0)) for _, told, _ in steps))
    clock = Clock()
    with scripted(ingest, clock=clock) as front:
        for now, _, said in steps:
            clock.now = now
            assert _status(front) == said, now


def test_one_that_never_goes_out_is_not_hidden_by_others_that_do() -> None:
    # Another is decided every 20 seconds and delivered 10 seconds later.
    alone, beside = Owed.Summary(1, 267), Owed.Summary(2, 267)
    told = [alone, beside] * 5
    clock = Clock()
    with scripted(Scripted(*(says(owed, ack(0)) for owed in told)), clock=clock) as front:
        for at, owed in enumerate(told):
            clock.now = at * 10.0
            status = 503 if at >= 6 else 200
            assert _status(front) == (status, _owed(owed.count, 267, at * 10)), clock.now


def test_the_log_s_first_fact_is_an_oldest_too() -> None:
    # LSN 0 is also what `ingest` sends for no oldest; the count tells the two apart.
    with scripted(Scripted(says(Owed.Summary(1, 0), ack(0))), clock=Clock()) as front:
        assert _status(front) == (200, _owed(1, 0, 0))


@pytest.mark.parametrize("later", [12.0, 75.0])
def test_a_failed_delivery_and_what_is_owed_stand_side_by_side(later: float) -> None:
    clock = Clock()
    ingest = Scripted(says(delivery(1240), THREE, ack(0)), says(ack(0)))
    with scripted(ingest, clock=clock) as front:
        assert front.ask("GET", "/status").status == 503  # the problem alone is enough
        clock.now = later
        reply = front.ask("GET", "/status")
    assert reply.status == 503
    body = json.loads(reply.body)
    [row] = body["problems"]
    assert (row["id"], row["kind"]) == (1240, "delivery_failed")
    assert row["impact"] == "3 notifications owed, oldest from LSN 1234"
    del body["problems"]
    assert body == {
        "status": "degraded",
        "owed": {"count": 3, "oldest_lsn": 1234, "waited_seconds": int(later)},
    }


@pytest.mark.parametrize("problems", [(), (delivery(1240),)], ids=["no-problem", "a-problem"])
@pytest.mark.parametrize("overdue", [False, True])
@pytest.mark.parametrize("waited", [0.0, 59.9, 60.0, 75.0])
def test_an_answer_goes_by_what_the_watch_says_and_not_by_the_seconds(
    problems: tuple[ProblemOpen, ...], waited: float, *, overdue: bool
) -> None:
    # The limit is `OwedWatch`'s alone. Half of these states no watch comes to: they tell a
    # page that reads its word from one that judges the seconds again.
    status, body = render_status(Known(problems, THREE, waited, overdue))
    said = json.loads(body)
    bad = overdue or bool(problems)
    assert (status, said["status"]) == ((503, "degraded") if bad else (200, "ok"))
    assert len(said["problems"]) == len(problems)
    assert said["owed"] == {"count": 3, "oldest_lsn": 1234, "waited_seconds": int(waited)}


# --- whose the wait is ------------------------------------------------------------------------


@pytest.mark.parametrize("by", ["a-question", "a-request"])
def test_every_acknowledgement_tells_what_is_owed(by: str) -> None:
    # Each is current (the port's page), so one of samples says as much as one of a
    # question. A monitor may ask once an hour: the wait did not start with its question.
    clock = Clock()
    samples = by == "a-request"
    words = [THREE, Owed.Summary(2, 1300), Owed.Summary(3, 1300)]
    series = [[(7, 0)], [], []] if samples else [[], [], []]
    ingest = Scripted(
        *(
            says(word, ack(number if samples else 0, *new))
            for number, (word, new) in enumerate(zip(words, series, strict=True), 1)
        ),
        *[says(ack(3 if samples else 0))] * 2,
    )
    with scripted(ingest, clock=clock) as front:
        for clock.now in (0.0, 10.0, 20.0):
            if samples:
                assert front.text(f'cpu{{host="a"}} 1 {int(clock.now)}\n') == (204, "")
            else:
                assert front.ask("GET", "/health").said == (200, "OK")
        # The oldest was delivered by 10, another one decided by 20.
        clock.now = 69.0
        assert _status(front) == (200, _owed(3, 1300, 59))
        clock.now = 70.0
        assert _status(front) == (503, _owed(3, 1300, 60))


@pytest.mark.parametrize(
    "away",
    [None, ConnectionRefusedError("nobody listens"), says(TimeoutError("no word")), says(None)],
    ids=["never-away", "refused", "silent", "gone"],
)
def test_the_wait_goes_on_when_ingest_restarts(away: OSError | Answer | None) -> None:
    clock = Clock()
    first = Scripted(says(THREE, ack(0)))
    between = [] if away is None else [Scripted(away) if isinstance(away, Answer) else away]
    again = Scripted(says(THREE, ack(0)), says(ack(0)))
    with scripted(first, *between, again, clock=clock) as front:
        assert _status(front) == (200, _owed(3, 1234, 0))
        first.gone = True
        if away is not None:
            clock.now = 30.0
            status, said = _status(front)
            body = json.loads(said)
            assert body.pop("reason")
            # What was owed is not told as if it were so now.
            assert (status, body) == (503, {"status": "unknown", "problems": []})
        clock.now = 59.0
        assert _status(front) == (200, _owed(3, 1234, 59))
        clock.now = 60.0
        assert _status(front) == (503, _owed(3, 1234, 60))


@pytest.mark.parametrize("ending", [None, ack(5)], ids=["the-end", "of-another-frame"])
def test_a_word_that_is_not_acknowledged_does_not_count(ending: Acknowledged | None) -> None:
    # The state is whole at an acknowledgement and not before (the port's page).
    clock = Clock()
    first = Scripted(says(THREE, ack(0)), says(Owed.Summary(3, 1300), ending))
    again = Scripted(says(THREE, ack(0)))
    with scripted(first, again, clock=clock) as front:
        _status(front)
        clock.now = 30.0
        assert json.loads(_status(front)[1])["status"] == "unknown"
        clock.now = 60.0
        assert _status(front) == (503, _owed(3, 1234, 60))


def test_the_wait_is_as_of_the_acknowledgement() -> None:
    # `ingest` may take seconds to answer. The wait starts, and is told, as of its word and
    # not of the question.
    clock = Clock()

    class Slow(Scripted):
        """Each acknowledgement takes 8 seconds."""

        @override
        def receive(self) -> FromIngest | None:
            heard = super().receive()
            if isinstance(heard, Acknowledged):
                clock.now += 8.0
            return heard

    ingest = Slow(says(THREE, ack(0)), *[says(ack(0))] * 2)
    with scripted(ingest, clock=clock) as front:
        assert _status(front) == (200, _owed(3, 1234, 0))  # from 8 on
        clock.now = 59.0
        assert _status(front) == (200, _owed(3, 1234, 59))  # at 67
        clock.now = 60.0
        assert _status(front) == (503, _owed(3, 1234, 60))  # at 68


def test_the_seconds_and_the_status_are_of_one_moment() -> None:
    # A clock that moves between two readings: read twice for one answer, it could say 60
    # beside a 200.
    now = iter([0.0, 59.999, 60.0, 61.0])
    ingest = Scripted(says(THREE, ack(0)), says(ack(0)))
    with scripted(ingest, clock=lambda: next(now)) as front:
        assert _status(front) == (200, _owed(3, 1234, 0))
        assert _status(front) == (200, _owed(3, 1234, 59))


@pytest.mark.parametrize(
    ("told", "waited"), [(Owed.Summary(2, 1234), 75), (Owed.Summary(3, 1235), 0)]
)
def test_the_oldest_a_new_stream_tells_decides_on_the_wait(told: Owed.Summary, waited: int) -> None:
    clock = Clock()
    first = Scripted(says(THREE, ack(0)))
    with scripted(first, Scripted(says(told, ack(0))), clock=clock) as front:
        _status(front)
        first.gone = True
        clock.now = 75.0
        said = _owed(told.count, told.oldest, waited)
        assert _status(front) == (503 if waited else 200, said)


def test_a_gateway_that_starts_anew_starts_at_0() -> None:
    clock = Clock()
    for _ in range(2):
        with scripted(Scripted(says(THREE, ack(0)), says(ack(0))), clock=clock) as front:
            assert _status(front) == (200, _owed(3, 1234, 0))
            clock.now += 75.0
            assert _status(front) == (503, _owed(3, 1234, 75))


def test_health_does_not_ask_what_is_owed() -> None:
    # 503 would have whoever restarts an unhealthy gateway do so for ever: samples can be
    # written, and a restart delivers nothing.
    clock = Clock()
    ingest = Scripted(says(THREE, ack(0)), *[says(ack(0))] * 2)
    with scripted(ingest, clock=clock) as front:
        assert front.ask("GET", "/health").said == (200, "OK")
        clock.now = 75.0
        assert _status(front)[0] == 503
        assert front.ask("GET", "/health").said == (200, "OK")


def test_the_clock_is_one_that_no_operator_sets() -> None:
    # The wall clock may be set back, or an hour ahead: then nothing would have waited an hour.
    assert inspect.signature(IngestStream).parameters["clock"].default is time.monotonic


# --- a real `ingest` --------------------------------------------------------------------------


@pytest.fixture
def path() -> Iterator[Path]:
    with socket_directory() as directory:
        yield directory / "port"


def test_nobody_delivers_what_a_real_ingest_owes_and_a_restart_changes_nothing(
    path: Path,
) -> None:
    def checks() -> list[Check]:
        # One for each start: a check holds its alerts' state.
        return [Check("hot", {"__name__": "cpu"}, threshold=0.9, independent_by=["host"])]

    clock = Clock(500.0)
    with (
        Served(path, projections=checks()) as ingest,
        closing(IngestStream(ingest.connect, clock=clock)) as stream,
        Front(stream) as front,
    ):
        assert _status(front) == (200, NOTHING)
        assert front.text('cpu{host="a"} 0.95 10\n') == (204, "")
        [alert] = ingest.store.owed
        clock.now = 559.0
        assert _status(front) == (200, _owed(1, alert.lsn, 59))
        ingest.stop()
        assert _status(front)[0] == 503
        ingest.start(projections=checks())
        assert _status(front) == (200, _owed(1, alert.lsn, 59))
        clock.now = 560.0
        assert _status(front) == (503, _owed(1, alert.lsn, 60))
        # One more is owed, from later: the oldest is the same.
        assert front.text('cpu{host="b"} 0.95 20\n') == (204, "")
        assert _status(front) == (503, _owed(2, alert.lsn, 60))
        with closing(IngestStream(ingest.connect, clock=clock)) as another, Front(another) as anew:
            assert _status(anew) == (200, _owed(2, alert.lsn, 0))
