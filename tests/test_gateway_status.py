"""`GET /health` and `GET /status` of the gateway: how `ingest` is at the moment of the
question (docs/adr/0038, docs/adr/0080).

Every expected answer is written out here from the ADR and the port's page, "The state of
`ingest`". How long something has been owed is tests/test_gateway_owed.py's: here the
gateway's clock stands still. The problems come from an `ingest` that says what the test wrote, as the page
allows more than today's `ingest` does, and at the end from a real one.
"""

import json
import math
from collections.abc import Iterator
from contextlib import closing
from pathlib import Path
from typing import Any, NoReturn

import pytest

from gregoreo.facts.domain import CheckQuarantined, DeliveryFailed, SampleAppended
from gregoreo.facts.domain.events import ErrorValue, QuarantineCause
from gregoreo.facts.domain.labels import Labels
from gregoreo.facts.domain.owed import Owed
from gregoreo.facts.domain.port import ProblemClosed, ProblemOpen, Samples, StreamEnded
from gregoreo.facts.domain.problems import Problem
from gregoreo.gateway.application.ingest_stream import IngestStream
from tests.gateway_peers import Answer, Clock, Scripted, Served, ack, delivery, says
from tests.gateway_serving import Front, scripted
from tests.port_client import socket_directory
from tests.stores import events_from, log_of
from tests.test_status import POISON, BuggyCheck, Receiver

NONE_OWED = Owed.Summary(0, 0)

AT = 1_796_997_731_000  # 2026-12-11T14:02:11Z
QUARANTINE_REMEDY = "fix the check and deploy a new definition, or re-arm it"
DELIVERY_REMEDY = (
    "fix the notifier or what it sends to; delivery resumes on its own, from the oldest owed"
)
JSON = {"Content-Type": "application/json", "Cache-Control": "no-store"}


def _quarantined(
    value: float | None = 0.42, alerts: int = 2, at: int = AT, message: str = "division by zero"
) -> ProblemOpen:
    """A quarantine on a sample of `value`; None: on no sample."""
    labels = Labels.of({"__name__": "latency", "job": "api"})
    cause = None if value is None else QuarantineCause(labels, 1_765_461_731_000, value, 917_004)
    error = ErrorValue("ZeroDivisionError", message)
    subject = "high_latency@3f9a1c"
    problem = Problem(917_005, "check_quarantined", subject, 917_005, at, error, cause)
    return ProblemOpen(problem, alerts)


def _status(*told: ProblemOpen | ProblemClosed | Owed.Summary) -> tuple[int, dict[str, Any]]:
    """The answer of `/status` when `ingest` tells this before it acknowledges."""

    def refuse(name: str) -> NoReturn:
        raise ValueError(f"not JSON: {name}")

    with scripted(Scripted(says(*told, ack(0))), clock=Clock()) as front:
        reply = front.ask("GET", "/status")
    assert JSON.items() <= reply.headers.items()
    assert reply.body.endswith(b"\n")
    # `json.loads` takes NaN and Infinity unless it is told not to.
    return reply.status, json.loads(reply.body, parse_constant=refuse)


def _row(told: ProblemOpen, owed: Owed.Summary = NONE_OWED) -> dict[str, Any]:
    """The one row of a `/status` with this problem."""
    status, body = _status(told, owed)
    assert (status, body["status"]) == (503, "degraded")
    [row] = body["problems"]
    assert isinstance(row, dict)
    return row


# --- /status, a row at a time ---------------------------------------------------------------


def test_no_problem_is_200_and_ok() -> None:
    with scripted(Scripted(says(NONE_OWED, ack(0)))) as front:
        reply = front.ask("GET", "/status")
    assert reply.said == (200, '{"status": "ok", "problems": [], "owed": {"count": 0}}\n')


def test_notifications_owed_are_no_problem_by_themselves() -> None:
    assert _status(Owed.Summary(3, 9)) == (
        200,
        {
            "status": "ok",
            "problems": [],
            "owed": {"count": 3, "oldest_lsn": 9, "waited_seconds": 0},
        },
    )


def test_a_quarantine_with_its_cause() -> None:
    status, body = _status(_quarantined(), NONE_OWED)
    assert status == 503
    assert body == {
        "status": "degraded",
        "problems": [
            {
                "id": 917005,
                "kind": "check_quarantined",
                "subject": "high_latency@3f9a1c",
                "since": {"lsn": 917005, "at": "2026-12-11T14:02:11Z"},
                "cause": {
                    "lsn": 917004,
                    "series": 'latency{job="api"}',
                    "timestamp": 1765461731000,
                    "value": 0.42,
                },
                "error": "ZeroDivisionError: division by zero",
                "impact": "the check is blind; 2 open alerts quarantined",
                "remedy": {
                    "text": QUARANTINE_REMEDY,
                    "actions": [
                        {
                            "action": "rearm_check",
                            "check": "high_latency@3f9a1c",
                            "available": False,
                        }
                    ],
                },
            }
        ],
        "owed": {"count": 0},
    }
    # The ADR's order, for a person who reads it.
    assert list(body) == ["status", "problems", "owed"]
    assert list(body["problems"][0]) == [
        *("id", "kind", "subject", "since", "cause", "error", "impact", "remedy")
    ]


def test_a_quarantine_without_a_cause() -> None:
    row = _row(_quarantined(value=None, alerts=1))
    assert row["cause"] is None  # there, and null
    assert row["impact"] == "the check is blind; 1 open alert quarantined"


@pytest.mark.parametrize(
    ("value", "shown"), [(math.nan, "NaN"), (math.inf, "+Inf"), (-math.inf, "-Inf"), (3.0, 3.0)]
)
def test_a_cause_that_is_no_json_number_is_a_string(value: float, shown: float | str) -> None:
    assert _row(_quarantined(value))["cause"]["value"] == shown


@pytest.mark.parametrize(
    ("owed", "impact"),
    [
        (Owed.Summary(3, 916_000), "3 notifications owed, oldest from LSN 916000"),
        (Owed.Summary(1, 7), "1 notification owed, oldest from LSN 7"),
        (NONE_OWED, "0 notifications owed"),
    ],
)
def test_a_failing_delivery_with_what_is_owed(owed: Owed.Summary, impact: str) -> None:
    assert _row(delivery(917_100, "down"), owed) == {
        "id": 917100,
        "kind": "delivery_failed",
        "subject": "notifier",
        "since": {"lsn": 917100, "at": "1970-01-01T00:00:01Z"},
        "cause": None,
        "error": "E: down",
        "impact": impact,
        "remedy": {"text": DELIVERY_REMEDY, "actions": []},
    }


def test_a_problem_of_a_kind_the_gateway_does_not_know() -> None:
    # A newer `ingest` may tell one. It is a problem all the same, so not 200, and the
    # gateway does not make up what it breaks.
    row = _row(delivery(9, "?", kind="unknown"), Owed.Summary(3, 1))
    impact, remedy = row.pop("impact"), row.pop("remedy")
    assert row == {
        "id": 9,
        "kind": "unknown",
        "subject": "notifier",
        "since": {"lsn": 9, "at": "1970-01-01T00:00:01Z"},
        "cause": None,
        "error": "E: ?",
    }
    assert "does not know" in impact
    assert "does not know" in remedy["text"]
    assert remedy["actions"] == []


@pytest.mark.parametrize("at", [2**62, -(2**62), 253_402_300_800_000])
def test_a_time_no_date_can_show_is_its_milliseconds(at: int) -> None:
    # From a broken clock, which the log keeps as given. The last is 10000-01-01.
    assert _row(_quarantined(at=at))["since"]["at"] == str(at)


def test_an_error_without_a_message_is_its_type() -> None:
    assert _row(_quarantined(message=""))["error"] == "ZeroDivisionError"


def test_problems_stand_in_the_order_they_are_told_until_they_are_closed() -> None:
    three = (_quarantined(), delivery(918_000), delivery(3))
    assert [p["id"] for p in _status(*three, NONE_OWED)[1]["problems"]] == [917_005, 918_000, 3]
    closed = (*three, ProblemClosed(918_000), NONE_OWED)
    assert [p["id"] for p in _status(*closed)[1]["problems"]] == [917_005, 3]


# --- /health, and no word from `ingest` ---------------------------------------------------------


@pytest.mark.parametrize("told", [(), (_quarantined(),)], ids=["no-problem", "a-problem"])
def test_health_is_200_when_ingest_answers(told: tuple[ProblemOpen, ...]) -> None:
    # It says that samples can be written. How well `ingest` does its job is /status'.
    with scripted(Scripted(says(*told, NONE_OWED, ack(0)))) as front:
        assert front.ask("GET", "/health").said == (200, "OK")


@pytest.mark.parametrize(
    ("end", "reason"),
    [
        (ConnectionRefusedError("nobody listens"), "nobody listens"),
        (says(TimeoutError("no word in time")), "no word in time"),
        (says(NONE_OWED, None), "the stream to ingest ended"),
        (says(StreamEnded(9, "it stops")), "it stops"),
        (says(StreamEnded(4, "a bad body")), "a bad body"),
    ],
    ids=["no-ingest", "silent", "gone", "stops", "blames"],
)
def test_without_an_answer_both_are_503_with_the_reason(end: OSError | Answer, reason: str) -> None:
    def front() -> Front:
        return scripted(end if isinstance(end, OSError) else Scripted(end))

    with front() as gateway:
        status, said = gateway.ask("GET", "/health").said
    assert status == 503
    assert reason in said
    with front() as gateway:
        reply = gateway.ask("GET", "/status")
    assert reply.status == 503
    assert JSON.items() <= reply.headers.items()
    body = json.loads(reply.body)
    assert reason in body.pop("reason")
    assert body == {"status": "unknown", "problems": []}


def test_each_question_is_asked_of_ingest_anew() -> None:
    ingest = Scripted(
        says(NONE_OWED, ack(0)),
        says(_quarantined(), ack(0)),
        says(ack(0)),
        says(ProblemClosed(917_005), ack(0)),
        says(None),
    )
    with scripted(ingest) as front:
        answers = [front.ask("GET", path).status for path in ["/status"] * 4 + ["/health"]]
    assert answers == [200, 503, 503, 200, 503]
    assert ingest.sent == [Samples(())] * 5  # a frame of no facts each


@pytest.mark.parametrize("path", ["/health", "/status"])
@pytest.mark.parametrize("known", [True, False])
def test_head_is_get_without_the_body_and_a_query_is_ignored(path: str, *, known: bool) -> None:
    answer = says(NONE_OWED, ack(0)) if known else says(TimeoutError("no word"))
    replies = []
    for method, target in (("GET", path), ("GET", f"{path}?x=1"), ("HEAD", f"{path}?x=1")):
        with scripted(Scripted(answer)) as front:
            replies.append(front.ask(method, target))
    get, asked, head = replies
    assert get.status == (200 if known else 503)
    assert (asked.status, asked.body) == (get.status, get.body)
    assert (head.status, head.body) == (get.status, b"")
    assert head.headers["Content-Length"] == str(len(get.body))
    assert head.headers.get("Content-Type") == get.headers.get("Content-Type")
    assert head.headers.get("Cache-Control") == get.headers.get("Cache-Control")


# --- a real `ingest` ---------------------------------------------------------------------------


@pytest.fixture
def path() -> Iterator[Path]:
    with socket_directory() as directory:
        yield directory / "port"


def test_a_real_ingest_with_both_problems(path: Path) -> None:
    check, receiver = BuggyCheck(), Receiver()
    with (
        Served(path, projections=[check], receiver=receiver) as ingest,
        closing(IngestStream(ingest.connect, clock=Clock())) as stream,
        Front(stream) as front,
    ):
        assert front.ask("GET", "/status").said == (
            200,
            '{"status": "ok", "problems": [], "owed": {"count": 0}}\n',
        )
        assert front.text('latency{job="api",instance="a"} 1 10\n') == (204, "")
        receiver.down = True
        assert front.text('latency{job="api",instance="b"} 1 20\n') == (204, "")
        assert front.text(f'latency{{job="api",instance="a"}} {POISON} 30\n') == (204, "")
        reply = front.ask("GET", "/status")
        events = list(events_from(log_of(ingest.store)))
        ingest.stop()
        gone = front.ask("GET", "/status")
        health = front.ask("GET", "/health")
    samples = [r.lsn for r in events if isinstance(r.event, SampleAppended)]
    [failing] = [r.lsn for r in events if isinstance(r.event, DeliveryFailed)]
    [quarantined] = [r.lsn for r in events if isinstance(r.event, CheckQuarantined)]
    assert reply.status == 503
    assert json.loads(reply.body) == {
        "status": "degraded",
        "problems": [
            {
                "id": failing,
                "kind": "delivery_failed",
                "subject": "notifier",
                "since": {"lsn": failing, "at": "2026-12-11T14:02:11Z"},
                "cause": None,
                "error": "RuntimeError: receiver is down",
                "impact": f"1 notification owed, oldest from LSN {samples[1]}",
                "remedy": {"text": DELIVERY_REMEDY, "actions": []},
            },
            {
                "id": quarantined,
                "kind": "check_quarantined",
                "subject": check.identity,
                "since": {"lsn": quarantined, "at": "2026-12-11T14:02:11Z"},
                "cause": {
                    "lsn": samples[2],
                    "series": 'latency{instance="a",job="api"}',
                    "timestamp": 30,
                    "value": POISON,
                },
                "error": "ZeroDivisionError: float division by zero",
                "impact": "the check is blind; 2 open alerts quarantined",
                "remedy": {
                    "text": QUARANTINE_REMEDY,
                    "actions": [
                        {"action": "rearm_check", "check": check.identity, "available": False}
                    ],
                },
            },
        ],
        "owed": {"count": 1, "oldest_lsn": samples[1], "waited_seconds": 0},
    }
    # What was known of an `ingest` that is gone is not told as if it were so now.
    assert (gone.status, health.status) == (503, 503)
    said = json.loads(gone.body)
    assert said.pop("reason")
    assert said == {"status": "unknown", "problems": []}
