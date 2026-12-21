"""`GET /status`: the open problems, as the writer last published them.

docs/adr/0038, "`GET /status`".
What is pinned here:
- the JSON, key by key and in the ADR's order, for each problem kind, from a
  view built by hand (render_status) and from a real server on port 0;
- 200 with no problem, 503 with any;
- what the store puts in a view (status_view): quarantined alerts per quarantined
  identity, the pending count and the oldest pending LSN, durable_lsn;
- a writer stuck in notify(): /status still answers, and as_of_lsn stops.
"""

import contextlib
import http.client
import json
import math
import threading
import urllib.error
import urllib.request
from collections.abc import Iterable, Iterator, Sequence
from http.server import HTTPServer
from types import MappingProxyType
from typing import Any, NoReturn, override

import pytest

from gregoreo.facts.domain import (
    CheckQuarantined,
    DeliveryFailing,
    ErrorValue,
    Labels,
    Projection,
    QuarantineCause,
    SampleAppended,
)
from gregoreo.facts.domain.checks import Check, Notification
from gregoreo.facts.domain.checks.series_state import SeriesState
from gregoreo.facts.domain.delivery import Receipt
from gregoreo.facts.domain.problems import Problem
from gregoreo.facts.domain.series import Sample
from gregoreo.facts.infrastructure.medium import MemoryMedium
from gregoreo.ingest import open_memory_store
from gregoreo.ingest.adapters.remote_write.http_ingest import PATH, serve
from gregoreo.ingest.adapters.remote_write.status import StatusView, render_status, series_text
from gregoreo.ingest.application import TimeSeriesStore, delivery
from tests.stores import log_of, memory_events, open_test_store

WAIT = 10  # seconds: only ever reached when a test is already failing
POISON = 666.0
# 2026-12-11T14:02:11Z, in wall ms.
AT = 1_796_997_731_000
LATENCY = {"__name__": "latency", "job": "api"}
BOOM = ErrorValue("ZeroDivisionError", "float division by zero")
DOWN = ErrorValue("RuntimeError", "notifier is down")
QUARANTINE_REMEDY = "fix the check and deploy a new definition, or re-arm it"
DELIVERY_REMEDY = (
    "fix the notifier or what it sends to; delivery resumes on its own, from the oldest pending"
)


def _view(
    problems: Iterable[Problem] = (),
    quarantined: dict[str, int] | None = None,
    pending: int = 0,
    oldest: int | None = None,
    lsn: int = 918273,
) -> StatusView:
    return StatusView(
        durable_lsn=lsn,
        as_of_lsn=lsn,
        problems=tuple(problems),
        quarantined_alerts=MappingProxyType(quarantined or {}),
        pending=pending,
        oldest_pending_lsn=oldest,
    )


CAUSE = QuarantineCause(Labels.of(LATENCY), 1765461731000, 0.42, 917004)


def _quarantine(cause: QuarantineCause | None = CAUSE) -> Problem:
    return Problem(917005, "check_quarantined", "high_latency@3f9a1c", 917005, AT, BOOM, cause)


def _failing(lsn: int = 917100) -> Problem:
    return Problem(lsn, "delivery_failing", "notifier", lsn, AT + 5_000, DOWN, None)


def _rendered(view: StatusView) -> tuple[int, dict[str, Any]]:
    status, body = render_status(view)
    assert body.endswith(b"\n")
    return status, json.loads(body)


# ---------------------------------------------------------------- render_status


def test_no_problem_is_200_ok() -> None:
    assert render_status(_view()) == (
        200,
        b'{"status": "ok", "durable_lsn": 918273, "as_of_lsn": 918273, "problems": []}\n',
    )


def test_a_quarantine_is_503_with_the_adr_s_fields_in_the_adr_s_order() -> None:
    status, body = _rendered(_view([_quarantine()], {"high_latency@3f9a1c": 2}))
    assert status == 503
    assert list(body) == ["status", "durable_lsn", "as_of_lsn", "problems"]
    assert body == {
        "status": "degraded",
        "durable_lsn": 918273,
        "as_of_lsn": 918273,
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
                "error": "ZeroDivisionError: float division by zero",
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
    }
    [problem] = body["problems"]
    assert list(problem) == [
        "id",
        "kind",
        "subject",
        "since",
        "cause",
        "error",
        "impact",
        "remedy",
    ]
    assert list(problem["since"]) == ["lsn", "at"]
    assert list(problem["cause"]) == ["lsn", "series", "timestamp", "value"]
    assert list(problem["remedy"]) == ["text", "actions"]
    assert list(problem["remedy"]["actions"][0]) == ["action", "check", "available"]


def test_delivery_failing_is_503_with_cause_null_and_no_action() -> None:
    status, body = _rendered(_view([_failing()], pending=3, oldest=916000))
    assert status == 503
    assert body["problems"] == [
        {
            "id": 917100,
            "kind": "delivery_failing",
            "subject": "notifier",
            "since": {"lsn": 917100, "at": "2026-12-11T14:02:16Z"},
            "cause": None,
            "error": "RuntimeError: notifier is down",
            "impact": "3 notifications pending, oldest from LSN 916000",
            "remedy": {"text": DELIVERY_REMEDY, "actions": []},
        }
    ]


def test_a_quarantine_without_a_cause_has_cause_null_too() -> None:
    # The key is there, null: one shape per problem, whatever the kind.
    _, body = _rendered(_view([_quarantine(cause=None)], {"high_latency@3f9a1c": 0}))
    [problem] = body["problems"]
    assert "cause" in problem and problem["cause"] is None
    assert problem["impact"] == "the check is blind; 0 open alerts quarantined"


def test_the_answer_says_quarantined_never_frozen() -> None:
    """One word for a quarantine's alerts in every answer (AGENTS.md, one
    language): the page, the evidence and `explain` say quarantined, and so
    does /status, in its words and its keys."""
    _, body = _rendered(_view([_quarantine(), _failing()], {"high_latency@3f9a1c": 2}, 1, 7))
    said = json.dumps(body)
    assert "frozen" not in said.lower(), said
    assert "2 open alerts quarantined" in said, said


@pytest.mark.parametrize(
    ("held", "pending", "quarantine", "delivery"),
    [
        (1, 1, "the check is blind; 1 open alert quarantined", "1 notification pending"),
        (2, 2, "the check is blind; 2 open alerts quarantined", "2 notifications pending"),
    ],
)
def test_impact_counts_in_english(held: int, pending: int, quarantine: str, delivery: str) -> None:
    view = _view([_quarantine(), _failing()], {"high_latency@3f9a1c": held}, pending, 7)
    _, body = _rendered(view)
    assert [p["impact"] for p in body["problems"]] == [quarantine, f"{delivery}, oldest from LSN 7"]


def test_problems_keep_the_view_s_order() -> None:
    # The store's view is sorted by since (Problems.open); the render keeps it.
    view = _view([_quarantine(), _failing()], {"high_latency@3f9a1c": 1}, pending=1, oldest=1)
    _, body = _rendered(view)
    assert [p["id"] for p in body["problems"]] == [917005, 917100]


@pytest.mark.parametrize(
    ("value", "shown"),
    [(math.nan, "NaN"), (math.inf, "+Inf"), (-math.inf, "-Inf"), (-0.5, -0.5), (3.0, 3.0)],
)
def test_a_value_that_is_no_json_number_is_prometheus_s_string(
    value: float, shown: float | str
) -> None:
    def refuse(name: str) -> NoReturn:
        raise ValueError(f"not JSON: {name}")

    cause = QuarantineCause(Labels.of(LATENCY), 1, value, 2)
    _, body = render_status(_view([_quarantine(cause)], {"high_latency@3f9a1c": 0}))
    # Valid JSON: json.loads takes NaN and Infinity unless told not to.
    parsed = json.loads(body, parse_constant=refuse)
    assert parsed["problems"][0]["cause"]["value"] == shown


def test_a_delivery_problem_with_nothing_pending_says_so() -> None:
    # The store writes DeliveryRestored in the round that finds nothing
    # pending, so its view never shows this; a view built by hand can.
    _, body = _rendered(_view([_failing()]))
    assert body["problems"][0]["impact"] == "0 notifications pending"


def test_an_error_without_a_message_is_its_type() -> None:
    problem = Problem(1, "delivery_failing", "notifier", 1, 0, ErrorValue("TimeoutError", ""), None)
    _, body = _rendered(_view([problem]))
    assert body["problems"][0]["error"] == "TimeoutError"
    assert body["problems"][0]["since"]["at"] == "1970-01-01T00:00:00Z"


def test_since_at_is_second_precision_cut_not_rounded() -> None:
    problem = _failing()
    problem = Problem(1, problem.kind, problem.subject, 1, AT + 999, problem.error, None)
    _, body = _rendered(_view([problem]))
    assert body["problems"][0]["since"]["at"] == "2026-12-11T14:02:11Z"


@pytest.mark.parametrize("at", [2**62, -(2**62), 253_402_300_800_000, 2**80])
def test_a_since_at_outside_datetime_s_range_is_its_ms_as_a_string(at: int) -> None:
    # From a broken clock, kept by the log as given: /status still answers,
    # with the value the fact holds, which no ISO parser takes for a date.
    # 253402300800000 is 10000-01-01T00:00:00Z, the first second past year
    # 9999 (ValueError); 2**80 is past the platform's time_t (OverflowError).
    problem = Problem(1, "delivery_failing", "notifier", 1, at, DOWN, None)
    status, body = _rendered(_view([problem]))
    assert status == 503
    assert body["problems"][0]["since"]["at"] == str(at)


@pytest.mark.parametrize(
    ("labels", "text"),
    [
        ({"__name__": "up"}, "up"),
        ({"__name__": "up", "job": "api", "az": "a"}, 'up{az="a",job="api"}'),
        ({"job": "api"}, '{job="api"}'),
        ({}, "{}"),
        ({"__name__": "m", "v": 'a"b\\c\nd'}, 'm{v="a\\"b\\\\c\\nd"}'),
    ],
)
def test_series_text_is_prometheus_s_form(labels: dict[str, str], text: str) -> None:
    assert series_text(Labels.of(labels)) == text


# ---------------------------------------------------------------- status_view


class BuggyCheck(Check):
    """Fires above 0.9; raises on POISON."""

    def __init__(self, name: str = "high_latency") -> None:
        super().__init__(name, {"job": "api"}, threshold=0.9, independent_by=["instance"])

    @override
    def evaluate(self, current: SeriesState.Variant, sample: Sample) -> SeriesState.Variant:
        if sample.value == POISON:
            raise ZeroDivisionError("float division by zero")
        return super().evaluate(current, sample)


class Notifier:
    def __init__(self) -> None:
        self.down = False
        self.sent: list[Notification] = []

    def notify(self, notification: Notification) -> Sequence[Receipt]:
        if self.down:
            raise RuntimeError("notifier is down")
        self.sent.append(notification)
        return ()


def _store(
    medium: MemoryMedium, checks: Iterable[Projection], notifier: delivery.Notifier
) -> TimeSeriesStore:
    return open_memory_store(medium, checks, notifier, lambda: AT)


def _sample(instance: str, timestamp: int, value: float) -> tuple[dict[str, str], int, float]:
    return ({**LATENCY, "instance": instance}, timestamp, value)


def test_an_empty_store_s_view() -> None:
    # No checks, so not even a ConfigApplied: the log holds its first
    # segment's snapshot only, at LSN 0, the newest durable thing it knows.
    view = _store(MemoryMedium(), [], Notifier()).status_view()
    assert view == StatusView(0, 0, (), MappingProxyType({}), 0, None)
    assert render_status(view)[0] == 200


def test_a_new_store_with_checks_is_at_its_config() -> None:
    medium = MemoryMedium()
    view = _store(medium, [BuggyCheck()], Notifier()).status_view()
    [config] = [r.lsn for r in _events(medium)]
    assert (view.durable_lsn, view.as_of_lsn) == (config, config)


def test_the_view_counts_quarantined_alerts_and_pending() -> None:
    notifier, check = Notifier(), BuggyCheck()
    store = _store(MemoryMedium(), [check], notifier)
    store.append_batch([_sample("a", 1, 1.0), _sample("b", 1, 1.0), _sample("c", 1, 0.1)])
    notifier.down = True
    result = store.append_batch([_sample("c", 2, 1.0)])  # fires, not delivered
    [owed] = result.lsns
    store.append_batch([_sample("a", 3, POISON)])
    view = store.status_view()
    assert [p.kind for p in view.problems] == ["delivery_failing", "check_quarantined"]
    # a, b and c: a and b delivered, c pending; all three quarantined.
    assert dict(view.quarantined_alerts) == {check.identity: 3}
    assert (view.pending, view.oldest_pending_lsn) == (1, owed)
    assert view.durable_lsn == view.as_of_lsn == view.problems[-1].since_lsn
    with pytest.raises(TypeError):
        view.quarantined_alerts[check.identity] = 0  # type: ignore[index]  # read-only at run time too


def test_durable_lsn_is_the_newest_applied_and_never_moves_back() -> None:
    medium = MemoryMedium()
    store = _store(medium, [BuggyCheck()], Notifier())
    [first] = store.append_batch([_sample("a", 1, 0.1)]).lsns
    assert store.status_view().durable_lsn == first
    [second] = store.append_batch([_sample("a", 2, 0.2)]).lsns
    assert second is not None
    assert store.status_view().durable_lsn == second > first
    store.close()
    again = _store(medium.crash(), [BuggyCheck()], Notifier())
    assert again.status_view().durable_lsn == second


def test_a_restart_from_a_snapshot_with_nothing_after_it_is_at_the_snapshot() -> None:
    # Retention may have deleted every event before the snapshot: the newest
    # durable thing the store knows of is the snapshot, at its segment's start.
    medium = MemoryMedium()
    store = open_test_store(medium, [BuggyCheck()], Notifier(), segment_size=1)
    [lsn] = store.append_batch([_sample("a", 1, 0.1)]).lsns  # then rolls: a snapshot past it
    assert lsn is not None
    [segment] = [s for s in log_of(store).segments() if s.start > lsn]
    store.close()
    again = open_test_store(medium.crash(), [BuggyCheck()], Notifier(), segment_size=1)
    assert again.status_view().durable_lsn == segment.start


def test_a_roll_is_durable_live_as_after_a_restart() -> None:
    # Live equals restart (ADR 0029): the last write before the read is a roll. Its snapshot record is
    # synced at the new segment's start, so the live store says durable_lsn
    # is there, as a store restarted now does (_restore), and tells the
    # writer (on_durable), so /status publishes the same.
    medium = MemoryMedium()
    told: list[int] = []
    store = open_test_store(medium, [BuggyCheck()], Notifier(), segment_size=1)
    store.on_durable(told.append)
    [lsn] = store.append_batch([_sample("a", 1, 0.1)]).lsns  # then rolls
    assert lsn is not None
    [segment] = [s for s in log_of(store).segments() if s.start > lsn]
    assert store.status_view().durable_lsn == segment.start
    assert told[-1] == segment.start
    store.close()
    again = open_test_store(medium.crash(), [BuggyCheck()], Notifier(), segment_size=1)
    assert again.status_view().durable_lsn == segment.start


# ---------------------------------------------------------------- a real server


@contextlib.contextmanager
def _serving(store: TimeSeriesStore) -> Iterator[str]:
    started = threading.Event()
    box: dict[str, HTTPServer] = {}

    def ready(server: HTTPServer) -> None:
        box["server"] = server
        started.set()

    thread = threading.Thread(
        target=serve,
        args=(store,),
        kwargs={"port": 0, "ready": ready, "on_fatal": lambda: None},
        daemon=True,
    )
    thread.start()
    assert started.wait(WAIT), "server did not start"
    server = box["server"]
    try:
        yield f"http://127.0.0.1:{server.server_address[1]}"
    finally:
        server.shutdown()
        thread.join(WAIT)
        assert not thread.is_alive(), "serve did not return"


def _get(url: str, timeout: float = WAIT, path: str = "/status") -> tuple[int, str, dict[str, Any]]:
    try:
        with urllib.request.urlopen(url + path, timeout=timeout) as r:
            assert r.headers["Cache-Control"] == "no-store"
            return r.status, r.headers["Content-Type"], json.loads(r.read())
    except urllib.error.HTTPError as e:
        with e:  # its body is a temporary file: closed, not left to the collector
            assert e.headers["Cache-Control"] == "no-store"
            return e.code, e.headers["Content-Type"], json.loads(e.read())


def _head(url: str, path: str) -> tuple[int, dict[str, Any], bytes]:
    host, port = url.removeprefix("http://").split(":")
    conn = http.client.HTTPConnection(host, int(port), timeout=WAIT)
    try:
        conn.request("HEAD", path)
        response = conn.getresponse()
        return response.status, dict(response.getheaders()), response.read()
    finally:
        conn.close()


def _post(url: str, body: str) -> int:
    req = urllib.request.Request(url + PATH, data=body.encode(), method="POST")
    with urllib.request.urlopen(req, timeout=WAIT) as r:
        code: int = r.status
        return code


def _events(medium: MemoryMedium) -> list[Any]:
    return memory_events(medium)


def test_a_server_with_no_problem_answers_200() -> None:
    medium = MemoryMedium()
    with _serving(_store(medium, [BuggyCheck()], Notifier())) as url:
        assert _post(url, 'latency{job="api",instance="a"} 0.1 1\n') == 204
        status, content_type, body = _get(url)
    [sample] = [r.lsn for r in _events(medium) if isinstance(r.event, SampleAppended)]
    assert (status, content_type) == (200, "application/json")
    assert body == {"status": "ok", "durable_lsn": sample, "as_of_lsn": sample, "problems": []}


def test_a_server_with_both_kinds_answers_503_every_field_pinned() -> None:
    medium, notifier, check = MemoryMedium(), Notifier(), BuggyCheck()
    with _serving(_store(medium, [check], notifier)) as url:
        assert _post(url, 'latency{job="api",instance="a"} 1 1765461730000\n') == 204
        notifier.down = True
        assert _post(url, 'latency{job="api",instance="b"} 1 1765461730500\n') == 204
        assert _post(url, f'latency{{job="api",instance="a"}} {POISON} 1765461731000\n') == 204
        status, content_type, body = _get(url)
    events = _events(medium)
    samples = [r.lsn for r in events if isinstance(r.event, SampleAppended)]
    [failing] = [r.lsn for r in events if isinstance(r.event, DeliveryFailing)]
    [quarantined] = [r.lsn for r in events if isinstance(r.event, CheckQuarantined)]
    assert (status, content_type) == (503, "application/json")
    # The delivery problem opened first: sorted by since, it comes first.
    assert body == {
        "status": "degraded",
        "durable_lsn": quarantined,
        "as_of_lsn": quarantined,
        "problems": [
            {
                "id": failing,
                "kind": "delivery_failing",
                "subject": "notifier",
                "since": {"lsn": failing, "at": "2026-12-11T14:02:11Z"},
                "cause": None,
                "error": "RuntimeError: notifier is down",
                "impact": f"1 notification pending, oldest from LSN {samples[1]}",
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
                    "timestamp": 1765461731000,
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
    }
    assert failing < quarantined


class Stuck:
    """A notifier that blocks in notify() until released."""

    def __init__(self) -> None:
        self.entered = threading.Event()
        self.release = threading.Event()

    def notify(self, notification: Notification) -> Sequence[Receipt]:
        self.entered.set()
        assert self.release.wait(WAIT), "never released"
        return ()


def test_status_answers_while_the_writer_is_stuck_in_notify_and_as_of_lsn_stops() -> None:
    # /status reads the last published view, never the store nor the
    # writer's queue, so a writer held in notify() can't hold it up.
    notifier = Stuck()
    with _serving(_store(MemoryMedium(), [BuggyCheck()], notifier)) as url:
        assert _post(url, 'latency{job="api",instance="a"} 0.1 1\n') == 204
        _, _, before = _get(url)
        writing = []
        thread = threading.Thread(
            target=lambda: writing.append(_post(url, 'latency{job="api",instance="a"} 1 2\n')),
            daemon=True,
        )
        thread.start()
        assert notifier.entered.wait(WAIT), "the writer never reached notify()"
        try:
            # Answered while the writer is stuck: the sample that fired is
            # durable already, but the view is from before its batch.
            status, _, stuck = _get(url, timeout=2)
            assert status == 200
            assert stuck["as_of_lsn"] == before["as_of_lsn"]
            # The log moved on: the stuck batch is durable, its view not out.
            assert stuck["durable_lsn"] > stuck["as_of_lsn"]
            assert _get(url, timeout=2)[2]["as_of_lsn"] == before["as_of_lsn"]
        finally:
            notifier.release.set()
        thread.join(WAIT)
        assert writing == [204]
        _, _, after = _get(url)
    assert after["as_of_lsn"] > before["as_of_lsn"]
    # Done: the view caught up, and the two are equal again (the round wrote
    # a Delivered after the batch, so past where it stood while stuck).
    assert after["durable_lsn"] == after["as_of_lsn"] >= stuck["durable_lsn"]


def test_head_is_get_without_a_body_and_a_query_is_ignored() -> None:
    medium = MemoryMedium()
    with _serving(_store(medium, [BuggyCheck()], Notifier())) as url:
        get = _get(url, path="/status?x=1")
        length = len(render_status(_view(lsn=get[2]["as_of_lsn"]))[1])
        status, headers, body = _head(url, "/status?x=1")
        assert (status, body) == (200, b"")
        assert headers["Content-Type"] == "application/json"
        assert headers["Cache-Control"] == "no-store"
        assert headers["Content-Length"] == str(length)
        assert _head(url, "/health")[0::2] == (200, b"")
        assert _head(url, "/health")[1]["Content-Length"] == "2"
        assert _head(url, "/nope")[0::2] == (404, b"")
    assert get[0:2] == (200, "application/json")


def test_the_store_says_a_batch_is_durable_before_its_round() -> None:
    told = []

    class Watching(Notifier):
        @override
        def notify(self, notification: Notification) -> Sequence[Receipt]:
            told.append(("notify", list(seen)))
            return super().notify(notification)

    seen: list[int] = []
    store = _store(MemoryMedium(), [BuggyCheck()], Watching())
    store.on_durable(seen.append)
    [lsn] = store.append_batch([_sample("a", 1, 1.0)]).lsns  # fires: one notify
    # Durable through the sample's decisions, which follow it in its record.
    [(call, [durable])] = told
    assert lsn is not None
    assert call == "notify" and durable > lsn
