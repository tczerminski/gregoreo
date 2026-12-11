"""`GET /status`: the open problems as JSON, 200 when there are none, 503 when any.

docs/superpowers/specs/2026-12-11-problems-as-facts-design.md, "`GET /status`".
`/health` says whether the process is up; `/status` whether gregoreo is doing
its job. The admin API is our own, not Prometheus-compatible.

What a problem breaks (`impact`) and how to fix it (`remedy`) are computed
here, from the view, and never stored: they describe the store now (how many
alerts a blind check holds open, how many notifications wait), which a fact
written when the problem opened could not say for later.
"""

import json
import math
from datetime import UTC, datetime

from gregoreo.domain.events import ErrorValue
from gregoreo.domain.labels import Labels
from gregoreo.domain.problems import Problem, StatusView

__all__ = ["StatusView", "render_status", "series_text"]

CONTENT_TYPE = "application/json"

_QUARANTINE_REMEDY = "fix the check and deploy a new definition, or re-arm it"
_DELIVERY_REMEDY = (
    "fix the notifier or what it sends to; delivery resumes on its own, from the oldest pending"
)


def render_status(view: StatusView) -> tuple[int, bytes]:
    """(HTTP status, body): 200 and "ok" with no problem, 503 and "degraded" with any.

    Keys in the spec's order (dicts keep insertion order, and json.dumps
    writes them so). The problems in the view's order, which is by `since`
    (Problems.open): the first is usually the cause of those after it.
    """
    body = {
        "status": "degraded" if view.problems else "ok",
        "durable_lsn": view.durable_lsn,
        "as_of_lsn": view.as_of_lsn,
        "problems": [_problem(p, view) for p in view.problems],
    }
    # allow_nan=False: json.dumps writes NaN and Infinity by default, which no
    # JSON parser need accept. _value turns them into strings; this makes a
    # non-finite number that slipped past it an error here, not a body a
    # monitor can't parse.
    text = json.dumps(body, allow_nan=False) + "\n"
    return (503 if view.problems else 200), text.encode()


def _problem(problem: Problem, view: StatusView) -> dict[str, object]:
    if problem.kind == "check_quarantined":
        frozen = view.frozen_alerts[problem.subject]
        impact = f"the check is blind; {_count(frozen, 'open alert')} frozen"
        # rearm_check has no implementation yet: listed, so a person (and
        # later an agent, through MCP) knows what would fix it, and marked
        # unavailable, so a client never has to guess (the spec, "remedy").
        remedy = {
            "text": _QUARANTINE_REMEDY,
            "actions": [{"action": "rearm_check", "check": problem.subject, "available": False}],
        }
    else:
        impact = f"{_count(view.pending, 'notification')} pending"
        if view.oldest_pending_lsn is not None:
            impact += f", oldest from LSN {view.oldest_pending_lsn}"
        # No action: delivery retries every round by itself (ADR 0006, it
        # never skips), so there is nothing to run, only something to fix.
        remedy = {"text": _DELIVERY_REMEDY, "actions": []}
    # `cause` is always there, null when there is none (a delivery problem, or
    # a check that raised on no sample). Options were leaving the key out
    # (two shapes of one problem, and a client that reads problem["cause"]
    # fails on one of them) or null (this): one shape, whatever the kind.
    cause = problem.cause
    return {
        "id": problem.id,
        "kind": problem.kind,
        "subject": problem.subject,
        "since": {"lsn": problem.since_lsn, "at": _iso(problem.since_at)},
        "cause": None
        if cause is None
        else {
            "lsn": cause.lsn,
            "series": series_text(cause.labels),
            "timestamp": cause.timestamp,
            "value": _value(cause.value),
        },
        "error": _error(problem.error),
        "impact": impact,
        "remedy": remedy,
    }


def _count(n: int, noun: str) -> str:
    """ "1 open alert", "2 open alerts", "0 open alerts": English, for a person."""
    return f"{n} {noun}" if n == 1 else f"{n} {noun}s"


def _iso(wall_ms: int) -> str:
    """ISO-8601 UTC, to the second, `Z` for UTC: the spec's form. Cut, not rounded:
    a time shown is never later than the fact's. A time datetime cannot show
    (before year 1, after 9999) is the stored ms, as a decimal string."""
    # The fact's `at` is the writer's clock, an int64 the log keeps as given:
    # a broken clock can put it out of datetime's range, and then every
    # request would raise, hiding every other problem. Options were null
    # (honest, but the time is lost and "no time" is not what the fact says),
    # null plus a second key with the ms (two shapes of `since`), or the ms
    # as a string (this): one key, always a string, the value the fact holds,
    # and an ISO parser on the client fails on it rather than reading a
    # wrong date. Which of the three errors depends on the value and the
    # platform's C library: OverflowError, ValueError or OSError.
    try:
        return datetime.fromtimestamp(wall_ms // 1000, UTC).strftime("%Y-%m-%dT%H:%M:%SZ")
    except OverflowError, ValueError, OSError:
        return str(wall_ms)


def _value(value: float) -> float | str:
    """A finite value as a JSON number; NaN and the infinities as Prometheus writes
    them, "NaN", "+Inf", "-Inf".

    JSON has no NaN (and a sample's value may be one: a staleness marker is).
    Options were null (then null means both "no value" and NaN, and which
    NaN it was is lost anyway), null plus a second field with the text (two
    keys for one value), always a string, as Prometheus' query API does
    (every client would parse a number out of "0.42", and the spec shows a
    number), or a number when it is one and Prometheus' string when it is
    not (this): the common case as the spec shows it, and the rare one in
    the spelling a Prometheus user knows. Which bits a NaN had is not shown;
    the fact keeps them (QuarantineCause).
    """
    if math.isfinite(value):
        return value
    if math.isnan(value):
        return "NaN"
    return "+Inf" if value > 0 else "-Inf"


def _error(error: ErrorValue) -> str:
    """ "Type: message", or the type alone when the message is empty, as a
    Python traceback's last line shows an exception."""
    return f"{error.type}: {error.message}" if error.message else error.type


def series_text(labels: Labels) -> str:
    """The series as Prometheus writes it: `name{k="v",...}`, the name outside
    the braces, the rest sorted, values escaped as the text format escapes
    them (backslash, double quote, newline); `name` alone with no other label.

    No formatter for it existed: the store keeps Labels as sorted pairs and
    never shows them. Written here, the one place that shows a series, until
    a second one needs it."""
    name = ""
    pairs = []
    for key, value in labels.pairs:
        if key == "__name__":
            name = value
        else:
            escaped = value.replace("\\", "\\\\").replace('"', '\\"').replace("\n", "\\n")
            pairs.append(f'{key}="{escaped}"')
    if name and not pairs:
        return name
    return name + "{" + ",".join(pairs) + "}"
