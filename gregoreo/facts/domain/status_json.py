"""How `/status` writes a problem and its values, in one place: `GET /status`
(ingest/adapters/remote_write/status.py) and the shard answer (evidence.py,
`shard`) both build their problem rows here, so one problem has one shape
wherever it is shown.

In the application layer, not next to `/status`'s rendering: the shard
answer is application code, which imports nothing from infrastructure.
Options were a copy in each place (two shapes the day one of them changes;
a test could only hold them together after the fact), the shard answer
importing infrastructure (a layering break), or this module, which both
import.
"""

import math
from datetime import UTC, datetime
from typing import TypedDict

from gregoreo.facts.domain.events import ErrorValue
from gregoreo.facts.domain.labels import Labels
from gregoreo.facts.domain.problems import Problem, ProblemKind


class ProblemSince(TypedDict):
    """Where a problem began: its opening fact's LSN and wall time."""

    lsn: int
    at: str


class ProblemCause(TypedDict):
    """The sample a problem was raised on."""

    lsn: int
    series: str
    timestamp: int
    value: float | str


class ProblemRow(TypedDict):
    """A problem as `problem_object` writes it: the shard answer's problem rows,
    and `/status`'s before it appends `impact` and `remedy`. A TypedDict, not
    a dict of objects: an answer is a versioned contract (docs/adr/0036), and
    its shape is a type the readers are checked against."""

    id: int
    kind: ProblemKind
    subject: str
    since: ProblemSince
    cause: ProblemCause | None
    error: str


def problem_object(problem: Problem) -> ProblemRow:
    """A problem as its opening fact says it, in `/status`'s keys and order: id,
    kind, subject, since, cause, error. `/status` appends `impact` and
    `remedy`, which it computes from the store's state now.

    `cause` is always there, null when there is none (a delivery problem, or
    a check that raised on no sample). Options were leaving the key out
    (two shapes of one problem, and a client that reads problem["cause"]
    fails on one of them) or null (this): one shape, whatever the kind.
    """
    cause = problem.cause
    return {
        "id": problem.id,
        "kind": problem.kind,
        "subject": problem.subject,
        "since": {"lsn": problem.since_lsn, "at": iso_time(problem.since_at)},
        "cause": None
        if cause is None
        else {
            "lsn": cause.lsn,
            "series": series_text(cause.labels),
            "timestamp": cause.timestamp,
            "value": number(cause.value),
        },
        "error": error_text(problem.error),
    }


def iso_time(wall_ms: int) -> str:
    """ISO-8601 UTC, to the second, `Z` for UTC (2026-12-11T14:02:11Z). Cut, not rounded:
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


def number(value: float) -> float | str:
    """A finite value as a JSON number; NaN and the infinities as Prometheus writes
    them, "NaN", "+Inf", "-Inf".

    JSON has no NaN (and a sample's value may be one: a staleness marker is).
    Options were null (then null means both "no value" and NaN, and which NaN
    it was is lost anyway), null plus a second field with the text (two keys
    for one value), always a string, as Prometheus' query API does (every
    client would parse a number out of "0.42"), or a number when it is one and
    Prometheus' string when it is not (this): the common case as a number, and
    the rare one in the spelling a Prometheus user knows. Which bits a NaN had
    is not shown; the fact keeps them (QuarantineCause).
    """
    if math.isfinite(value):
        return value
    if math.isnan(value):
        return "NaN"
    return "+Inf" if value > 0 else "-Inf"


def error_text(error: ErrorValue) -> str:
    """ "Type: message", or the type alone when the message is empty, as a
    Python traceback's last line shows an exception."""
    return f"{error.type}: {error.message}" if error.message else error.type


def series_text(labels: Labels) -> str:
    """The series as Prometheus writes it: `name{k="v",...}`, the name outside
    the braces, the rest sorted, values escaped as the text format escapes
    them (backslash, double quote, newline); `name` alone with no other label.

    No formatter for it existed: the store keeps Labels as sorted pairs and
    never shows them. Written here, the one place that shows a series."""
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
