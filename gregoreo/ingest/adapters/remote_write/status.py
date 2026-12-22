"""`GET /status`: the open problems as JSON, 200 when there are none, 503 when any.

docs/adr/0038, "`GET /status`".
`/health` says whether the process is up; `/status` whether gregoreo is doing
its job. The admin API is our own, not Prometheus-compatible.

What a problem breaks (`impact`) and how to fix it (`remedy`) are computed
here, from the view, and never stored: they describe the store now (how many
alerts a blind check holds open, how many notifications wait), which a fact
written when the problem opened could not say for later.
"""

import json

from gregoreo.facts.domain.problems import Problem, StatusView
from gregoreo.facts.domain.status_json import problem_object, series_text

__all__ = ["CONTENT_TYPE", "StatusView", "render_status", "series_text"]

CONTENT_TYPE = "application/json"

_QUARANTINE_REMEDY = "fix the check and deploy a new definition, or re-arm it"
_DELIVERY_REMEDY = (
    "fix the notifier or what it sends to; delivery resumes on its own, from the oldest pending"
)


def render_status(view: StatusView) -> tuple[int, bytes]:
    """(HTTP status, body): 200 and "ok" with no problem, 503 and "degraded" with any.

    Keys in the order docs/adr/0038 lists them (dicts keep insertion order, and
    json.dumps writes them so). The problems in the view's order, which is by
    `since` (Problems.open): the first is usually the cause of those after it.
    """

    def _problem(problem: Problem) -> dict[str, object]:
        def _count(n: int, noun: str) -> str:
            """ "1 open alert", "2 open alerts", "0 open alerts": English, for a person."""
            return f"{n} {noun}" if n == 1 else f"{n} {noun}s"

        if problem.kind == "check_quarantined":
            held = view.quarantined_alerts[problem.subject]
            impact = f"the check is blind; {_count(held, 'open alert')} quarantined"
            # rearm_check has no implementation yet: listed, so a person (and
            # later an agent, through MCP) knows what would fix it, and marked
            # unavailable, so a client never has to guess (docs/adr/0038).
            remedy = {
                "text": _QUARANTINE_REMEDY,
                "actions": [
                    {"action": "rearm_check", "check": problem.subject, "available": False}
                ],
            }
        else:
            impact = f"{_count(view.pending, 'notification')} pending"
            if view.oldest_pending_lsn is not None:
                impact += f", oldest from LSN {view.oldest_pending_lsn}"
            # No action: delivery retries every round by itself (ADR 0006, it
            # never skips), so there is nothing to run, only something to fix.
            remedy = {"text": _DELIVERY_REMEDY, "actions": []}
        # The fact's part from the one serializer the shard answer uses too
        # (facts/domain/status_json.py), then what only the store's state now says.
        return {**problem_object(problem), "impact": impact, "remedy": remedy}

    body = {
        "status": "degraded" if view.problems else "ok",
        "durable_lsn": view.durable_lsn,
        "as_of_lsn": view.as_of_lsn,
        "problems": [_problem(p) for p in view.problems],
    }
    # allow_nan=False: json.dumps writes NaN and Infinity by default, which no
    # JSON parser need accept. `number` turns them into strings; this makes a
    # non-finite number that slipped past it an error here, not a body a
    # monitor can't parse.
    text = json.dumps(body, allow_nan=False) + "\n"
    return (503 if view.problems else 200), text.encode()
