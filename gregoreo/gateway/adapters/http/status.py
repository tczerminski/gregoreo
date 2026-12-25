"""`GET /status`: how `ingest` is, as JSON. 200 when all is well; 503 "degraded" with an
open problem, or once something has been owed for 60 seconds with no sign of a delivery; 503
"unknown" when `ingest` did not say.

docs/adr/0038, "`GET /status`", with what the port tells (docs/adr/0080): not the LSN of
the newest record, as it is not told. What a problem breaks (`impact`) and how to fix it
(`remedy`) are made here and are in no fact, as they are about now: how many alerts a blind
check holds open, how many notifications wait.
"""

import json

from gregoreo.facts.domain.port import ProblemOpen
from gregoreo.facts.domain.status_json import problem_object
from gregoreo.gateway.application.ingest_stream import StateOfIngest, Unknown
from gregoreo.gateway.domain.owed_watch import LIMIT_SECONDS

CONTENT_TYPE = "application/json"


def render_status(state: StateOfIngest) -> tuple[int, bytes]:
    """(HTTP status, body), the keys in the order docs/adr/0038 lists them, the problems in
    the order `ingest` told them."""

    def row(told: ProblemOpen) -> dict[str, object]:
        def count(n: int, noun: str) -> str:
            """ "1 open alert", "2 open alerts": English, for a person."""
            return f"{n} {noun}" if n == 1 else f"{n} {noun}s"

        problem = told.problem
        actions: list[dict[str, object]] = []
        if problem.kind == "check_quarantined":
            impact = f"the check is blind; {count(told.open_alerts, 'open alert')} quarantined"
            remedy = "fix the check and deploy a new definition, or re-arm it"
            # Not there yet, and marked so: a client never has to guess what would help.
            actions = [{"action": "rearm_check", "check": problem.subject, "available": False}]
        elif problem.kind == "delivery_failed":
            impact = f"{count(owed.count, 'notification')} owed"
            if owed.count:
                impact += f", oldest from LSN {owed.oldest}"
            # No action: delivery tries again by itself (docs/adr/0006).
            remedy = (
                "fix the notifier or what it sends to;"
                " delivery resumes on its own, from the oldest owed"
            )
        else:
            # A newer `ingest` told it. Options were leaving it out (a 200 with a problem
            # open), guessing what it breaks, or saying that it is not known (this).
            impact = "this gateway does not know this kind of problem, nor what it breaks"
            remedy = "this gateway does not know one; `error` is what ingest says of it"
        return {
            **problem_object(problem),
            "impact": impact,
            "remedy": {"text": remedy, "actions": actions},
        }

    body: dict[str, object]
    if isinstance(state, Unknown):
        # Not the last state known: a monitor would read it as today's.
        status, body = 503, {"status": "unknown", "reason": state.reason, "problems": []}
    else:
        owed = state.owed
        overdue = False
        waiting: dict[str, object] = {"count": owed.count}
        if state.waited is not None:
            overdue = state.waited >= LIMIT_SECONDS
            # Whole seconds, rounded down: 60 is there from the moment it is a 503.
            waiting |= {"oldest_lsn": owed.oldest, "waited_seconds": int(state.waited)}
        status, word = (503, "degraded") if state.problems or overdue else (200, "ok")
        # `owed` is no row of `problems`, though it makes a 503 alone: a problem has the
        # fact that opened it, and no fact says that nobody delivers (docs/adr/0038).
        body = {
            "status": word,
            "problems": [row(told) for told in state.problems],
            "owed": waiting,
        }
    # allow_nan=False: json.dumps writes NaN by default, which is no JSON. The rows have
    # such numbers as strings; one that slipped through is an error here.
    return status, (json.dumps(body, allow_nan=False) + "\n").encode()
