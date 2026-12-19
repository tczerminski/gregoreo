"""The status page's board model: what its sections show (all but the
timeline), as plain data, as of a view's LSN. fragments.py renders it,
and its stream re-renders it when an entry can move the board.

Why a module of its own: the derivations (an alert's threshold, whether
it was told, whether a quarantine holds it; a check's row and its strip's
axis) are the page's claims, tested against the evidence answers; the
HTML around them is another job (fragments.py).
"""

from collections.abc import Callable, Mapping, Sequence

from gregoreo.facts.domain.audit import CheckQuarantinedEntry
from gregoreo.facts.domain.problems import Problem
from gregoreo.query.application.evidence import blocked_by, check, quarantined_since, shard
from gregoreo.query.application.facts import JSON
from gregoreo.query.application.page_parts import PAGE_ROWS, check_href, timeline_place
from gregoreo.query.application.row_strips import shared_axis
from gregoreo.query.application.strips import history_spans
from gregoreo.query.domain.shard_view import ShardView

type Definition = Callable[[str], Mapping[str, object] | None]
"""An identity's definition, None when not recorded (Explorer.definition)."""


def unknown(identity: str) -> None:
    """No definition recorded for any identity: a page without a config."""
    return None


def threshold_of(definition: Mapping[str, object] | None) -> float | None:
    """A threshold check's threshold, None for anything else or not recorded."""
    if definition is None or definition.get("type") != "threshold":
        return None
    value = definition.get("threshold")
    return float(value) if isinstance(value, int | float) and not isinstance(value, bool) else None


def board_alerts(view: ShardView, answer: JSON, definition: Definition) -> list[JSON]:
    """Each open alert, as the answer has it, with what its row shows: its
    identity's threshold (None when not recorded), whether its decisions
    were delivered (`notified`: no decision waits behind a delivery problem,
    evidence.py's `blocked_by`), and whether a quarantine holds it
    (`quarantined`, evidence.py's `quarantined_since`). The same derivations as its
    alert page's, so a row and its page never disagree.

    The cost: both are derived per open alert on every board delta (a walk of
    the episode's facts and deliveries, and one timeline lookup for the
    failing delivery), not kept per LSN. Options were caching them by the
    view's LSN (one more cache to invalidate exactly when a decision, a
    delivery or a problem moves them, and an equivalence test of its own)
    or deriving them (this): the board shows its open alerts, a few dozen
    at most on a healthy shard, each walk the length of one episode. What
    would change it: a shard with thousands of open alerts, measured.
    """
    out = []
    for alert, episode in zip(answer["open_alerts"], view.open_alerts(), strict=True):
        out.append(
            {
                **alert,
                "threshold": threshold_of(definition(alert["identity"])),
                "notified": blocked_by(view, episode) is None,
                "quarantined": quarantined_since(episode) is not None,
            }
        )
    return out


def check_rows(view: ShardView, alerts: Sequence[JSON], definition: Definition) -> list[JSON]:
    """Every check as a row: its section, its answer (evidence.py's `check`,
    drawn as its strip on the axis every row shares, row_strips.py's
    `shared_axis`), its state (the strip's last segment: quarantined while
    quarantined, dead when no config runs it, firing with an open alert,
    else ok), its open alerts and how many of them were notified."""
    summaries = view.checks()
    answers = {name: check(view, name, definition) for name in summaries}
    axis = shared_axis(list(answers.values()))
    rows = []
    for name, summary in summaries.items():
        answer = answers[name]
        mine = [a for a in alerts if a["check"] == name]
        rows.append(
            {
                "name": name,
                "section": summary.section,
                "answer": answer,
                "axis": axis,
                "state": history_spans(answer)[0][-1].kind,
                "open": len(mine),
                "notified": sum(1 for a in mine if a["notified"]),
            }
        )
    return rows


def listed_from(view: ShardView) -> int:
    """The oldest LSN the status page's timeline lists (its newest PAGE_ROWS
    facts; 0 when it lists none): `page_parts.timeline_place`'s bound."""
    return min((entry.lsn for entry in view.timeline(None, PAGE_ROWS)), default=0)


def board_model(
    view: ShardView, definition: Definition = unknown, newest: int | None = None
) -> JSON:
    """What the board's sections show (all but the timeline), as of the view's
    LSN: the shard answer, the open alerts' rows, each open problem with its
    answer, its fact (for its wall time) and where that fact is, the page
    and its place in its audit write (`_fact_place`, where its banner
    links), the notifications owed, the checks' rows, and `newest`, the
    newest sample time the log holds (where an open alert's firing ends;
    None: not said)."""

    def _fact_place(problem: Problem) -> tuple[str, int]:
        """Where a problem's opening fact is, which its banner links to: the page
        that holds it ("" for the status page itself) and its place in its audit
        write (`fact_id`'s index). The index is not always 0: a quarantine is its
        own WAL record but shares the audit write of the batch that raised it,
        after that batch's transitions.

        A quarantine's fact is among its check's own facts, on its check's page.
        A failing delivery's is on the timeline, and the status page lists only
        the timeline's newest PAGE_ROWS: after more newer facts than that (an
        operator retiring hosts while the notifier is down), the row is gone
        from it, and a link to it lands nowhere. There, the banner names the
        timeline's own page from the fact down (`/timeline?before=`), which
        holds it however long the timeline grows. Options were keeping the
        fact on the status page while its problem is open (a row out of order,
        and the live trim and an older page would each have to know of it, or
        a duplicate id) or a link to the stream's fragment (no page: no style,
        no way back)."""
        if problem.kind == "delivery_failing":
            [(_, index)] = view.timeline_positions(problem.since_lsn + 1, 1)
            return timeline_place(problem.since_lsn, listed_from(view), ""), index
        name = problem.subject.rpartition("@")[0]
        places = zip(view.check_facts(name), view.check_positions(name), strict=True)
        return check_href(name), next(
            place.index
            for entry, place in places
            if isinstance(entry, CheckQuarantinedEntry) and entry.lsn == problem.id
        )

    answer = shard(view)
    alerts = board_alerts(view, answer, definition)
    return {
        "lsn": view.lsn,
        "shard": answer,
        "alerts": alerts,
        "problems": [
            (row, problem, *_fact_place(problem))
            for row, problem in zip(answer["problems"], view.problems(), strict=True)
        ],
        "owed": view.owed(),
        "newest": newest,
        "checks": check_rows(view, alerts, definition),
    }
