"""The status page's board model: what its sections show (all but the
timeline), as plain data, as of a view's LSN. fragments.py renders it,
and its stream re-renders it when an entry can move the board.

Why a module of its own: the derivations (an alert's threshold, whether
it was told, whether a quarantine holds it; a check's row and its strip's
axis; which case what is owed is in) are the page's claims, tested against
the evidence answers; the HTML around them is another job (fragments.py).
"""

from collections.abc import Callable, Sequence
from typing import Literal, TypedDict

from gregoreo.facts.domain.audit import CheckQuarantinedEntry
from gregoreo.facts.domain.checks.check import Check
from gregoreo.facts.domain.problems import Problem
from gregoreo.facts.domain.status_json import ProblemRow
from gregoreo.query.application.board_watch import BoardWatch, still_overdue
from gregoreo.query.application.definitions import ParsedDefinition, interpreted
from gregoreo.query.application.evidence import (
    CheckAnswer,
    OpenAlert,
    ShardAnswer,
    check_of,
    quarantined_since,
    shard,
)
from gregoreo.query.application.facts import LabelsObject, labels_object
from gregoreo.query.application.page_parts import (
    PAGE_ROWS,
    alert_href,
    check_href,
    timeline_place,
)
from gregoreo.query.application.row_strips import shared_axis
from gregoreo.query.application.strips import history_spans
from gregoreo.query.domain.episodes import group_key
from gregoreo.query.domain.shard_view import ShardView

type Definition = Callable[[int], ParsedDefinition | None]
"""The definition in the fact at an LSN, None when not recorded (Explorer.definition)."""

type OwedCase = Literal["failed", "waiting", "overdue"]
"""What the page says of the notifications owed (`board_model` decides it)."""


class BoardAlert(OpenAlert):
    """An open alert as its row shows it (`board_alerts`)."""

    threshold: float | None
    sent: bool
    told: Literal["sent", "owed", "not sent"]
    quarantined: bool


class CheckRow(TypedDict):
    """A check as its row shows it (`check_rows`)."""

    name: str
    section: Check.State
    answer: CheckAnswer
    axis: tuple[int, int]
    state: str
    open: int
    sent: int


class OldestOwed(TypedDict):
    """The oldest notification owed, as `#problems` names it: `group` is None for a
    check's closing, `href` its alert's page, or its check's without one."""

    check: str
    group: LabelsObject | None
    lsn: int
    href: str


class BoardModel(TypedDict):
    """What the board's sections show (`board_model`). Not an HTTP answer, but
    read by the renderers as the answers are, so typed as they are (facts.py)."""

    lsn: int
    shard: ShardAnswer
    alerts: list[BoardAlert]
    problems: list[tuple[ProblemRow, Problem, str, int]]
    owed: int
    owed_case: OwedCase | None
    oldest: OldestOwed | None
    overdue_since: int | None
    newest: int | None
    checks: list[CheckRow]


def unknown(_lsn: int) -> None:
    """No definition recorded at any LSN."""


def threshold_of(definition: ParsedDefinition | None) -> float | None:
    """The check's threshold, None when its definition is not recorded or not
    interpreted (definitions.py). Every check is a threshold check (one kind of
    check, ADR 0066), its definition typed (`Check.Definition`), so there is no
    other type to tell apart."""
    known = interpreted(definition)
    return None if known is None else known["threshold"]


def board_alerts(
    view: ShardView, answer: ShardAnswer, definition: Definition, *, waiting: bool
) -> list[BoardAlert]:
    """Each open alert, as the answer has it, with what its row shows: the
    threshold of its definition, which judged the value beside it (None when not
    recorded; the check may have another definition since), whether it was
    sent (`ShardView.unsent` has none of its decisions, the rule
    every page says it by), and whether a quarantine holds it
    (`quarantined`, evidence.py's `quarantined_since`). The same derivations as its
    alert page's, so a row and its page never disagree.

    `told` is what the row says of it: as `sent`, but while what is owed
    waits (`waiting`), an alert with a decision owed is "owed". Only here: the
    other pages are not patched live, and would go on saying "owed" after the
    wait turned overdue. An alert a quarantine superseded is "not sent" at once:
    nobody will be told of it.

    The cost: both are derived per open alert on every board delta (a walk of
    the episode's facts), not kept per LSN. Options were caching them by the
    view's LSN (one more cache to invalidate exactly when a decision, a
    delivery or a problem moves them, and an equivalence test of its own)
    or deriving them (this): the board shows its open alerts, a few dozen
    at most on a healthy shard, each walk the length of one episode. What
    would change it: a shard with thousands of open alerts, measured.
    """
    out: list[BoardAlert] = []
    for alert, episode in zip(answer["open_alerts"], view.open_alerts(), strict=True):
        sent = not view.unsent(episode)
        owed = waiting and bool(view.owed_decisions(episode))
        judged_by = None if episode.definition is None else definition(episode.definition)
        out.append(
            {
                **alert,
                "threshold": threshold_of(judged_by),
                "sent": sent,
                "told": "sent" if sent else "owed" if owed else "not sent",
                "quarantined": quarantined_since(episode) is not None,
            }
        )
    return out


def check_rows(
    view: ShardView, alerts: Sequence[BoardAlert], definition: Definition
) -> list[CheckRow]:
    """Every check as a row: its section, its answer (evidence.py's `check`,
    drawn as its strip on the axis every row shares, row_strips.py's
    `shared_axis`), its state (the strip's last segment: quarantined while
    quarantined, removed when no version runs, firing with an open alert,
    else ok), its open alerts and how many of them were sent."""
    summaries = view.checks()
    answers = {name: check_of(view, summary, definition) for name, summary in summaries.items()}
    axis = shared_axis(list(answers.values()))
    rows: list[CheckRow] = []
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
                "sent": sum(1 for a in mine if a["sent"]),
            }
        )
    return rows


def listed_from(view: ShardView) -> int:
    """The oldest LSN the status page's timeline lists (its newest PAGE_ROWS
    facts; 0 when it lists none): `page_parts.timeline_place`'s bound."""
    return min((entry.lsn for entry in view.timeline(None, PAGE_ROWS)), default=0)


def board_model(
    view: ShardView,
    definition: Definition = unknown,
    newest: int | None = None,
    overdue: BoardWatch.Overdue | None = None,
) -> BoardModel:
    """What the board's sections show (all but the timeline), as of the view's
    LSN: the shard answer, the open alerts' rows, each open problem with its
    answer, its fact (for its wall time) and where that fact is, the page
    and its place in its audit write (`_fact_place`, where its banner
    links), the notifications owed, their case and the oldest of them (both
    None when nothing is owed), since when that one is overdue (None in
    the other cases), the checks' rows, and `newest`, the newest sample time
    the log holds (where an open alert's firing ends; None: not said).
    `overdue` is the board watch's overdue word, counted only while it is about
    the view's own oldest."""

    def _fact_place(problem: Problem) -> tuple[str, int]:
        """Where a problem's opening fact is, which its banner links to: the page
        that holds it ("" for the status page itself) and its place in its audit
        write (`fact_id`'s index). The index is not always 0: a quarantine is its
        own WAL record but shares the audit write of the batch that raised it,
        after that batch's transitions.

        A quarantine's fact is among its check's own facts, on its check's page.
        A failing delivery's is on the timeline, and the status page lists only
        the timeline's newest PAGE_ROWS: after more newer facts than that (an
        operator retiring hosts while a receiver is down), the row is gone
        from it, and a link to it lands nowhere. There, the banner names the
        timeline's own page from the fact down (`/timeline?before=`), which
        holds it however long the timeline grows. Options were keeping the
        fact on the status page while its problem is open (a row out of order,
        and the live trim and an older page would each have to know of it, or
        a duplicate id) or a link to the stream's fragment (no page: no style,
        no way back)."""
        if problem.kind == "delivery_failed":
            [(_, index)] = view.timeline_positions(problem.since_lsn + 1, 1)
            return timeline_place(problem.since_lsn, listed_from(view), ""), index
        name = problem.subject.rpartition("@")[0]
        places = zip(view.check_facts(name), view.check_positions(name), strict=True)
        return check_href(name), next(
            place.index
            for entry, place in places
            if isinstance(entry, CheckQuarantinedEntry) and entry.lsn == problem.id
        )

    def _oldest() -> OldestOwed | None:
        """The oldest notification owed, linked to its alert's page when an episode
        holds it. A check's closing is of every group at once, and an OK can
        be of an alert the audit never saw open: neither has an alert's page, so
        they link to their check's."""
        if (oldest := view.oldest_owed()) is None:
            return None
        name, opening = oldest
        href = (
            check_href(name.check)
            if name.group is None or opening is None
            else alert_href(name.check, group_key(name.group), opening)
        )
        return {
            "check": name.check,
            "group": None if name.group is None else labels_object(name.group),
            "lsn": name.lsn,
            "href": href,
        }

    answer = shard(view)
    oldest = _oldest()
    # The case of what is owed, decided here and only here; the renderers read it.
    # A failed delivery comes first: its banner counts what is owed and says why, and a
    # second one would tell one outage twice. Then the board watch's overdue word, if it
    # is still about the view's oldest. Options were each renderer deciding from that
    # and the problems (the line, the header and the alerts' cells could disagree), or a
    # case kept from one render to the next (state, which a fresh page has not got).
    overdue = still_overdue(view, overdue)
    failed = any(problem.kind == "delivery_failed" for problem in view.problems())
    case: OwedCase | None
    if oldest is None:
        case = None
    elif failed:
        case = "failed"
    else:
        case = "waiting" if overdue is None else "overdue"
    alerts = board_alerts(view, answer, definition, waiting=case == "waiting")
    return {
        "lsn": view.lsn,
        "shard": answer,
        "alerts": alerts,
        "problems": [
            (row, problem, *_fact_place(problem))
            for row, problem in zip(answer["problems"], view.problems(), strict=True)
        ],
        "owed": view.owed(),
        "owed_case": case,
        "oldest": oldest,
        "overdue_since": overdue.since if overdue and case == "overdue" else None,
        "newest": newest,
        "checks": check_rows(view, alerts, definition),
    }
