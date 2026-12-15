"""The status page's board model: what its sections show (all but the
timeline), as plain data, as of a view's LSN. fragments.py renders it,
and its stream re-renders it when an entry can move the board.

Why a module of its own: the derivations (an alert's threshold, whether
it was told, whether a quarantine holds it; a check's row and its strip's
axis) are the page's claims, tested against the evidence answers; the
HTML around them is another job (fragments.py).
"""

from collections.abc import Callable, Mapping, Sequence

from gregoreo.application.evidence import blocked_by, check, frozen_since, shard
from gregoreo.application.facts import Json
from gregoreo.application.row_strips import shared_axis
from gregoreo.application.strips import history_spans
from gregoreo.domain.shard_view import ShardView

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


def board_alerts(view: ShardView, answer: Json, definition: Definition) -> list[Json]:
    """Each open alert, as the answer has it, with what its row shows: its
    identity's threshold (None when not recorded), whether its decisions
    were delivered (`notified`: no decision waits behind a delivery problem,
    evidence.py's `blocked_by`), and whether a quarantine holds it
    (`frozen`, evidence.py's `frozen_since`). The same derivations as its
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
                "frozen": frozen_since(episode) is not None,
            }
        )
    return out


def check_rows(view: ShardView, alerts: Sequence[Json], definition: Definition) -> list[Json]:
    """Every check as a row: its section, its answer (evidence.py's `check`,
    drawn as its strip on the axis every row shares, row_strips.py's
    `shared_axis`), its state (the strip's last segment: FROZEN while
    quarantined, dead when no config runs it, FIRING with an open alert,
    else OK), its open alerts and how many of them were notified."""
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


def board_model(
    view: ShardView, definition: Definition = unknown, newest: int | None = None
) -> Json:
    """What the board's sections show (all but the timeline), as of the view's
    LSN: the shard answer, the open alerts' rows, each open problem with its
    answer and its fact (for its wall time), the notifications owed, the
    checks' rows, and `newest`, the newest sample time the log holds (where
    an open alert's FIRING ends; None: not said)."""
    answer = shard(view)
    alerts = board_alerts(view, answer, definition)
    return {
        "lsn": view.lsn,
        "shard": answer,
        "alerts": alerts,
        "problems": list(zip(answer["problems"], view.problems(), strict=True)),
        "owed": view.owed(),
        "newest": newest,
        "checks": check_rows(view, alerts, definition),
    }
