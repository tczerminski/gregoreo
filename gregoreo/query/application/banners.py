"""The status page's first section, `#problems`: a banner per open problem, and
what is owed while no delivery problem says it.

Why a module of its own: what is owed has three cases (board.py, `OwedCase`),
and each is drawn here and nowhere else, so the section reads whole. The banner
of a log this process can't read is not among them: it comes with the reader's
own event (fragments.py, `log_banner`).
"""

from gregoreo.query.application.board import BoardModel, OldestOwed
from gregoreo.query.application.page_parts import (
    check_name,
    fact_id,
    group_text,
    icon,
    screen_text,
    time_html,
)
from gregoreo.query.application.svg import esc


def problems_section(model: BoardModel) -> str:
    """The open problems, oldest first, as banners, each with its impact: the
    notifications a failing delivery owes (the view's count, over open and
    closed episodes alike: an alert that resolved with nobody told is owed
    too), or the open alerts a quarantine holds, counted from the same rows
    `#open-alerts` lists. Last, what is owed when no delivery problem is open:
    a quiet line while it waits, a banner once it is overdue."""
    owed = model["owed"]
    counted = f"notification{'' if owed == 1 else 's'} owed"
    impact = f'<div class="impact"><b>{owed}</b> {counted}</div>'

    def _quiet_line(oldest: OldestOwed) -> str:
        """Not a banner: every notification is owed for a moment, until its delivery
        is recorded, and a banner that comes and goes with each alert would teach a
        reader to pass over banners."""
        return (
            f'<p class="none owed" data-owed="{owed}">{icon("hourglass")}'
            f'<a href="{esc(oldest["href"])}">{owed} {counted}</a></p>'
        )

    def _overdue_banner(oldest: OldestOwed) -> str:
        """In a failed delivery's look, as the reader's question has the same answer:
        nobody was told. `data-overdue` and no `data-problem`: no fact opened it, so
        it is none of `/api/shard`'s problems."""
        since = time_html(
            model["overdue_since"],
            "wall",
            "wall clock: when this query first saw it as the oldest owed",
        )
        said, titled = oldest["check"], ""
        if oldest["group"] is not None:
            group = group_text(oldest["group"])
            # The screen cuts a long hash in the group, so the title has it whole.
            titled = f' title="{esc(said)} · {esc(group)}"'
            said += f" · {screen_text(group)}"
        return (
            '<div class="banner failed" data-overdue="" data-key="overdue"'
            f' data-owed="{owed}">'
            f'<div class="what">{icon("hourglass")}delivery overdue</div>{impact}'
            f'<div class="since">since {since}</div>'
            f'<div class="err"{titled}>oldest: {esc(said)}</div>'
            f'<a class="act" href="{esc(oldest["href"])}">LSN {esc(oldest["lsn"])}</a></div>'
        )

    alerts = model["alerts"]
    banners: list[str] = []
    for answer, problem, page, index in model["problems"]:
        since = time_html(problem.since_at, "wall")
        key = f' data-key="p-{esc(answer["id"])}"'
        error = f'<div class="err">{esc(answer["error"])}</div>'
        if answer["kind"] == "delivery_failed":
            banners.append(
                f'<div class="banner failed" data-problem="delivery_failed"{key}'
                f' data-owed="{owed}">'
                f'<div class="what">{icon("bell-off")}delivery failed</div>{impact}'
                f'<div class="since">since {since}</div>{error}'
                f'<a class="act" href="{esc(page)}#{fact_id(answer["since"]["lsn"], index)}">'
                f"LSN {esc(answer['since']['lsn'])}</a></div>"
            )
            continue
        held = sum(1 for a in alerts if a["quarantined"] and a["identity"] == answer["subject"])
        name = check_name(answer["subject"])
        cause = answer["cause"]
        on = (
            ""
            if cause is None
            else f'<div class="err">on {esc(cause["series"])} = {cause["value"]}</div>'
        )
        banners.append(
            f'<div class="banner quarantined" data-problem="check_quarantined"{key}'
            f' data-quarantined="{held}" title="{esc(answer["subject"])}">'
            f'<div class="what">{icon("circle-pause")}{esc(name)} quarantined</div>'
            f'<div class="impact"><b>{held}</b> quarantined</div>'
            f'<div class="since">since {since}</div>{error}{on}'
            # The fact itself, on its check's page (its facts have ids there):
            # the quarantine, its error and its failing sample.
            f'<a class="act" href="{esc(page)}#{fact_id(answer["since"]["lsn"], index)}">'
            f"LSN {esc(answer['since']['lsn'])}</a></div>"
        )
    case, oldest = model["owed_case"], model["oldest"]
    if oldest is not None and case == "overdue":
        banners.append(_overdue_banner(oldest))
    body = "".join(banners) or '<p class="none" data-empty="">no open problems</p>'
    if oldest is not None and case == "waiting":
        body += _quiet_line(oldest)
    return f'<section id="problems" aria-label="problems">{body}</section>'
