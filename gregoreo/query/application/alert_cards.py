"""An alert page's cards and its columns, side by side where they fit
(alert_page.py's `episode_page` sets them around its chart and strip):
the cards say why it opened, its state now and who knows, each ending
with the evidence line of the fact it states (when it opened is the
page's h1, said once); under the marble diagrams,
the episode timeline beside the definition that judged it.

Pure functions, dicts in and HTML out, every value through `esc`, from
page_parts.py's parts.
"""

import json
from collections.abc import Collection

from gregoreo.query.application.definitions import ParsedDefinition, not_recorded
from gregoreo.query.application.evidence import (
    DeliveryRow,
    EpisodeFact,
    EvidenceAnswer,
    judged_by,
)
from gregoreo.query.application.fact_text import words
from gregoreo.query.application.page_parts import (
    age_html,
    badge,
    fact_id,
    fact_row,
    firing_html,
    icon,
    screen_text,
    threshold_text,
    time_html,
    timeline_href,
)
from gregoreo.query.application.svg import esc


def episode_badges(evidence: EvidenceAnswer) -> str:
    """The episode's badges: firing while open, or closed with its cause
    (`closed · dropped series`). Never ok: ok is a series' phase and a
    check's state, and a closed alert is neither. Never quarantined: that
    is the check's state, on the check axis, said by the check's crumb
    (alert_page.py)."""
    closed = evidence["closed"]
    if closed is None:
        return badge("firing")
    return badge("closed", cause=closed["cause"])


def opening_threshold(evidence: EvidenceAnswer) -> float | None:
    definition = judged_by(evidence)
    return None if definition is None else definition["threshold"]


def definition_html(definition: ParsedDefinition | None, note: str | None) -> str:
    """A definition's JSON, with the note under it when it is of other semantics, or the
    note alone, saying that none is recorded."""
    if definition is None:
        return f'<p class="note" data-empty="">{esc(note)}</p>'
    text = json.dumps(definition, indent=2, ensure_ascii=False)
    said = "" if note is None else f'<p class="note">{esc(note)}</p>'
    return f"<pre>{esc(text)}</pre>{said}"


def identity_title(identity: str, source: str | None) -> str:
    """An identity line's tooltip: the whole identity, and where the check is
    defined when its definition is recorded (`hot@7f64… · definition from the config`).

    Why in the tooltip and not on a line under the JSON: every definition
    comes from the config, so a line saying "config" under each said nothing
    a reader needed. The evidence answer keeps `source`; with a second way
    in for a definition, a visible mark is due only where the source differs."""
    return identity if source is None else f"{identity} · definition from the {source}"


def _anchor(row: EpisodeFact) -> str:
    """A fact's row id on the alert page: a decision's `d-<lsn>` (the marble
    diagrams link there), any other fact's `f-<lsn>-<index>` (`fact_id`, as
    on every page), so every card's evidence line lands on its row.

    A decision keeps `d-<lsn>`: unique on its episode's page (a record
    decides a series of a check once), and a diagram links a neighbour
    episode's decision knowing only its LSN (`marbles.decisions_of`: the
    check's answer has no record index for an episode's ends)."""
    if row["kind"] == "transition":
        return f"d-{row['lsn']}"
    return fact_id(row["lsn"], row["position"]["index"])


def _evidence(evidence: EvidenceAnswer, page: str, lsn: int) -> str:
    """A card's last line: the LSN of the fact the card states, linked to its
    row in the episode timeline.

    Why one line, last, in every card: the why card put its LSN under the
    data and who knows put its inline, so a reader could not tell which
    number was the evidence. Said the same way in every card, the line
    reads as "this card rests on that fact".

    Where it lands: the fact's row in the episode timeline; a delivery,
    which has no row there, on the time strip, where its icon's title names
    its LSN; a fact older than the episode (a failed delivery before it
    opened, which its decisions wait behind) on the shard timeline, where a
    fact of no one alert is listed: always on the timeline's own page from
    it down (`/timeline?before=<lsn + 1>`), a permalink. The log below an
    LSN never changes, so that page holds the fact for as long as the page
    linking to it is kept open. Options were the status page while it
    lists the fact (`page_parts.timeline_place`, the banners' rule): an
    alert page is rendered once, as of one LSN, and nothing re-renders its
    link when newer facts push the row off the status page, so the link
    dangled. Cost: the reader lands on the timeline's page, not on the
    status page. A live open alert page is planned; this link stays a
    permalink there too."""
    # An alert that a definition closed: the row at that LSN is the definition's.
    rows = {row["lsn"]: row for row in evidence["facts"]}
    if lsn in rows:
        href = f"{page}#{_anchor(rows[lsn])}"
    elif any(d["lsn"] == lsn for d in evidence["deliveries"]):
        href = f"{page}#strip"
    else:
        href = f"{timeline_href(lsn + 1)}#{fact_id(lsn)}"
    return f'<div class="evidence"><a href="{esc(href)}">LSN {esc(lsn)}</a></div>'


def why(evidence: EvidenceAnswer, page: str) -> str:
    """Why it opened: each deciding value against the threshold; then the opening's LSN."""
    opened = evidence["opened"]
    threshold = opening_threshold(evidence)
    values = [
        f"{sample['value']} > {threshold_text(threshold)}"
        if threshold is not None
        else str(sample["value"])
        for sample in opened["inputs"]
    ]
    said = "".join(f'<div class="v">{esc(v)}</div>' for v in values)
    return (
        f'<div class="card" data-card="why"><h2>why</h2>{said}'
        f"{_evidence(evidence, page, opened['lsn'])}</div>"
    )


def status(evidence: EvidenceAnswer, page: str, newest: int | None) -> str:
    """The episode's state, as the title chip says it. While open ("current
    status"), how long it has fired so far, and no evidence line: the state
    now is no fact yet. Once closed ("status"), when, how long it lasted (by
    data time; nothing when a clock is the wall's), and the closing's LSN."""
    opened, closed = evidence["opened"], evidence["closed"]
    state = episode_badges(evidence)
    # Headed "current status" while open: "status" alone did not say whether
    # it was the state now or the one the episode ended in. Once closed, its
    # state will not change again, and "current" would say it might.
    if closed is None:
        return (
            f'<div class="card" data-card="status"><h2>current status</h2>'
            f'<div class="v">{state}</div>{firing_html(opened, None, newest)}</div>'
        )
    lasted = (
        f'<span data-span="firing">lasted {age_html(opened["at"], closed["at"])}</span>'
        if opened["clock"] == closed["clock"] == "data"
        else ""
    )
    return (
        f'<div class="card" data-card="status"><h2>status</h2>'
        f'<div class="v">{state} {time_html(closed["at"], closed["clock"])}</div>{lasted}'
        f"{_evidence(evidence, page, closed['lsn'])}</div>"
    )


def who_knows(evidence: EvidenceAnswer, page: str, unsent: Collection[int]) -> str:
    """Who was told, and when (each delivery, its wall time); or that its
    decisions were not sent, since the first that was not (`unsent`: the LSNs of
    its alert's decisions that were not), whether delivery fails or not. Its
    evidence: the failing delivery's fact it waits behind, else the newest
    delivery, else that first decision."""

    def _told(d: DeliveryRow) -> str:
        # The first two fields the receipt has: a card is narrow, and the title says
        # them all.
        reference = f"ref {d['reference']}" if d["reference"] else ""
        fields = (d["recipient"], d["channel"], d["target"], reference)
        receiver = " · ".join([esc(field) for field in fields if field][:2]) or "nobody"
        return (
            f'<div class="v" title="{esc(words(d))}">{icon("mail")}'
            f"{receiver} {time_html(d['at'], d['clock'])}</div>"
        )

    told = [_told({**d, "kind": "delivery"}) for d in evidence["deliveries"]]
    rests_on = [d["lsn"] for d in evidence["deliveries"]]
    blocked = evidence["blocked_by"]
    # The alert's decisions: its transitions and its closing (no transition when a definition
    # or a removal made it).
    decisions = [
        (row["lsn"], row["at"], row["clock"])
        for row in evidence["facts"]
        if row["kind"] == "transition"
    ]
    if (closed := evidence["closed"]) is not None:
        decisions.append((closed["lsn"], closed["at"], closed["clock"]))
    first = next((decision for decision in decisions if decision[0] in unsent), None)
    if first is not None:
        lsn, at, clock = first
        told.append(f'<div class="v no">not sent ✗ {time_html(at, clock)}</div>')
        rests_on = rests_on or [lsn]
    fact = max(rests_on) if blocked is None else blocked["fact"]
    return (
        f'<div class="card" data-card="who-knows"><h2>who knows</h2>{"".join(told)}'
        f"{_evidence(evidence, page, fact)}</div>"
    )


def episode_timeline(evidence: EvidenceAnswer) -> str:
    """The episode's facts in audit order, each row with its id (`_anchor`):
    the episode's own timeline, as the status page's shard timeline is the
    shard's."""
    rows = "".join(fact_row(row, _anchor(row)) for row in evidence["facts"])
    # Headed "timeline": on the episode's own page, "episode" says nothing the
    # page does not. The term (docs/glossary.md) and the hook keep the name.
    return (
        f'<section id="episode-timeline"><h2>timeline · {len(evidence["facts"])}</h2>'
        f'<ol class="facts">{rows}</ol></section>'
    )


def judged(evidence: EvidenceAnswer) -> str:
    """The definition that judged the alert, open (not a collapsed `<details>`):
    beside the timeline, it is the context the facts are read in."""
    identity, entry = evidence["identity"], evidence["definition"]
    source = None if entry is None else entry["source"]
    shown = (
        definition_html(None, not_recorded(identity))
        if entry is None
        else definition_html(entry["definition"], entry["note"])
    )
    return (
        '<section id="definitions"><h2>definitions · 1</h2><ul class="defs">'
        f'<li data-identity="{esc(identity)}">'
        f'<div title="{esc(identity_title(identity, source))}">{icon("settings")}'
        f"{esc(screen_text(identity))}</div>{shown}</li></ul></section>"
    )
