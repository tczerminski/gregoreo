"""The shard explorer's static pages: an alert's episode and a check, each as of
the LSN it was rendered at (the shard page, live, is fragments.py's).

- an alert's episode (`episode_page`): its chart, its time strip, its
  facts in audit order, its deliveries and its definitions;
- a check (`check_page`): its history strip, definitions, episodes and
  its own facts newest first.

Pure functions, dicts in and HTML out, every value through `esc`, built
from fragments.py's parts so a fact, a badge and a link read the same on
every page.

Why these pages are not live: each is the evidence as of one LSN, and its
header says which; a reader reloads for a newer one. Options were a stream
per page (a second kind of delta, for pages read once) or this.
"""

import json

from gregoreo.application.fact_text import title, words
from gregoreo.application.facts import Json
from gregoreo.application.fragments import (
    BARE,
    Assets,
    alert_href,
    badge,
    check_href,
    document,
    fact_row,
    group_text,
    header,
    time_html,
)
from gregoreo.application.strips import episode_strip, history_strip, placed, version_spans
from gregoreo.application.svg import chart_svg, esc

CHART_WIDTH = 800
CHART_HEIGHT = 220


def clock_key(order: str, more: str = "") -> str:
    """What a list's times say: its order, and each clock's initial."""
    return (
        f'<p class="sub clocks">{esc(order)} · <abbr title="data clock: the sample\'s own'
        ' time">d</abbr> data clock, <abbr title="wall clock: the writer\'s time when it'
        f' wrote the fact">w</abbr> wall clock.{esc(more)}</p>'
    )


_PLACED = (
    " The strip is in data time: a wall-clock fact is placed on it in audit order, at the"
    " data time of the fact before it (a dashed tick)."
)


def _definitions(definitions: Json) -> str:
    items = []
    for identity, entry in definitions.items():
        if entry["definition"] is None:
            body = f'<p class="note">{esc(entry["note"])}</p>'
        else:
            text = json.dumps(entry["definition"], indent=2, ensure_ascii=False)
            body = f'<pre>{esc(text)}</pre><p class="sub">from the {esc(entry["source"])}</p>'
        items.append(f"<li><b>{esc(identity)}</b>{body}</li>")
    return f'<section id="definitions"><h2>Definitions</h2><ul>{"".join(items)}</ul></section>'


def _chart_marks(evidence: Json, start: int, end: int):
    """The chart's threshold lines (per version band, when its definition
    records one) and its decision dots (inputs with a finite value)."""
    facts = placed(evidence)
    thresholds = []
    for band in version_spans(evidence, facts, end):
        definition = evidence["definitions"].get(band.kind, {}).get("definition")
        value = None if definition is None else definition.get("threshold")
        if isinstance(value, int | float) and not isinstance(value, bool):
            thresholds.append(
                (band.start, band.end, float(value), f"{band.kind}: threshold {value}")
            )
    markers = [
        (s["timestamp"], float(s["value"]), row["to"], f"{title(row)} · {words(row)}")
        for _, row in facts
        if row["kind"] == "transition"
        for s in row["inputs"]
        if isinstance(s["value"], int | float)
    ]
    closed = evidence["closed"]
    until = end if closed is None or closed["clock"] != "data" else closed["at"]
    return thresholds, markers, (evidence["opened"]["at"], until)


def episode_state(evidence: Json) -> list[str]:
    """The episode's badges: FIRING while open (FROZEN beside it while a
    quarantine holds it), or how it closed."""
    closed = evidence["closed"]
    frozen = evidence["frozen_since"]
    if closed is None:
        return ["firing"] + (["frozen"] if frozen is not None else [])
    return ["removed" if closed["cause"] == "removed" else "ok"]


def _legend(evidence: Json) -> str:
    states = ["ok", "firing", "frozen"]
    seen = {row.get("to") for row in evidence["facts"]}
    states += [state for state in ("pending", "resolving") if state in seen]
    return '<p class="legend">' + " ".join(badge(state) for state in states) + "</p>"


def _as_of(assets: Assets, lsn: int) -> str:
    return header(assets, f' <a href="/">← shard</a> <span class="sub">as of LSN {esc(lsn)}</span>')


def episode_page(evidence: Json, chart: Json, assets: Assets = BARE) -> str:
    """An alert's episode: why it fired, what it did, what happened to it."""
    opened, closed = evidence["opened"], evidence["closed"]
    heading = (
        f'<h1><a href="{esc(check_href(evidence["check"]))}">{esc(evidence["check"])}</a>'
        f" · {esc(group_text(evidence['group']))} "
        + "".join(badge(state) for state in episode_state(evidence))
        + "</h1>"
    )
    when = [
        ("opened", f"LSN {esc(opened['lsn'])} · {time_html(opened['at'], opened['clock'])}"),
        ("by", esc(f"{opened['cause']} · {opened['identity']}")),
    ]
    if closed is not None:
        closing = time_html(closed["at"], closed["clock"])
        when.append(("closed", f"LSN {esc(closed['lsn'])} · {closing}"))
        when.append(("by", esc(f"{closed['cause']} · {closed['identity']}")))
    derived = []
    if evidence["frozen_since"] is not None:
        f = evidence["frozen_since"]
        derived.append(
            f"frozen from LSN {f['failed_lsn']}"
            + ("" if f["until"] is None else f" until LSN {f['until']}")
            + f" (derived from the quarantine at LSN {f['fact']})"
        )
    if evidence["blocked_by"] is not None:
        b = evidence["blocked_by"]
        lsns = ", ".join(str(lsn) for lsn in b["decisions"])
        derived.append(f"decisions {lsns} wait behind the failing delivery at LSN {b['fact']}")
    thresholds, markers, shade = _chart_marks(evidence, chart["start"], chart["end"])
    picture = chart_svg(
        chart, CHART_WIDTH, CHART_HEIGHT, thresholds=thresholds, markers=markers, shade=shade
    )
    strip = episode_strip(evidence, chart["start"], chart["end"], CHART_WIDTH)
    deliveries = [fact_row({**d, "kind": "delivery"}) for d in evidence["deliveries"]]
    body = (
        _as_of(assets, evidence["lsn"])
        + f'<main>{heading}<dl class="when">'
        + "".join(f"<dt>{esc(k)}</dt><dd>{v}</dd>" for k, v in when)
        + "</dl>"
        + "".join(f'<p class="derived">{esc(d)}</p>' for d in derived)
        + f'<section id="chart">{picture}</section>'
        f'<section id="strip">{strip}{_legend(evidence)}</section>'
        f'<section id="facts"><h2>Facts</h2>{clock_key("in audit order", _PLACED)}'
        '<ol class="facts">'
        + "".join(fact_row(row) for row in evidence["facts"])
        + f'</ol></section><section id="deliveries"><h2>Deliveries · {len(deliveries)}</h2>'
        f'<ol class="facts">{"".join(deliveries)}</ol></section>'
        f"{_definitions(evidence['definitions'])}"
        f'<p class="pending">PENDING: {esc(evidence["pending"])}</p></main>'
    )
    return document(f"{evidence['check']} · gregoreo", body, assets)


def duration_text(ms: int) -> str:
    """A span of time, coarsest two units: 3d 4h, 2h 5m, 4m 30s, 12s, 250 ms."""
    if ms < 1_000:
        return f"{ms} ms"
    seconds = ms // 1_000
    units = (("d", 86_400), ("h", 3_600), ("m", 60), ("s", 1))
    parts = []
    for name, size in units:
        if seconds >= size or parts:
            parts.append(f"{seconds // size}{name}")
            seconds %= size
        if len(parts) == 2:
            break
    return " ".join(parts)


def _lasted(opened: Json, closed: Json) -> str:
    """How long an episode lasted: in data time when both ends have it, else by
    LSN (a wall time and a data time can't be subtracted)."""
    if opened["clock"] == "data" and closed["clock"] == "data":
        return f"lasted {duration_text(closed['at'] - opened['at'])} (data time)"
    return f"lasted LSN {opened['lsn']} to {closed['lsn']} (no common clock)"


def check_page(check: Json, assets: Assets = BARE) -> str:
    """A check: its history by LSN, its definitions, its episodes (newest
    first, each a link) and its own facts, newest first."""
    episodes = []
    for e in check["episodes"]:
        opened, closed = e["opened"], e["closed"]
        state = "firing" if closed is None else "ok"
        href = alert_href(check["name"], e["group_key"], opened["lsn"])
        span = f"opened {time_html(opened['at'], opened['clock'])}"
        if closed is not None:
            span += (
                f" · closed {time_html(closed['at'], closed['clock'])}"
                f" · {esc(_lasted(opened, closed))}"
            )
        episodes.append(
            f'<li title="{esc(title(opened))}">{badge(state)} '
            f'<a href="{esc(href)}">{esc(group_text(e["group"]))}</a> <span class="sub">'
            f"{span} · {esc(e['identity'])}</span></li>"
        )
    section = check["section"]
    state = {"live": "ok", "quarantined": "frozen", "dead": "dead"}[section]
    body = (
        _as_of(assets, check["lsn"])
        + f'<main><h1>{esc(check["name"])} {badge(state)} <span class="sub">{esc(section)}'
        f" · runs {esc(check['live_identity'] or 'nothing')}</span></h1>"
        f'<section id="history">{history_strip(check, CHART_WIDTH)}</section>'
        f"{_definitions(check['definitions'])}"
        f'<section id="episodes"><h2>Episodes · {len(episodes)}</h2>'
        f'<ul class="cards">{"".join(episodes)}</ul></section>'
        '<section id="audit"><h2>Its facts, newest first</h2>'
        f'{clock_key("newest first, by LSN")}<ol class="facts">'
        + "".join(fact_row(row) for row in reversed(check["facts"]))
        + f'</ol></section><p class="pending">PENDING: {esc(check["pending"])}</p></main>'
    )
    return document(f"{check['name']} · gregoreo", body, assets)
